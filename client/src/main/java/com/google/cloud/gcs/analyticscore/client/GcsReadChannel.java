/*
 * Copyright 2025 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.google.cloud.gcs.analyticscore.client;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import com.google.cloud.ReadChannel;
import com.google.cloud.gcs.analyticscore.client.GcsReadChannelMetadataExtractor.ExtractedMetadata;
import com.google.cloud.gcs.analyticscore.common.GcsAnalyticsCoreTelemetryConstants;
import com.google.cloud.gcs.analyticscore.common.GcsAnalyticsCoreTelemetryConstants.Attribute;
import com.google.cloud.gcs.analyticscore.common.GcsAnalyticsCoreTelemetryConstants.Metric;
import com.google.cloud.gcs.analyticscore.common.telemetry.Operation;
import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.common.base.Supplier;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.SeekableByteChannel;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.IntFunction;
import javax.annotation.Nullable;

class GcsReadChannel implements VectoredSeekableByteChannel {
  @FunctionalInterface
  public interface ItemInfoProvider {
    GcsItemInfo getItemInfo(GcsItemId itemId) throws IOException;
  }

  protected Storage storage;
  protected GcsReadOptions readOptions;
  protected volatile GcsItemInfo itemInfo;
  protected volatile GcsItemId itemId;
  private long gcsReadChannelPosition = 0;
  protected Supplier<ExecutorService> executorServiceSupplier;
  private static final ImmutableMap<String, String> COMMON_ATTRIBUTES =
      ImmutableMap.of(Attribute.CLASS_NAME.name(), GcsReadChannel.class.getName());
  protected final Telemetry telemetry;
  private final ReadStrategy strategy;
  private volatile boolean isGcsReadChannelOpen = true;
  private volatile boolean metadataExtractionAttempted = false;
  protected final ItemInfoProvider itemInfoProvider;
  private GcsItemInfo itemInfoAppliedToStrategy;

  GcsReadChannel(
      Storage storage,
      GcsItemInfo itemInfo,
      GcsReadOptions readOptions,
      Supplier<ExecutorService> executorServiceSupplier,
      Telemetry telemetry)
      throws IOException {
    this(
        storage,
        itemInfo,
        checkNotNull(itemInfo, "Item info cannot be null").getItemId(),
        readOptions,
        executorServiceSupplier,
        telemetry);
  }

  GcsReadChannel(
      Storage storage,
      GcsItemId itemId,
      GcsReadOptions readOptions,
      Supplier<ExecutorService> executorServiceSupplier,
      Telemetry telemetry)
      throws IOException {
    this(storage, itemId, readOptions, executorServiceSupplier, telemetry, null);
  }

  GcsReadChannel(
      Storage storage,
      GcsItemId itemId,
      GcsReadOptions readOptions,
      Supplier<ExecutorService> executorServiceSupplier,
      Telemetry telemetry,
      ItemInfoProvider itemInfoProvider)
      throws IOException {
    checkNotNull(storage, "Storage instance cannot be null");
    validateItemId(itemId);
    checkNotNull(executorServiceSupplier, "Thread pool supplier must not be null");
    checkNotNull(telemetry, "Telemetry instance cannot be null");
    this.storage = storage;
    this.itemId = itemId;
    this.readOptions = readOptions;
    this.executorServiceSupplier = executorServiceSupplier;
    this.telemetry = telemetry;
    this.itemInfoProvider = itemInfoProvider;
    this.strategy = createReadStrategy(storage, itemId, readOptions, null);
  }

  private GcsReadChannel(
      Storage storage,
      GcsItemInfo itemInfo,
      GcsItemId itemId,
      GcsReadOptions readOptions,
      Supplier<ExecutorService> executorServiceSupplier,
      Telemetry telemetry)
      throws IOException {
    checkNotNull(storage, "Storage instance cannot be null");
    validateItemId(itemId);
    checkNotNull(executorServiceSupplier, "Thread pool supplier must not be null");
    checkNotNull(telemetry, "Telemetry instance cannot be null");
    this.storage = storage;
    this.readOptions = readOptions;
    this.itemInfo = itemInfo;
    this.itemId = itemId;
    this.executorServiceSupplier = executorServiceSupplier;
    this.telemetry = telemetry;
    this.itemInfoProvider = null;
    this.strategy = createReadStrategy(storage, itemId, readOptions, itemInfo);
    this.itemInfoAppliedToStrategy = itemInfo;
  }

  private static void validateItemId(GcsItemId itemId) {
    checkNotNull(itemId, "Item id cannot be null");
    validatePinnedGeneration(itemId);
  }

  static Optional<Long> validatePinnedGeneration(GcsItemId itemId) {
    Optional<Long> contentGeneration = itemId.getContentGeneration();
    contentGeneration.ifPresent(
        gen ->
            checkArgument(gen >= 0L, "contentGeneration must not be negative, but got: %s", gen));
    return contentGeneration.filter(gen -> gen > 0L);
  }

  static BlobId toReadBlobId(GcsItemId itemId) {
    String bucketName = itemId.getBucketName();
    String objectName = itemId.getObjectName().get();
    return validatePinnedGeneration(itemId)
        .map(gen -> BlobId.of(bucketName, objectName, gen))
        .orElseGet(() -> BlobId.of(bucketName, objectName));
  }

  protected ReadStrategy createReadStrategy(
      Storage storage, GcsItemId itemId, GcsReadOptions readOptions, GcsItemInfo itemInfo)
      throws IOException {
    return new AdaptiveReadStrategy(storage, itemId, readOptions, itemInfo);
  }

  @Override
  public int read(ByteBuffer dst) throws IOException {
    checkChannelOpen();
    if (dst.remaining() == 0) {
      return 0;
    }
    int totalBytesRead = 0;
    while (dst.hasRemaining()) {
      int bytesRead = readNextChunk(dst);
      if (bytesRead < 0) {
        return totalBytesRead == 0 ? -1 : totalBytesRead;
      }
      totalBytesRead += bytesRead;
    }

    return totalBytesRead;
  }

  private int readNextChunk(ByteBuffer dst) throws IOException {
    syncStrategyItemInfo();
    int startPosition = dst.position();
    int bytesRead;
    try {
      ReadChannel sdkChannel = strategy.getReadChannel(gcsReadChannelPosition, dst.remaining());
      bytesRead = sdkChannel.read(dst);
    } catch (IOException | RuntimeException e) {
      rethrowAsFileNotFoundIf404(e);
      throw e;
    }
    try {
      extractMetadataAfterRead(this.strategy, /* responseReceived= */ true);
    } catch (IOException | RuntimeException e) {
      dst.position(startPosition);
      try {
        strategy.close();
      } catch (IOException | RuntimeException closeException) {
        e.addSuppressed(closeException);
      }
      throw e;
    }
    if (bytesRead >= 0) {
      gcsReadChannelPosition += bytesRead;
      strategy.position(gcsReadChannelPosition);
      return bytesRead;
    }
    syncStrategyItemInfo();
    if (strategy.isEof(gcsReadChannelPosition)) {
      return -1;
    }
    throw createUnexpectedEofException();
  }

  private void checkChannelOpen() throws ClosedChannelException {
    if (!isOpen()) {
      throw new ClosedChannelException();
    }
  }

  private IOException createUnexpectedEofException() {
    long itemSize = itemInfo != null ? itemInfo.getSize() : -1;
    return new IOException(
        String.format(
            "Received end of stream signal before all requestedBytes were received; "
                + "EndOf stream signal received at offset: %d for resource: %s of size: %d",
            gcsReadChannelPosition, itemId, itemSize));
  }

  @Override
  public int write(ByteBuffer src) throws IOException {
    throw new UnsupportedOperationException("Cannot mutate read-only channel");
  }

  @Override
  public long position() throws IOException {
    checkChannelOpen();

    return gcsReadChannelPosition;
  }

  @Override
  public SeekableByteChannel position(long newPosition) throws IOException {
    checkChannelOpen();
    validatePosition(newPosition);
    gcsReadChannelPosition = newPosition;

    return this;
  }

  @Override
  public long size() throws IOException {
    if (hasResolvedSize(itemInfo)
        || extractMetadataAfterRead(this.strategy, /* responseReceived= */ false)) {
      return itemInfo.getSize();
    }
    if (itemInfoProvider == null) {
      throw new IOException("ItemInfo is not initialized and no ItemInfoProvider was provided.");
    }
    synchronized (this) {
      if (!hasResolvedSize(itemInfo)) {
        GcsItemInfo fetchedItemInfo = itemInfoProvider.getItemInfo(itemId);
        if (!hasResolvedSize(fetchedItemInfo)) {
          throw new IOException("Unable to resolve object size for " + itemId);
        }
        applyItemInfo(fetchedItemInfo);
      }
      return itemInfo.getSize();
    }
  }

  @Override
  @Nullable
  public GcsItemInfo getItemInfo() {
    return itemInfo;
  }

  @Override
  public SeekableByteChannel truncate(long size) throws IOException {
    throw new UnsupportedOperationException("Cannot mutate read-only channel");
  }

  @Override
  public boolean isOpen() {
    return isGcsReadChannelOpen;
  }

  @Override
  public void close() throws IOException {
    if (!isGcsReadChannelOpen) {
      return;
    }
    synchronized (this) {
      isGcsReadChannelOpen = false;
      strategy.close();
    }
  }

  @Override
  public void readVectored(List<GcsObjectRange> ranges, IntFunction<ByteBuffer> allocate)
      throws IOException {
    submitVectoredRanges(ranges, allocate, /* prefetch= */ false);
  }

  @Override
  public void prefetchVectored(List<GcsObjectRange> ranges, IntFunction<ByteBuffer> allocate)
      throws IOException {
    if (!isOpen()) {
      ClosedChannelException closedException = new ClosedChannelException();
      completeRangesExceptionally(ranges, closedException);
      throw closedException;
    }
    submitVectoredRanges(ranges, allocate, /* prefetch= */ true);
  }

  @Override
  public void promotePrefetch(GcsObjectRange range) {
    checkNotNull(range, "range cannot be null");
    ExecutorService executorService = executorServiceSupplier.get();
    if (executorService instanceof PrioritizedReadExecutorService) {
      ((PrioritizedReadExecutorService) executorService).promote(range.getByteBufferFuture());
    }
  }

  private void submitVectoredRanges(
      List<GcsObjectRange> ranges, IntFunction<ByteBuffer> allocate, boolean prefetch) {
    GcsAnalyticsCoreTelemetryConstants.Operation operationType =
        prefetch
            ? GcsAnalyticsCoreTelemetryConstants.Operation.PREFETCH_VECTORED_READ
            : GcsAnalyticsCoreTelemetryConstants.Operation.VECTORED_READ;
    Operation operation =
        Operation.builder()
            .setName(operationType.name())
            .setDurationMetric(Metric.READ_DURATION)
            .setAttributes(COMMON_ATTRIBUTES)
            .build();
    ExecutorService executorService = executorServiceSupplier.get();
    checkNotNull(executorService, "Thread pool must not be null");
    GcsVectoredReadOptions vectoredReadOptions = readOptions.getGcsVectoredReadOptions();
    ImmutableList<GcsObjectRange> pendingRanges =
        VectoredIoUtil.completeDegenerateRanges(ranges, itemId);
    if (pendingRanges.isEmpty()) {
      return;
    }
    ImmutableList<GcsObjectCombinedRange> combinedRanges =
        buildCombinedRanges(pendingRanges, prefetch, vectoredReadOptions);

    for (GcsObjectCombinedRange combinedRange : combinedRanges) {
      CombinedRangeReadTask task =
          new CombinedRangeReadTask(combinedRange, allocate, operation, prefetch);
      try {
        submitCombinedRangeTask(executorService, task, combinedRange, prefetch);
      } catch (RejectedExecutionException e) {
        task.abort(e);
      }
    }
  }

  private static void submitCombinedRangeTask(
      ExecutorService executorService,
      CombinedRangeReadTask task,
      GcsObjectCombinedRange combinedRange,
      boolean prefetch) {
    if (prefetch && executorService instanceof PrioritizedReadExecutorService) {
      GcsObjectRange range = Iterables.getOnlyElement(combinedRange.getUnderlyingRanges());
      ((PrioritizedReadExecutorService) executorService)
          .submitLowPriority(task, range.getByteBufferFuture());
    } else {
      executorService.execute(task);
    }
  }

  /** Merges foreground ranges; keeps each prefetch range as its own read with its own buffer. */
  static ImmutableList<GcsObjectCombinedRange> buildCombinedRanges(
      ImmutableList<GcsObjectRange> pendingRanges,
      boolean prefetch,
      GcsVectoredReadOptions vectoredReadOptions) {
    if (!prefetch) {
      return VectoredIoUtil.mergeGcsObjectRanges(
          pendingRanges,
          vectoredReadOptions.getMaxMergeGap(),
          vectoredReadOptions.getMaxMergeSize());
    }
    ImmutableList.Builder<GcsObjectCombinedRange> singleRanges =
        ImmutableList.builderWithExpectedSize(pendingRanges.size());
    for (GcsObjectRange range : pendingRanges) {
      singleRanges.add(
          GcsObjectCombinedRange.builder()
              .setOffset(range.getOffset())
              .setLength(range.getLength())
              .setUnderlyingRanges(ImmutableList.of(range))
              .build());
    }
    return singleRanges.build();
  }

  static boolean allRangesDone(GcsObjectCombinedRange combinedObjectRange) {
    for (GcsObjectRange child : combinedObjectRange.getUnderlyingRanges()) {
      if (!child.getByteBufferFuture().isDone()) {
        return false;
      }
    }
    return true;
  }

  /** Reads {@code combinedObjectRange} unless every child range is already done. */
  void readCombinedRange(
      GcsObjectCombinedRange combinedObjectRange,
      IntFunction<ByteBuffer> allocate,
      Operation operation) {
    if (allRangesDone(combinedObjectRange)) {
      return;
    }
    telemetry.measure(
        operation,
        recorder -> {
          GcsItemInfo currentItemInfo = itemInfo;
          GcsItemId currentItemId = currentItemInfo != null ? currentItemInfo.getItemId() : itemId;
          RandomReadStrategy readStrategy =
              new RandomReadStrategy(storage, currentItemId, readOptions, currentItemInfo);
          try {
            validatePosition(combinedObjectRange.getOffset());
            try (ReadChannel channel =
                readStrategy.getReadChannelExact(
                    combinedObjectRange.getOffset(), combinedObjectRange.getLength())) {
              ByteBuffer dataBuffer = allocate.apply(combinedObjectRange.getLength());
              if (dataBuffer == null) {
                throw new IllegalArgumentException(
                    String.format(
                        "Buffer allocation returned null for combinedObjectRange: %s",
                        combinedObjectRange));
              }
              int numOfBytesRead = 0;
              while (dataBuffer.hasRemaining()) {
                int bytesRead = channel.read(dataBuffer);
                extractMetadataAfterRead(readStrategy, /* responseReceived= */ true);
                if (bytesRead < 0) {
                  // EOF reached.
                  break;
                }
                recorder.record(Metric.READ_BYTES, bytesRead, Collections.emptyMap());
                numOfBytesRead += bytesRead;
              }
              if (numOfBytesRead < combinedObjectRange.getLength()) {
                throw new EOFException(
                    String.format(
                        "EOF reached while reading combinedObjectRange, range: %s, item: "
                            + "%s, numRead: %d, expected: %d",
                        combinedObjectRange,
                        itemId,
                        numOfBytesRead,
                        combinedObjectRange.getLength()));
              }
              // making it ready for reading
              dataBuffer.flip();
              for (GcsObjectRange underlyingRange : combinedObjectRange.getUnderlyingRanges()) {
                populateGcsObjectRangeFromCombinedObjectRange(
                    combinedObjectRange, underlyingRange, numOfBytesRead, dataBuffer);
              }
            }
          } catch (Exception e) {
            completeWithException(
                combinedObjectRange,
                isNotFoundStorageException(e) ? createFileNotFoundException(e) : e);
          } catch (Error e) {
            completeWithException(combinedObjectRange, e);
            throw e;
          }
          return null;
        });
  }

  private void populateGcsObjectRangeFromCombinedObjectRange(
      GcsObjectCombinedRange combinedObjectRange,
      GcsObjectRange objectRange,
      long numOfBytesRead,
      ByteBuffer dataBuffer)
      throws EOFException {
    long maxPosition = combinedObjectRange.getOffset() + numOfBytesRead;
    long objectRangeEndPosition = objectRange.getOffset() + objectRange.getLength();
    if (objectRangeEndPosition <= maxPosition) {
      ByteBuffer childBuffer =
          VectoredIoUtil.fetchUnderlyingRangeData(dataBuffer, combinedObjectRange, objectRange);
      objectRange.getByteBufferFuture().complete(childBuffer);
    } else {
      throw new EOFException(
          String.format(
              "EOF reached before all child ranges can be populated, "
                  + "combinedObjectRange: %s, "
                  + "expected length: %s, readBytes: %s, path: %s",
              combinedObjectRange, combinedObjectRange.getLength(), numOfBytesRead, itemId));
    }
  }

  static void completeRangesExceptionally(List<GcsObjectRange> ranges, Throwable failure) {
    for (GcsObjectRange range : ranges) {
      range.getByteBufferFuture().completeExceptionally(failure);
    }
  }

  private void completeWithException(GcsObjectCombinedRange combinedObjectRange, Throwable e) {
    for (GcsObjectRange child : combinedObjectRange.getUnderlyingRanges()) {
      if (child.getByteBufferFuture().isDone()) {
        continue;
      }
      Throwable failure =
          e instanceof FileNotFoundException
              ? e
              : new IOException(
                  String.format(
                      "Error while populating childRange: %s from combinedRange: %s",
                      child, combinedObjectRange),
                  e);
      child.getByteBufferFuture().completeExceptionally(failure);
    }
  }

  private static boolean isNotFoundStorageException(Exception e) {
    if (e instanceof FileNotFoundException) {
      return false;
    }
    return GcsExceptionUtil.getStorageException(e)
        .map(se -> GcsExceptionUtil.getErrorType(se) == GcsExceptionUtil.ErrorType.NOT_FOUND)
        .orElse(false);
  }

  private FileNotFoundException createFileNotFoundException(Exception cause) {
    FileNotFoundException notFound = GcsExceptionUtil.createFileNotFoundException(itemId);
    notFound.addSuppressed(cause);
    return notFound;
  }

  private void rethrowAsFileNotFoundIf404(Exception e) throws FileNotFoundException {
    if (isNotFoundStorageException(e)) {
      throw createFileNotFoundException(e);
    }
  }

  private void syncStrategyItemInfo() {
    GcsItemInfo current = itemInfo;
    if (!hasResolvedSize(current) || current == itemInfoAppliedToStrategy) {
      return;
    }
    strategy.updateItemInfo(current);
    itemInfoAppliedToStrategy = current;
  }

  static boolean hasResolvedSize(@Nullable GcsItemInfo itemInfo) {
    return itemInfo != null && itemInfo.getSize() >= 0;
  }

  private void validatePosition(long position) throws IOException {
    if (position < 0) {
      throw new EOFException(
          String.format(
              "Invalid seek offset: position value (%d) must be >= 0 for '%s'", position, itemId));
    }
  }

  private boolean extractMetadataAfterRead(ReadStrategy strategy, boolean responseReceived)
      throws IOException {
    if (hasResolvedSize(itemInfo) || metadataExtractionAttempted) {
      return hasResolvedSize(itemInfo);
    }
    synchronized (this) {
      if (hasResolvedSize(itemInfo) || metadataExtractionAttempted) {
        return hasResolvedSize(itemInfo);
      }
      ExtractedMetadata metadata =
          GcsReadChannelMetadataExtractor.extract(strategy.getSdkReadChannel());
      if (metadata != null) {
        updateGcsItemMetadata(metadata);
      }
      if (responseReceived) {
        metadataExtractionAttempted = true;
      }
      return metadata != null;
    }
  }

  protected void updateGcsItemMetadata(ExtractedMetadata metadata) throws IOException {
    long genToSet =
        metadata.getGeneration() > 0
            ? metadata.getGeneration()
            : itemId.getContentGeneration().orElse(metadata.getGeneration());

    GcsItemId.Builder itemIdBuilder = GcsItemId.builder().setBucketName(itemId.getBucketName());
    itemId.getObjectName().ifPresent(itemIdBuilder::setObjectName);

    GcsItemInfo.Builder itemInfoBuilder = GcsItemInfo.builder().setSize(metadata.getSize());

    if (genToSet >= 0) {
      itemIdBuilder.setContentGeneration(genToSet);
      itemInfoBuilder.setContentGeneration(genToSet);
    }

    applyItemInfo(itemInfoBuilder.setItemId(itemIdBuilder.build()).build());
  }

  private void applyItemInfo(GcsItemInfo resolvedItemInfo) throws IOException {
    Optional<Long> pinnedGeneration = itemId.getContentGeneration().filter(gen -> gen > 0L);
    if (pinnedGeneration.isPresent()
        && (!pinnedGeneration.equals(resolvedItemInfo.getContentGeneration())
            || !pinnedGeneration.equals(resolvedItemInfo.getItemId().getContentGeneration()))) {
      throw new IOException(
          String.format(
              "Resolved item info generation mismatch for %s: expected %d, got itemInfo=%s,"
                  + " itemId=%s",
              itemId,
              pinnedGeneration.get(),
              resolvedItemInfo.getContentGeneration().orElse(null),
              resolvedItemInfo.getItemId().getContentGeneration().orElse(null)));
    }
    itemId = resolvedItemInfo.getItemId();
    itemInfo = resolvedItemInfo;
  }

  private final class CombinedRangeReadTask implements AbortableTask {
    private final GcsObjectCombinedRange combinedRange;
    private final IntFunction<ByteBuffer> allocate;
    private final Operation operation;
    private final boolean prefetch;

    CombinedRangeReadTask(
        GcsObjectCombinedRange combinedRange,
        IntFunction<ByteBuffer> allocate,
        Operation operation,
        boolean prefetch) {
      this.combinedRange = combinedRange;
      this.allocate = allocate;
      this.operation = operation;
      this.prefetch = prefetch;
    }

    @Override
    public void run() {
      // Do not open a ReadChannel after close; any waiting sibling falls back to its own channel.
      if (prefetch && !isOpen()) {
        abort(new ClosedChannelException());
        return;
      }
      try {
        readCombinedRange(combinedRange, allocate, operation);
      } catch (Throwable t) {
        abort(t);
        if (t instanceof Error) {
          throw (Error) t;
        }
      }
    }

    @Override
    public void abort(Throwable cause) {
      completeWithException(combinedRange, cause);
    }
  }
}
