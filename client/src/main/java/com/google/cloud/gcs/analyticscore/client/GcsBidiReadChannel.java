/*
 * Copyright 2026 Google LLC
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
import static com.google.common.collect.ImmutableList.toImmutableList;

import com.google.api.core.ApiFuture;
import com.google.api.core.ApiFutureCallback;
import com.google.api.core.ApiFutures;
import com.google.cloud.ReadChannel;
import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.BlobReadSession;
import com.google.cloud.storage.RangeSpec;
import com.google.cloud.storage.ReadProjectionConfigs;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.ZeroCopySupport.DisposableByteString;
import com.google.common.base.Supplier;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.protobuf.ByteString;
import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.SeekableByteChannel;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.IntFunction;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class GcsBidiReadChannel extends GcsReadChannel {
  private static final Logger logger = LoggerFactory.getLogger(GcsBidiReadChannel.class);

  private final long bidiClientTimeoutSeconds;
  private final BlobId blobId;
  // Lock order when both are acquired: sessionInitLock -> sessionLock. Neither is held together
  // with `this` (metadata init and super.close()). sessionInitLock serializes waiting on
  // sessionFuture; sessionLock guards closed, blobReadSession swaps, sessionCloseClaimed,
  // sessionReadyFuture, and starting session.readAs without holding it across blocking I/O.
  private final Object sessionInitLock = new Object();
  private final Object sessionLock = new Object();
  private volatile BlobReadSession blobReadSession;
  private boolean sessionCloseClaimed;
  @Nullable private CompletableFuture<Void> sessionReadyFuture;
  private volatile boolean closed = false;
  private volatile long position = 0;
  private final ApiFuture<BlobReadSession> sessionFuture;

  private volatile long objectSize = -1;
  private volatile boolean metadataInitialized = false;

  GcsBidiReadChannel(
      Storage storage,
      GcsItemInfo itemInfo,
      GcsReadOptions readOptions,
      Supplier<ExecutorService> executorServiceSupplier,
      Telemetry telemetry)
      throws IOException {
    super(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);
    this.bidiClientTimeoutSeconds = readOptions.getBidiTimeout();
    this.blobId = initBlobId();
    this.sessionFuture = storage.blobReadSession(blobId);
  }

  GcsBidiReadChannel(
      Storage storage,
      GcsItemId itemId,
      GcsReadOptions readOptions,
      Supplier<ExecutorService> executorServiceSupplier,
      Telemetry telemetry)
      throws IOException {
    this(storage, itemId, readOptions, executorServiceSupplier, telemetry, null);
  }

  GcsBidiReadChannel(
      Storage storage,
      GcsItemId itemId,
      GcsReadOptions readOptions,
      Supplier<ExecutorService> executorServiceSupplier,
      Telemetry telemetry,
      ItemInfoProvider itemInfoProvider)
      throws IOException {
    super(storage, itemId, readOptions, executorServiceSupplier, telemetry, itemInfoProvider);
    this.bidiClientTimeoutSeconds = readOptions.getBidiTimeout();
    this.blobId = initBlobId();
    this.sessionFuture = storage.blobReadSession(blobId);
  }

  @Override
  protected ReadStrategy createReadStrategy(
      Storage storage, GcsItemId itemId, GcsReadOptions readOptions, GcsItemInfo itemInfo) {
    return new ReadStrategy() {
      @Override
      public ReadChannel getReadChannel(long requestedPosition, int bytesToRead) {
        throw new UnsupportedOperationException(
            "Standard read is not supported on Bidi channel yet.");
      }

      @Override
      public void position(long newPosition) {}

      @Override
      public long getLimit() {
        return 0;
      }

      @Override
      public boolean isEof(long position) {
        return true;
      }

      /**
       * Bidi sessions have no SDK {@link ReadChannel}; metadata comes from {@link
       * BlobReadSession#getBlobInfo()} in {@link #ensureMetadataInitialized()} instead.
       */
      @Override
      @Nullable
      public ReadChannel getSdkReadChannel() {
        return null;
      }

      @Override
      public void close() {}
    };
  }

  @Override
  public int read(ByteBuffer dst) throws IOException {
    if (!isOpen()) {
      throw new ClosedChannelException();
    }
    if (!dst.hasRemaining()) {
      return 0;
    }
    long objectSize = size();
    if (position >= objectSize) {
      return -1;
    }
    long bytesToRequest = Math.min((long) dst.remaining(), objectSize - position);
    int bytesRead = readBytesFromSession(dst, position, bytesToRequest);
    if (bytesRead > 0) {
      position += bytesRead;
    }
    return bytesRead;
  }

  @Override
  public long position() throws IOException {
    if (!isOpen()) {
      throw new ClosedChannelException();
    }
    return position;
  }

  @Override
  public SeekableByteChannel position(long newPosition) throws IOException {
    if (!isOpen()) {
      throw new ClosedChannelException();
    }
    if (newPosition < 0) {
      throw new EOFException(
          String.format(
              "Invalid seek offset: position value (%d) must be >= 0 for '%s'",
              newPosition, itemId));
    }
    this.position = newPosition;
    return this;
  }

  @Override
  public long size() throws IOException {
    if (!isOpen()) {
      throw new ClosedChannelException();
    }
    ensureMetadataInitialized();
    return objectSize;
  }

  @Override
  public void readVectored(List<GcsObjectRange> ranges, IntFunction<ByteBuffer> allocate)
      throws IOException {
    readVectoredRanges(ranges, allocate, /* prefetch= */ false);
  }

  /** Reads prefetch ranges through the bidi read session without merging ranges. */
  @Override
  public void prefetchVectored(List<GcsObjectRange> ranges, IntFunction<ByteBuffer> allocate)
      throws IOException {
    readVectoredRanges(ranges, allocate, /* prefetch= */ true);
  }

  /**
   * No-op because bidi prefetches are issued directly on the bidi read session and do not queue at
   * low priority on {@link PrioritizedReadExecutorService}.
   */
  @Override
  public void promotePrefetch(GcsObjectRange range) {
    checkNotNull(range, "range cannot be null");
  }

  private void readVectoredRanges(
      List<GcsObjectRange> ranges, IntFunction<ByteBuffer> allocate, boolean prefetch)
      throws IOException {
    if (closed) {
      ClosedChannelException e = newClosedChannelException();
      completeRangesExceptionally(ranges, e);
      throw e;
    }
    ImmutableList<GcsObjectRange> pendingRanges =
        VectoredIoUtil.completeDegenerateRanges(ranges, itemId).stream()
            .filter(range -> !range.getByteBufferFuture().isDone())
            .collect(toImmutableList());
    if (pendingRanges.isEmpty()) {
      return;
    }
    if (prefetch && blobReadSession == null && !sessionFuture.isDone()) {
      deferPrefetchUntilSessionReady(pendingRanges, allocate);
      return;
    }
    try {
      BlobReadSession unused = getBlobReadSession();
    } catch (IOException | RuntimeException e) {
      completeRangesExceptionally(pendingRanges, e);
      throw e;
    }
    submitCombinedRanges(pendingRanges, allocate, prefetch);
  }

  private void deferPrefetchUntilSessionReady(
      ImmutableList<GcsObjectRange> pendingRanges, IntFunction<ByteBuffer> allocate)
      throws ClosedChannelException {
    boolean alreadyClosed = false;
    boolean sessionReady = false;
    boolean attachSessionListener = false;
    CompletableFuture<Void> readyFuture = null;
    ExecutorService executor;
    try {
      executor = checkNotNull(executorServiceSupplier.get(), "Thread pool must not be null");
      synchronized (sessionLock) {
        if (closed) {
          alreadyClosed = true;
        } else if (blobReadSession != null) {
          sessionReady = true;
        } else {
          if (sessionReadyFuture == null) {
            sessionReadyFuture =
                new CompletableFuture<Void>().orTimeout(bidiClientTimeoutSeconds, TimeUnit.SECONDS);
            attachSessionListener = true;
          }
          readyFuture = sessionReadyFuture;
        }
      }
    } catch (Throwable t) {
      completeRangesExceptionally(pendingRanges, t);
      throw t;
    }
    if (alreadyClosed) {
      ClosedChannelException closedException = newClosedChannelException();
      completeRangesExceptionally(pendingRanges, closedException);
      throw closedException;
    }
    if (sessionReady) {
      submitCombinedRanges(pendingRanges, allocate, /* prefetch= */ true);
      return;
    }
    CompletableFuture<Void> targetReadyFuture = readyFuture;
    if (attachSessionListener) {
      try {
        sessionFuture.addListener(
            () -> targetReadyFuture.complete(null), MoreExecutors.directExecutor());
      } catch (Throwable t) {
        targetReadyFuture.completeExceptionally(t);
        completeRangesExceptionally(pendingRanges, t);
        throw t;
      }
    }
    try {
      CompletableFuture<Void> unused =
          targetReadyFuture.whenComplete(
              (ignored, error) ->
                  enqueueDeferredPrefetch(executor, pendingRanges, allocate, error));
    } catch (Throwable t) {
      completeRangesExceptionally(pendingRanges, t);
      throw t;
    }
  }

  private void enqueueDeferredPrefetch(
      ExecutorService executor,
      ImmutableList<GcsObjectRange> pendingRanges,
      IntFunction<ByteBuffer> allocate,
      @Nullable Throwable error) {
    if (allObjectRangesDone(pendingRanges)) {
      return;
    }
    // Dispatch even failures onto the read executor so waiting siblings do not run fallbackRead on
    // close()'s thread or the shared CompletableFuture timeout thread.
    DeferredPrefetchTask task = new DeferredPrefetchTask(pendingRanges, allocate, error);
    try {
      executor.execute(task);
    } catch (Throwable t) {
      task.abort(error != null ? normalizeDeferredFailure(error) : t);
      if (t instanceof Error) {
        throw (Error) t;
      }
    }
  }

  private static boolean allObjectRangesDone(List<GcsObjectRange> ranges) {
    for (GcsObjectRange range : ranges) {
      if (!range.getByteBufferFuture().isDone()) {
        return false;
      }
    }
    return true;
  }

  private static Throwable normalizeDeferredFailure(Throwable error) {
    Throwable cause =
        error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
    if (cause instanceof TimeoutException) {
      return new IOException("Failed to get BlobReadSession due to client timeout limit", cause);
    }
    return cause;
  }

  private void submitDeferredPrefetch(
      ImmutableList<GcsObjectRange> pendingRanges, IntFunction<ByteBuffer> allocate) {
    try {
      if (closed) {
        completeRangesExceptionally(pendingRanges, newClosedChannelException());
        return;
      }
      ImmutableList<GcsObjectRange> activeRanges =
          pendingRanges.stream()
              .filter(range -> !range.getByteBufferFuture().isDone())
              .collect(toImmutableList());
      if (activeRanges.isEmpty()) {
        return;
      }
      BlobReadSession unused = getBlobReadSession();
      submitCombinedRanges(activeRanges, allocate, /* prefetch= */ true);
    } catch (Throwable t) {
      completeRangesExceptionally(pendingRanges, t);
      if (t instanceof Error) {
        throw (Error) t;
      }
    }
  }

  private void submitCombinedRanges(
      ImmutableList<GcsObjectRange> pendingRanges,
      IntFunction<ByteBuffer> allocate,
      boolean prefetch)
      throws ClosedChannelException {
    GcsVectoredReadOptions vectoredReadOptions = readOptions.getGcsVectoredReadOptions();
    ImmutableList<GcsObjectCombinedRange> combinedRanges =
        buildCombinedRanges(pendingRanges, prefetch, vectoredReadOptions);
    for (int i = 0; i < combinedRanges.size(); i++) {
      GcsObjectCombinedRange combinedRange = combinedRanges.get(i);
      try {
        ApiFuture<DisposableByteString> futureBytes =
            startRead(combinedRange.getOffset(), combinedRange.getLength());
        attachReadCallback(futureBytes, combinedRange, allocate);
      } catch (ClosedChannelException e) {
        for (int j = i; j < combinedRanges.size(); j++) {
          completeRangesExceptionally(combinedRanges.get(j).getUnderlyingRanges(), e);
        }
        throw e;
      } catch (IOException | RuntimeException e) {
        completeWithException(combinedRange, e);
      }
    }
  }

  @Override
  public boolean isOpen() {
    return !closed && super.isOpen();
  }

  @Override
  public void close() throws IOException {
    if (closed) {
      return;
    }
    BlobReadSession sessionToClose;
    CompletableFuture<Void> readyFutureToFail;
    synchronized (sessionLock) {
      if (closed) {
        return;
      }
      closed = true;
      sessionToClose = blobReadSession;
      blobReadSession = null;
      if (sessionToClose != null) {
        sessionCloseClaimed = true;
      }
      readyFutureToFail = sessionReadyFuture;
      sessionReadyFuture = null;
    }
    try {
      super.close();
    } finally {
      try {
        if (readyFutureToFail != null) {
          readyFutureToFail.completeExceptionally(newClosedChannelException());
        }
      } finally {
        if (sessionToClose != null) {
          sessionToClose.close();
        } else {
          closePendingSession();
        }
      }
    }
  }

  private void closePendingSession() {
    if (sessionFuture.isDone()) {
      BlobReadSession resolved = getCompletedSessionOrNull();
      if (resolved != null && claimSessionClose()) {
        closeSessionQuietly(resolved);
      }
      return;
    }
    // Do not cancel sessionFuture: a concurrent awaitSessionFuture() does not map
    // CancellationException.
    ApiFutures.addCallback(
        sessionFuture,
        new ApiFutureCallback<BlobReadSession>() {
          @Override
          public void onSuccess(@Nullable BlobReadSession resolved) {
            if (resolved == null || !claimSessionClose()) {
              return;
            }
            // Offload off the SDK completion thread because BlobReadSession.close() blocks waiting
            // for stream teardown; if the executor is shut down, storage teardown handles it.
            try {
              ExecutorService executor = executorServiceSupplier.get();
              if (executor == null) {
                logger.warn("Skipping async close of bidi read session for {}: null pool", blobId);
                return;
              }
              executor.execute(() -> closeSessionQuietly(resolved));
            } catch (RuntimeException e) {
              logger.warn("Skipping async close of bidi read session for {}", blobId, e);
            }
          }

          @Override
          public void onFailure(Throwable t) {
            logger.debug("Pending bidi read session failed after close for {}", blobId, t);
          }
        },
        MoreExecutors.directExecutor());
  }

  @Nullable
  private BlobReadSession getCompletedSessionOrNull() {
    try {
      return sessionFuture.get(0, TimeUnit.NANOSECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return null;
    } catch (ExecutionException | TimeoutException | RuntimeException e) {
      return null;
    }
  }

  private boolean claimSessionClose() {
    synchronized (sessionLock) {
      if (sessionCloseClaimed) {
        return false;
      }
      sessionCloseClaimed = true;
      return true;
    }
  }

  private void closeSessionQuietly(BlobReadSession session) {
    try {
      session.close();
    } catch (IOException | RuntimeException e) {
      logger.warn("Failed to close late-resolved bidi read session for {}", blobId, e);
    }
  }

  private BlobId initBlobId() {
    checkArgument(itemId.getObjectName().isPresent(), "ObjectName cannot be empty");
    return toReadBlobId(itemId);
  }

  private int readBytesFromSession(ByteBuffer dst, long offset, long length) throws IOException {
    BlobReadSession unused = getBlobReadSession();
    ApiFuture<DisposableByteString> futureBytes = startRead(offset, length);
    try (DisposableByteString dbs = futureBytes.get(bidiClientTimeoutSeconds, TimeUnit.SECONDS)) {
      ByteString byteString = dbs.byteString();
      int bytesRead = byteString.size();
      if (bytesRead > 0) {
        byteString.copyTo(dst);
      }
      return bytesRead;
    } catch (InterruptedException e) {
      futureBytes.cancel(true);
      Thread.currentThread().interrupt();
      throw new IOException("Thread interrupted while reading from stream", e);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof StorageException && ((StorageException) cause).getCode() == 404) {
        throw new FileNotFoundException("Object not found during read: " + blobId);
      }
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      throw new IOException("Failed to read bytes from bidirectional session", e);
    } catch (TimeoutException e) {
      futureBytes.cancel(true);
      throw new IOException("Timed out waiting for bytes from bidirectional stream", e);
    }
  }

  private void ensureMetadataInitialized() throws IOException {
    if (metadataInitialized) {
      return;
    }
    // Wait on the session outside synchronized (this) so close() does not block in super.close().
    BlobInfo blobInfo = null;
    IOException sessionFailure = null;
    try {
      BlobReadSession session = getBlobReadSession();
      blobInfo = (session != null) ? session.getBlobInfo() : null;
    } catch (ClosedChannelException | FileNotFoundException e) {
      throw e;
    } catch (IOException e) {
      logger.debug("Falling back to item info lookup for {}", blobId, e);
      sessionFailure = e;
    }

    synchronized (this) {
      if (closed) {
        throw newClosedChannelException();
      }
      if (metadataInitialized) {
        return;
      }
      if (blobInfo == null || blobInfo.getSize() == null || blobInfo.getSize() < 0) {
        this.objectSize = resolveSizeFromItemInfo(sessionFailure);
      } else {
        this.objectSize = blobInfo.getSize();
        if (!hasResolvedSize(itemInfo)) {
          Long generation = blobInfo.getGeneration();
          updateGcsItemMetadata(
              new GcsReadChannelMetadataExtractor.ExtractedMetadata(
                  this.objectSize, generation != null ? generation : -1L));
        }
      }
      this.metadataInitialized = true;
    }
  }

  private long resolveSizeFromItemInfo(@Nullable IOException sessionFailure) throws IOException {
    try {
      long size = super.size();
      if (size < 0) {
        throw new IOException("Unable to resolve object size for " + blobId);
      }
      return size;
    } catch (IOException fallbackFailure) {
      if (sessionFailure != null) {
        fallbackFailure.addSuppressed(sessionFailure);
      }
      throw fallbackFailure;
    }
  }

  private BlobReadSession getBlobReadSession() throws IOException {
    BlobReadSession session = blobReadSession;
    if (session != null) {
      return session;
    }
    boolean closedDuringLookup = false;
    BlobReadSession resolvedAfterClose = null;
    BlobReadSession publishedSession = null;
    CompletableFuture<Void> readyFutureToComplete = null;
    synchronized (sessionInitLock) {
      session = blobReadSession;
      if (session != null) {
        return session;
      }
      if (closed) {
        throw newClosedChannelException();
      }
      BlobReadSession resolved = awaitSessionFuture();
      synchronized (sessionLock) {
        if (closed) {
          closedDuringLookup = true;
          if (resolved != null && !sessionCloseClaimed) {
            sessionCloseClaimed = true;
            resolvedAfterClose = resolved;
          }
        } else {
          blobReadSession = resolved;
          publishedSession = resolved;
          readyFutureToComplete = sessionReadyFuture;
          sessionReadyFuture = null;
        }
      }
    }
    if (readyFutureToComplete != null) {
      readyFutureToComplete.complete(null);
    }
    if (!closedDuringLookup) {
      return publishedSession;
    }
    ClosedChannelException closedException = newClosedChannelException();
    if (resolvedAfterClose != null) {
      try {
        resolvedAfterClose.close();
      } catch (IOException | RuntimeException e) {
        closedException.addSuppressed(e);
      }
    }
    throw closedException;
  }

  private BlobReadSession awaitSessionFuture() throws IOException {
    try {
      return this.sessionFuture.get(bidiClientTimeoutSeconds, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("Failed to get BlobReadSession due to thread interruption", e);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof StorageException && ((StorageException) cause).getCode() == 404) {
        throw new FileNotFoundException("Object not found: " + blobId);
      }
      throw new IOException("Failed to get BlobReadSession", e);
    } catch (TimeoutException e) {
      throw new IOException("Failed to get BlobReadSession due to client timeout limit", e);
    }
  }

  private ApiFuture<DisposableByteString> startRead(long offset, long length) throws IOException {
    synchronized (sessionLock) {
      if (closed) {
        throw newClosedChannelException();
      }
      BlobReadSession session = blobReadSession;
      if (session == null) {
        throw new IOException("Bidi read session is not initialized.");
      }
      return session.readAs(
          ReadProjectionConfigs.asFutureByteString().withRangeSpec(RangeSpec.of(offset, length)));
    }
  }

  private final class DeferredPrefetchTask implements AbortableTask {
    private final ImmutableList<GcsObjectRange> pendingRanges;
    private final IntFunction<ByteBuffer> allocate;
    @Nullable private final Throwable failure;

    private DeferredPrefetchTask(
        ImmutableList<GcsObjectRange> pendingRanges,
        IntFunction<ByteBuffer> allocate,
        @Nullable Throwable failure) {
      this.pendingRanges = pendingRanges;
      this.allocate = allocate;
      this.failure = failure;
    }

    @Override
    public void run() {
      if (failure != null) {
        abort(normalizeDeferredFailure(failure));
        return;
      }
      submitDeferredPrefetch(pendingRanges, allocate);
    }

    @Override
    public void abort(Throwable cause) {
      completeRangesExceptionally(pendingRanges, cause);
    }
  }

  private static ClosedChannelException newClosedChannelException() {
    return new ClosedChannelException() {
      @Override
      public String getMessage() {
        return "Reader is closed.";
      }
    };
  }

  private void attachReadCallback(
      ApiFuture<DisposableByteString> futureBytes,
      GcsObjectCombinedRange combinedRange,
      IntFunction<ByteBuffer> allocate) {

    ApiFutures.addCallback(
        futureBytes,
        new ApiFutureCallback<DisposableByteString>() {
          @Override
          public void onFailure(Throwable t) {
            completeWithException(combinedRange, t);
            logger.debug(
                "Vectored Read failed for combined range starting from {} with length {} "
                    + "({} underlying ranges)",
                combinedRange.getOffset(),
                combinedRange.getLength(),
                combinedRange.getUnderlyingRanges().size());
          }

          @Override
          public void onSuccess(DisposableByteString disposableByteString) {
            try {
              processBytesAndCompleteRanges(disposableByteString, combinedRange, allocate);
            } catch (Throwable t) {
              completeWithException(combinedRange, t);
            }
          }
        },
        executorServiceSupplier.get());
  }

  private void processBytesAndCompleteRanges(
      DisposableByteString disposableByteString,
      GcsObjectCombinedRange combinedRange,
      IntFunction<ByteBuffer> allocate)
      throws IOException {
    try (DisposableByteString dbs = disposableByteString) {
      // Every child range may have been cancelled while the read was in flight.
      if (allRangesDone(combinedRange)) {
        return;
      }
      ByteString byteString = dbs.byteString();
      int bytesRead = byteString.size();
      if (bytesRead > combinedRange.getLength()) {
        throw new IOException(
            String.format(
                "Received more bytes (%d) than requested (%d) for combined range: %s, path: %s",
                bytesRead, combinedRange.getLength(), combinedRange, itemId));
      }
      ByteBuffer buf = allocate.apply(bytesRead);
      if (buf == null) {
        throw new NullPointerException("Allocator returned a null ByteBuffer!");
      }
      for (ByteBuffer b : byteString.asReadOnlyByteBufferList()) {
        buf.put(b);
      }
      buf.flip();
      ImmutableList<GcsObjectRange> underlyingRanges = combinedRange.getUnderlyingRanges();
      if (underlyingRanges.size() == 1 && bytesRead >= combinedRange.getLength()) {
        // Single range that was fully read: hand the buffer over without slicing.
        underlyingRanges.get(0).getByteBufferFuture().complete(buf);
        return;
      }
      for (GcsObjectRange underlyingRange : underlyingRanges) {
        completeUnderlyingRange(combinedRange, underlyingRange, bytesRead, buf);
      }
    }
  }

  /**
   * Completes {@code underlyingRange} with a view over {@code dataBuffer} if the bytes actually
   * returned for {@code combinedRange} cover it entirely; otherwise fails it with an {@link
   * EOFException} rather than handing out a truncated buffer.
   */
  private void completeUnderlyingRange(
      GcsObjectCombinedRange combinedRange,
      GcsObjectRange underlyingRange,
      int bytesRead,
      ByteBuffer dataBuffer) {
    long maxPosition = combinedRange.getOffset() + bytesRead;
    long underlyingRangeEnd = underlyingRange.getOffset() + underlyingRange.getLength();
    if (underlyingRangeEnd <= maxPosition) {
      underlyingRange
          .getByteBufferFuture()
          .complete(
              VectoredIoUtil.fetchUnderlyingRangeData(dataBuffer, combinedRange, underlyingRange));
      return;
    }
    underlyingRange
        .getByteBufferFuture()
        .completeExceptionally(
            new EOFException(
                String.format(
                    "EOF reached before child range could be populated, childRange: %s, "
                        + "combinedRange: %s, expected length: %d, readBytes: %d, path: %s",
                    underlyingRange, combinedRange, combinedRange.getLength(), bytesRead, itemId)));
  }

  private static void completeWithException(GcsObjectCombinedRange combinedRange, Throwable t) {
    for (GcsObjectRange underlyingRange : combinedRange.getUnderlyingRanges()) {
      underlyingRange.getByteBufferFuture().completeExceptionally(t);
    }
  }
}
