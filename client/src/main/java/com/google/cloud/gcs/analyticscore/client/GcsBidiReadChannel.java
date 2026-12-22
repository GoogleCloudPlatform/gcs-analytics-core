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
import com.google.protobuf.ByteString;
import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.SeekableByteChannel;
import java.util.List;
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
  private volatile BlobReadSession blobReadSession;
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
    position += bytesRead;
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
      ClosedChannelException e =
          new ClosedChannelException() {
            @Override
            public String getMessage() {
              return "Reader is closed.";
            }
          };
      for (GcsObjectRange range : ranges) {
        range.getByteBufferFuture().completeExceptionally(e);
      }
      throw e;
    }
    ImmutableList<GcsObjectRange> pendingRanges =
        VectoredIoUtil.completeDegenerateRanges(ranges, itemId).stream()
            .filter(range -> !range.getByteBufferFuture().isDone())
            .collect(toImmutableList());
    if (pendingRanges.isEmpty()) {
      return;
    }
    BlobReadSession session;
    try {
      session = getBlobReadSession();
    } catch (IOException | RuntimeException e) {
      for (GcsObjectRange range : pendingRanges) {
        range.getByteBufferFuture().completeExceptionally(e);
      }
      throw e;
    }
    GcsVectoredReadOptions vectoredReadOptions = readOptions.getGcsVectoredReadOptions();
    ImmutableList<GcsObjectCombinedRange> combinedRanges =
        buildCombinedRanges(pendingRanges, prefetch, vectoredReadOptions);
    for (GcsObjectCombinedRange combinedRange : combinedRanges) {
      try {
        readAndAttachCallback(combinedRange, session, allocate);
      } catch (RuntimeException e) {
        completeWithException(combinedRange, e);
      }
    }
  }

  @Override
  public void close() throws IOException {
    if (closed) {
      return;
    }
    synchronized (this) {
      closed = true;
      try {
        super.close();
      } finally {
        if (blobReadSession != null) {
          blobReadSession.close();
          blobReadSession = null;
        }
      }
    }
  }

  private BlobId initBlobId() {
    checkArgument(itemId.getObjectName().isPresent(), "ObjectName cannot be empty");
    return toReadBlobId(itemId);
  }

  private int readBytesFromSession(ByteBuffer dst, long offset, long length) throws IOException {
    BlobReadSession session = getBlobReadSession();
    ApiFuture<DisposableByteString> futureBytes =
        session.readAs(
            ReadProjectionConfigs.asFutureByteString().withRangeSpec(RangeSpec.of(offset, length)));
    try (DisposableByteString dbs = futureBytes.get(bidiClientTimeoutSeconds, TimeUnit.SECONDS)) {
      ByteString byteString = dbs.byteString();
      int bytesRead = byteString.size();
      if (bytesRead <= 0) {
        throw new IOException(
            String.format(
                "Received empty response (%d bytes) from bidi read session for %s at offset %d "
                    + "(requested %d bytes, object size %d)",
                bytesRead, itemId, offset, length, objectSize));
      }
      if (bytesRead > length) {
        throw new IOException(
            String.format(
                "Received more bytes (%d) than requested (%d) from bidi read session for %s at "
                    + "offset %d",
                bytesRead, length, itemId, offset));
      }
      byteString.copyTo(dst);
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
    synchronized (this) {
      if (metadataInitialized) {
        return;
      }
      BlobInfo blobInfo = null;
      IOException sessionFailure = null;
      try {
        BlobReadSession session = getBlobReadSession();
        blobInfo = (session != null) ? session.getBlobInfo() : null;
      } catch (FileNotFoundException e) {
        throw e;
      } catch (IOException e) {
        logger.debug("Falling back to item info lookup for {}", blobId, e);
        sessionFailure = e;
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
    if (blobReadSession != null) {
      return blobReadSession;
    }
    synchronized (this) {
      if (closed) {
        throw new IOException("Reader is closed.");
      }
      if (blobReadSession == null) {
        try {
          blobReadSession = this.sessionFuture.get(bidiClientTimeoutSeconds, TimeUnit.SECONDS);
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
    }
    return blobReadSession;
  }

  private void readAndAttachCallback(
      GcsObjectCombinedRange combinedRange,
      BlobReadSession session,
      IntFunction<ByteBuffer> allocate) {
    ApiFuture<DisposableByteString> futureBytes =
        session.readAs(
            ReadProjectionConfigs.asFutureByteString()
                .withRangeSpec(RangeSpec.of(combinedRange.getOffset(), combinedRange.getLength())));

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
