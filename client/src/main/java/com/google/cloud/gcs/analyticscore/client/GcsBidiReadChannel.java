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
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntFunction;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class GcsBidiReadChannel extends GcsReadChannel {
  private static final Logger logger = LoggerFactory.getLogger(GcsBidiReadChannel.class);

  private final long bidiClientTimeoutSeconds;
  private final BlobId blobId;
  // Guards closed, publishing or clearing blobReadSession, sessionLease, sessionFuture,
  // sessionCloseClaimed, and starting session.readAs. Never acquired together with `this` or held
  // across blocking I/O.
  private final Object sessionLock = new Object();
  private final Set<ApiFuture<?>> inFlightReadFutures = ConcurrentHashMap.newKeySet();
  private final AtomicBoolean idleRetryAttempted = new AtomicBoolean(false);
  @Nullable private volatile GcsBidiSessionRegistry.Lease sessionLease;
  private boolean ownsPrivateSession = true;
  private volatile BlobReadSession blobReadSession;
  private boolean sessionCloseClaimed;
  private volatile boolean closed = false;
  private volatile boolean deliveredBytes = false;
  private volatile long position = 0;
  private volatile ApiFuture<BlobReadSession> sessionFuture;

  private volatile long objectSize = -1;
  private volatile boolean metadataInitialized = false;

  GcsBidiReadChannel(
      Storage storage,
      GcsItemInfo itemInfo,
      GcsReadOptions readOptions,
      Supplier<ExecutorService> executorServiceSupplier,
      Telemetry telemetry)
      throws IOException {
    this(storage, itemInfo, readOptions, executorServiceSupplier, telemetry, null);
  }

  GcsBidiReadChannel(
      Storage storage,
      GcsItemInfo itemInfo,
      GcsReadOptions readOptions,
      Supplier<ExecutorService> executorServiceSupplier,
      Telemetry telemetry,
      @Nullable GcsBidiSessionRegistry sessionRegistry)
      throws IOException {
    super(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);
    this.bidiClientTimeoutSeconds = readOptions.getBidiTimeout();
    this.blobId = initBlobId();
    initSession(sessionRegistry);
  }

  GcsBidiReadChannel(
      Storage storage,
      GcsItemId itemId,
      GcsReadOptions readOptions,
      Supplier<ExecutorService> executorServiceSupplier,
      Telemetry telemetry)
      throws IOException {
    this(storage, itemId, readOptions, executorServiceSupplier, telemetry, null, null);
  }

  GcsBidiReadChannel(
      Storage storage,
      GcsItemId itemId,
      GcsReadOptions readOptions,
      Supplier<ExecutorService> executorServiceSupplier,
      Telemetry telemetry,
      ItemInfoProvider itemInfoProvider)
      throws IOException {
    this(storage, itemId, readOptions, executorServiceSupplier, telemetry, itemInfoProvider, null);
  }

  GcsBidiReadChannel(
      Storage storage,
      GcsItemId itemId,
      GcsReadOptions readOptions,
      Supplier<ExecutorService> executorServiceSupplier,
      Telemetry telemetry,
      @Nullable ItemInfoProvider itemInfoProvider,
      @Nullable GcsBidiSessionRegistry sessionRegistry)
      throws IOException {
    super(storage, itemId, readOptions, executorServiceSupplier, telemetry, itemInfoProvider);
    this.bidiClientTimeoutSeconds = readOptions.getBidiTimeout();
    this.blobId = initBlobId();
    initSession(sessionRegistry);
  }

  private void initSession(@Nullable GcsBidiSessionRegistry sessionRegistry) {
    if (sessionRegistry != null
        && readOptions.getDecryptionKey().isEmpty()
        && blobId.getGeneration() != null
        && blobId.getGeneration() > 0L) {
      GcsBidiSessionRegistry.SessionKey key =
          new GcsBidiSessionRegistry.SessionKey(
              blobId.getBucket(),
              blobId.getName(),
              blobId.getGeneration(),
              readOptions.getUserProjectId().orElse(null));
      GcsBidiSessionRegistry.Lease lease =
          sessionRegistry.acquire(key, () -> storage.blobReadSession(blobId));
      if (lease != null) {
        this.sessionLease = lease;
        this.ownsPrivateSession = false;
        this.sessionFuture = lease.getSessionFuture();
        return;
      }
    }
    this.sessionLease = null;
    this.ownsPrivateSession = true;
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

  /**
   * Reads prefetch ranges through the bidi read session without merging ranges. Rejects with an
   * {@link IOException} while the session is still connecting so callers do not block.
   */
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
      IOException notReady = new IOException("Bidi read session is not ready yet.");
      completeRangesExceptionally(pendingRanges, notReady);
      throw notReady;
    }
    BlobReadSession session;
    try {
      session = getBlobReadSession();
    } catch (IOException | RuntimeException e) {
      completeRangesExceptionally(pendingRanges, e);
      throw e;
    }
    submitCombinedRanges(session, pendingRanges, allocate, prefetch);
  }

  private void submitCombinedRanges(
      BlobReadSession session,
      ImmutableList<GcsObjectRange> pendingRanges,
      IntFunction<ByteBuffer> allocate,
      boolean prefetch)
      throws ClosedChannelException {
    GcsVectoredReadOptions vectoredReadOptions = readOptions.getGcsVectoredReadOptions();
    ImmutableList<GcsObjectCombinedRange> combinedRanges =
        buildCombinedRanges(pendingRanges, prefetch, vectoredReadOptions);
    GcsBidiSessionRegistry.Lease channelLease = this.sessionLease;
    for (int i = 0; i < combinedRanges.size(); i++) {
      GcsObjectCombinedRange combinedRange = combinedRanges.get(i);
      GcsBidiSessionRegistry.Lease readLease =
          channelLease != null ? channelLease.acquireChildLease() : null;
      try {
        ApiFuture<DisposableByteString> futureBytes =
            startRead(session, combinedRange.getOffset(), combinedRange.getLength());
        attachReadCallback(futureBytes, combinedRange, allocate, channelLease, readLease);
      } catch (ClosedChannelException e) {
        if (readLease != null) {
          readLease.close();
        }
        for (int j = i; j < combinedRanges.size(); j++) {
          completeWithException(combinedRanges.get(j), e);
        }
        throw e;
      } catch (RuntimeException e) {
        if (readLease != null) {
          readLease.close();
        }
        if (channelLease != null) {
          channelLease.retire();
        }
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
    GcsBidiSessionRegistry.Lease leaseToRelease;
    BlobReadSession sessionToClose = null;
    ApiFuture<BlobReadSession> pendingPrivateFuture = null;
    synchronized (sessionLock) {
      if (closed) {
        return;
      }
      closed = true;
      leaseToRelease = sessionLease;
      sessionLease = null;
      if (leaseToRelease == null) {
        sessionToClose = blobReadSession;
        blobReadSession = null;
        if (sessionToClose != null) {
          sessionCloseClaimed = true;
        } else {
          pendingPrivateFuture = sessionFuture;
        }
      } else {
        blobReadSession = null;
      }
    }
    cancelInFlightReads();
    try {
      super.close();
    } finally {
      if (leaseToRelease != null) {
        leaseToRelease.close();
      } else if (sessionToClose != null) {
        sessionToClose.close();
      } else if (pendingPrivateFuture != null) {
        closePendingPrivateSession(pendingPrivateFuture);
      }
    }
  }

  private void cancelInFlightReads() {
    if (inFlightReadFutures.isEmpty()) {
      return;
    }
    List<ApiFuture<?>> snapshot = new ArrayList<>(inFlightReadFutures);
    inFlightReadFutures.clear();
    for (ApiFuture<?> future : snapshot) {
      future.cancel(true);
    }
  }

  private void closePendingPrivateSession(ApiFuture<BlobReadSession> pendingFuture) {
    ApiFutures.addCallback(
        pendingFuture,
        new ApiFutureCallback<BlobReadSession>() {
          @Override
          public void onSuccess(BlobReadSession resolved) {
            if (resolved == null) {
              return;
            }
            boolean shouldClose;
            synchronized (sessionLock) {
              shouldClose = !sessionCloseClaimed;
              if (shouldClose) {
                sessionCloseClaimed = true;
              }
            }
            if (shouldClose) {
              try {
                resolved.close();
              } catch (IOException | RuntimeException e) {
                logger.debug("Exception closing pending BlobReadSession after channel close", e);
              }
            }
          }

          @Override
          public void onFailure(Throwable t) {
            // Session creation failed; nothing to close.
          }
        },
        MoreExecutors.directExecutor());
  }

  private BlobId initBlobId() {
    checkArgument(itemId.getObjectName().isPresent(), "ObjectName cannot be empty");
    return toReadBlobId(itemId);
  }

  private int readBytesFromSession(ByteBuffer dst, long offset, long length) throws IOException {
    return readBytesFromSessionOnce(dst, offset, length, /* allowIdleRetry= */ true);
  }

  private int readBytesFromSessionOnce(
      ByteBuffer dst, long offset, long length, boolean allowIdleRetry) throws IOException {
    GcsBidiSessionRegistry.Lease activeLease = this.sessionLease;
    GcsBidiSessionRegistry.Lease readLease =
        activeLease != null ? activeLease.acquireChildLease() : null;
    ApiFuture<DisposableByteString> futureBytes = null;
    try {
      BlobReadSession session = getBlobReadSession();
      futureBytes = startRead(session, offset, length);
      try (DisposableByteString dbs = futureBytes.get(bidiClientTimeoutSeconds, TimeUnit.SECONDS)) {
        ByteString byteString = dbs.byteString();
        int bytesRead = byteString.size();
        if (bytesRead > 0) {
          byteString.copyTo(dst);
          deliveredBytes = true;
        }
        return bytesRead;
      } catch (InterruptedException e) {
        futureBytes.cancel(true);
        Thread.currentThread().interrupt();
        // Caller-thread interruption cancels only this read; do not retire a shared session.
        throw new IOException("Thread interrupted while reading from stream", e);
      } catch (ExecutionException e) {
        Throwable cause = e.getCause();
        if (cause instanceof StorageException && ((StorageException) cause).getCode() == 404) {
          throw new FileNotFoundException("Object not found during read: " + blobId);
        }
        if (allowIdleRetry && canRetryStaleIdleSession(activeLease)) {
          replaceWithFreshPrivateSession(activeLease);
          return readBytesFromSessionOnce(dst, offset, length, /* allowIdleRetry= */ false);
        }
        if (activeLease != null) {
          activeLease.retire();
        }
        if (cause instanceof RuntimeException) {
          throw (RuntimeException) cause;
        }
        if (cause instanceof Error) {
          throw (Error) cause;
        }
        throw new IOException("Failed to read bytes from bidirectional session", e);
      } catch (TimeoutException e) {
        futureBytes.cancel(true);
        if (allowIdleRetry && canRetryStaleIdleSession(activeLease)) {
          replaceWithFreshPrivateSession(activeLease);
          return readBytesFromSessionOnce(dst, offset, length, /* allowIdleRetry= */ false);
        }
        if (activeLease != null) {
          activeLease.retire();
        }
        throw new IOException("Timed out waiting for bytes from bidirectional stream", e);
      }
    } catch (RuntimeException | Error e) {
      if (activeLease != null && !(e instanceof CancellationException)) {
        activeLease.retire();
      }
      throw e;
    } finally {
      if (futureBytes != null) {
        inFlightReadFutures.remove(futureBytes);
      }
      if (readLease != null) {
        readLease.close();
      }
    }
  }

  private boolean canRetryStaleIdleSession(@Nullable GcsBidiSessionRegistry.Lease activeLease) {
    return activeLease != null
        && activeLease.isFromIdle()
        && !deliveredBytes
        && !closed
        && idleRetryAttempted.compareAndSet(false, true);
  }

  private void replaceWithFreshPrivateSession(GcsBidiSessionRegistry.Lease staleLease)
      throws ClosedChannelException {
    staleLease.retire();
    ApiFuture<BlobReadSession> freshFuture = storage.blobReadSession(blobId);
    boolean closedDuringSwap = false;
    synchronized (sessionLock) {
      if (closed) {
        closedDuringSwap = true;
      } else if (this.sessionLease == staleLease) {
        this.sessionLease = null;
        this.ownsPrivateSession = true;
        this.blobReadSession = null;
        this.sessionCloseClaimed = false;
        this.sessionFuture = freshFuture;
      } else {
        closedDuringSwap = true;
      }
    }
    staleLease.close();
    if (closedDuringSwap) {
      closePendingPrivateSession(freshFuture);
      if (closed) {
        throw newClosedChannelException();
      }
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
      blobInfo = getBlobReadSession().getBlobInfo();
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
    if (closed) {
      throw newClosedChannelException();
    }
    BlobReadSession resolved = awaitSessionFuture();
    BlobReadSession resolvedAfterClose = null;
    synchronized (sessionLock) {
      if (!closed) {
        if (resolved == null) {
          throw new IOException("Bidi read session is not initialized.");
        }
        if (blobReadSession == null) {
          blobReadSession = resolved;
        }
        return blobReadSession;
      }
      if (resolved != null && ownsPrivateSession && !sessionCloseClaimed) {
        sessionCloseClaimed = true;
        resolvedAfterClose = resolved;
      }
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

  private ApiFuture<DisposableByteString> startRead(
      BlobReadSession session, long offset, long length) throws ClosedChannelException {
    synchronized (sessionLock) {
      if (closed) {
        throw newClosedChannelException();
      }
      ApiFuture<DisposableByteString> future =
          session.readAs(
              ReadProjectionConfigs.asFutureByteString()
                  .withRangeSpec(RangeSpec.of(offset, length)));
      if (future != null) {
        inFlightReadFutures.add(future);
      }
      return future;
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
      IntFunction<ByteBuffer> allocate,
      @Nullable GcsBidiSessionRegistry.Lease channelLease,
      @Nullable GcsBidiSessionRegistry.Lease readLease) {

    ApiFutures.addCallback(
        futureBytes,
        new ApiFutureCallback<DisposableByteString>() {
          @Override
          public void onFailure(Throwable t) {
            inFlightReadFutures.remove(futureBytes);
            try {
              if (channelLease != null && !(t instanceof CancellationException)) {
                channelLease.retire();
              }
              completeWithException(combinedRange, t);
              logger.debug(
                  "Vectored Read failed for combined range starting from {} with length {} "
                      + "({} underlying ranges)",
                  combinedRange.getOffset(),
                  combinedRange.getLength(),
                  combinedRange.getUnderlyingRanges().size());
            } finally {
              if (readLease != null) {
                readLease.close();
              }
            }
          }

          @Override
          public void onSuccess(DisposableByteString disposableByteString) {
            inFlightReadFutures.remove(futureBytes);
            try {
              deliveredBytes = true;
              processBytesAndCompleteRanges(disposableByteString, combinedRange, allocate);
            } catch (Throwable t) {
              completeWithException(combinedRange, t);
            } finally {
              if (readLease != null) {
                readLease.close();
              }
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
    completeRangesExceptionally(combinedRange.getUnderlyingRanges(), t);
  }
}
