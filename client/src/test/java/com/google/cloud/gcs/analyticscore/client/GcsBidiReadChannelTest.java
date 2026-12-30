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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.api.core.ApiFuture;
import com.google.api.core.ApiFutures;
import com.google.api.core.SettableApiFuture;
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
import com.google.common.util.concurrent.Uninterruptibles;
import com.google.protobuf.ByteString;
import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

class GcsBidiReadChannelTest {

  private static final int KB = 1024;

  @Mock private Storage storage;
  @Mock private BlobReadSession blobReadSession;
  @Mock private ApiFuture<BlobReadSession> sessionFuture;
  @Mock private DisposableByteString disposableByteString;
  @Mock private Telemetry telemetry;

  private GcsItemId itemId;
  private GcsBidiReadChannel reader;
  private ExecutorService directExecutor;
  private Supplier<ExecutorService> executorServiceSupplier;

  @BeforeEach
  void setUp() throws Exception {
    MockitoAnnotations.openMocks(this);
    itemId = GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    directExecutor = com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService();
    executorServiceSupplier = () -> directExecutor;

    when(storage.blobReadSession(any(BlobId.class))).thenReturn(sessionFuture);
    when(sessionFuture.isDone()).thenReturn(true);
    when(sessionFuture.get(anyLong(), any())).thenReturn(blobReadSession);

    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    reader =
        new GcsBidiReadChannel(storage, itemId, readOptions, executorServiceSupplier, telemetry);
  }

  @Test
  void readVectored_success_populatesByteBuffer() throws Exception {
    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();

    byte[] data = new byte[10];
    Arrays.fill(data, (byte) 1);
    ByteString byteString = ByteString.copyFrom(data);

    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString));
    when(disposableByteString.byteString()).thenReturn(byteString);

    IntFunction<ByteBuffer> allocate = ByteBuffer::allocate;

    reader.readVectored(Arrays.asList(range), allocate);

    ByteBuffer result = range.getByteBufferFuture().get();
    assertThat(result).isNotNull();
    assertThat(result.remaining()).isEqualTo(10);
    assertThat(result.get(0)).isEqualTo((byte) 1);
  }

  @Test
  void prefetchVectored_success_readsThroughBidiSession() throws Exception {
    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    byte[] data = new byte[10];
    Arrays.fill(data, (byte) 1);
    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString));
    when(disposableByteString.byteString()).thenReturn(ByteString.copyFrom(data));

    reader.prefetchVectored(Arrays.asList(range), ByteBuffer::allocate);

    assertThat(range.getByteBufferFuture().get().get(0)).isEqualTo((byte) 1);
  }

  @Test
  void prefetchVectored_rangesWithinMergeGap_issuesSeparateReads() throws Exception {
    GcsBidiReadChannel mergingReader = newReaderWithMergeOptions(/* maxMergeGap= */ 100);
    GcsObjectRange first = newRange(/* offset= */ 10, /* length= */ 4);
    GcsObjectRange second = newRange(/* offset= */ 16, /* length= */ 4);
    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString));
    when(disposableByteString.byteString()).thenReturn(sequentialBytes(10, 4));

    mergingReader.prefetchVectored(Arrays.asList(first, second), ByteBuffer::allocate);

    verify(blobReadSession, times(2)).readAs(any());
  }

  @Test
  void prefetchVectored_cancelledWhileInFlight_skipsAllocation() throws Exception {
    GcsObjectRange range = newRange(/* offset= */ 0, /* length= */ 10);
    SettableApiFuture<DisposableByteString> rpcFuture = SettableApiFuture.create();
    when(blobReadSession.readAs(any())).thenReturn(rpcFuture);
    when(disposableByteString.byteString()).thenReturn(sequentialBytes(0, 10));
    AtomicInteger allocations = new AtomicInteger();

    reader.prefetchVectored(
        Arrays.asList(range),
        size -> {
          allocations.incrementAndGet();
          return ByteBuffer.allocate(size);
        });
    range.getByteBufferFuture().cancel(/* mayInterruptIfRunning= */ false);
    rpcFuture.set(disposableByteString);

    assertThat(allocations.get()).isEqualTo(0);
  }

  @Test
  void prefetchVectored_cancelledWhileInFlight_releasesTheResponse() throws Exception {
    GcsObjectRange range = newRange(/* offset= */ 0, /* length= */ 10);
    SettableApiFuture<DisposableByteString> rpcFuture = SettableApiFuture.create();
    when(blobReadSession.readAs(any())).thenReturn(rpcFuture);
    when(disposableByteString.byteString()).thenReturn(sequentialBytes(0, 10));

    reader.prefetchVectored(Arrays.asList(range), ByteBuffer::allocate);
    range.getByteBufferFuture().cancel(/* mayInterruptIfRunning= */ false);
    rpcFuture.set(disposableByteString);

    verify(disposableByteString).close();
  }

  @Test
  void prefetchVectored_rangeAlreadyCancelled_issuesNoReadAndSkipsSessionWait() throws Exception {
    GcsObjectRange range = newRange(/* offset= */ 0, /* length= */ 10);
    range.getByteBufferFuture().cancel(/* mayInterruptIfRunning= */ false);

    reader.prefetchVectored(Arrays.asList(range), ByteBuffer::allocate);

    verifyNoInteractions(sessionFuture, blobReadSession);
  }

  @Test
  void prefetchVectored_sessionNotReady_throwsIoExceptionWithoutBlockingAndFailsRanges()
      throws Exception {
    SettableApiFuture<BlobReadSession> pendingSession = SettableApiFuture.create();
    Storage pendingStorage = mock(Storage.class);
    when(pendingStorage.blobReadSession(any(BlobId.class))).thenReturn(pendingSession);
    @SuppressWarnings("unchecked")
    Supplier<ExecutorService> unusedExecutorSupplier = mock(Supplier.class);
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(60).build();
    GcsObjectRange first = newRange(/* offset= */ 0, /* length= */ 4);
    GcsObjectRange second = newRange(/* offset= */ 8, /* length= */ 4);

    try (GcsBidiReadChannel pendingReader =
        new GcsBidiReadChannel(
            pendingStorage, itemId, readOptions, unusedExecutorSupplier, telemetry)) {
      IOException thrown =
          assertThrows(
              IOException.class,
              () ->
                  pendingReader.prefetchVectored(
                      Arrays.asList(first, second), ByteBuffer::allocate));

      assertThat(thrown).isNotInstanceOf(ClosedChannelException.class);
      ExecutionException firstFailure =
          assertThrows(ExecutionException.class, () -> first.getByteBufferFuture().get());
      ExecutionException secondFailure =
          assertThrows(ExecutionException.class, () -> second.getByteBufferFuture().get());
      assertThat(firstFailure).hasCauseThat().isSameInstanceAs(thrown);
      assertThat(secondFailure).hasCauseThat().isSameInstanceAs(thrown);
      pendingSession.set(blobReadSession);
      verifyNoInteractions(blobReadSession, unusedExecutorSupplier);
    }
  }

  @Test
  void prefetchVectored_sessionNotReady_readsOnceSessionResolves() throws Exception {
    SettableApiFuture<BlobReadSession> pendingSession = SettableApiFuture.create();
    Storage pendingStorage = mock(Storage.class);
    when(pendingStorage.blobReadSession(any(BlobId.class))).thenReturn(pendingSession);
    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString));
    when(disposableByteString.byteString()).thenReturn(sequentialBytes(0, 4));
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(60).build();
    GcsObjectRange skipped = newRange(/* offset= */ 0, /* length= */ 4);
    GcsObjectRange later = newRange(/* offset= */ 0, /* length= */ 4);

    try (GcsBidiReadChannel pendingReader =
        new GcsBidiReadChannel(
            pendingStorage, itemId, readOptions, executorServiceSupplier, telemetry)) {
      assertThrows(
          IOException.class,
          () -> pendingReader.prefetchVectored(Arrays.asList(skipped), ByteBuffer::allocate));

      pendingSession.set(blobReadSession);
      pendingReader.prefetchVectored(Arrays.asList(later), ByteBuffer::allocate);

      assertThat(toByteArray(later.getByteBufferFuture().get())).isEqualTo(new byte[] {0, 1, 2, 3});
    }
  }

  @Test
  void prefetchVectored_concurrentCloseDuringReadAs_waitsBeforeClosingSession() throws Exception {
    GcsObjectRange warmup = newRange(/* offset= */ 0, /* length= */ 4);
    GcsObjectRange range = newRange(/* offset= */ 4, /* length= */ 4);
    CountDownLatch enteredReadAs = new CountDownLatch(1);
    CountDownLatch releaseReadAs = new CountDownLatch(1);
    AtomicBoolean sessionClosed = new AtomicBoolean();
    AtomicBoolean readAsSawClosedSession = new AtomicBoolean();
    when(disposableByteString.byteString()).thenReturn(sequentialBytes(0, 4));
    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString))
        .thenAnswer(
            invocation -> {
              enteredReadAs.countDown();
              boolean unused =
                  Uninterruptibles.awaitUninterruptibly(releaseReadAs, 5, TimeUnit.SECONDS);
              readAsSawClosedSession.set(sessionClosed.get());
              return ApiFutures.immediateFuture(disposableByteString);
            });
    doAnswer(
            invocation -> {
              sessionClosed.set(true);
              return null;
            })
        .when(blobReadSession)
        .close();
    reader.readVectored(Arrays.asList(warmup), ByteBuffer::allocate);
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<?> prefetch =
          pool.submit(
              () -> {
                reader.prefetchVectored(Arrays.asList(range), ByteBuffer::allocate);
                return null;
              });
      assertThat(enteredReadAs.await(5, TimeUnit.SECONDS)).isTrue();
      Future<?> closing =
          pool.submit(
              () -> {
                reader.close();
                return null;
              });
      assertThrows(TimeoutException.class, () -> closing.get(50, TimeUnit.MILLISECONDS));
      assertThat(sessionClosed.get()).isFalse();

      releaseReadAs.countDown();
      prefetch.get(5, TimeUnit.SECONDS);
      closing.get(5, TimeUnit.SECONDS);

      assertThat(readAsSawClosedSession.get()).isFalse();
      assertThat(sessionClosed.get()).isTrue();
      assertThat(reader.isOpen()).isFalse();
    } finally {
      releaseReadAs.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  void close_whileSessionFuturePending_doesNotBlockAndClosesResolvedSession() throws Exception {
    CountDownLatch waitingOnSession = new CountDownLatch(1);
    CountDownLatch releaseSession = new CountDownLatch(1);
    AtomicBoolean releasedInTime = new AtomicBoolean();
    @SuppressWarnings("unchecked")
    ApiFuture<BlobReadSession> blockingSessionFuture = mock(ApiFuture.class);
    when(blockingSessionFuture.get(anyLong(), any()))
        .thenAnswer(
            invocation -> {
              waitingOnSession.countDown();
              releasedInTime.set(
                  Uninterruptibles.awaitUninterruptibly(releaseSession, 5, TimeUnit.SECONDS));
              return blobReadSession;
            });
    Storage pendingStorage = mock(Storage.class);
    when(pendingStorage.blobReadSession(any(BlobId.class))).thenReturn(blockingSessionFuture);
    GcsReadChannel.ItemInfoProvider itemInfoProvider = mock(GcsReadChannel.ItemInfoProvider.class);
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(60).build();
    GcsBidiReadChannel pendingReader =
        new GcsBidiReadChannel(
            pendingStorage,
            itemId,
            readOptions,
            executorServiceSupplier,
            telemetry,
            itemInfoProvider);
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<?> read = pool.submit(() -> pendingReader.read(ByteBuffer.allocate(4)));
      assertThat(waitingOnSession.await(5, TimeUnit.SECONDS)).isTrue();

      Future<?> closing =
          pool.submit(
              () -> {
                pendingReader.close();
                return null;
              });
      closing.get(5, TimeUnit.SECONDS);
      assertThat(pendingReader.isOpen()).isFalse();

      releaseSession.countDown();
      ExecutionException failure =
          assertThrows(ExecutionException.class, () -> read.get(5, TimeUnit.SECONDS));
      assertThat(releasedInTime.get()).isTrue();
      assertThat(failure).hasCauseThat().isInstanceOf(ClosedChannelException.class);
      verify(blobReadSession, times(1)).close();
      verifyNoInteractions(itemInfoProvider);
    } finally {
      releaseSession.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  void close_twoConcurrentSessionWaiters_closesResolvedSessionOnce() throws Exception {
    CountDownLatch bothWaiting = new CountDownLatch(2);
    CountDownLatch releaseSession = new CountDownLatch(1);
    @SuppressWarnings("unchecked")
    ApiFuture<BlobReadSession> blockingSessionFuture = mock(ApiFuture.class);
    when(blockingSessionFuture.get(anyLong(), any()))
        .thenAnswer(
            invocation -> {
              bothWaiting.countDown();
              boolean unused =
                  Uninterruptibles.awaitUninterruptibly(releaseSession, 5, TimeUnit.SECONDS);
              return blobReadSession;
            });
    Storage pendingStorage = mock(Storage.class);
    when(pendingStorage.blobReadSession(any(BlobId.class))).thenReturn(blockingSessionFuture);
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(60).build();
    GcsBidiReadChannel pendingReader =
        new GcsBidiReadChannel(
            pendingStorage, itemId, readOptions, executorServiceSupplier, telemetry);
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      Future<?> firstRead = pool.submit(() -> pendingReader.read(ByteBuffer.allocate(4)));
      Future<?> secondRead = pool.submit(() -> pendingReader.read(ByteBuffer.allocate(4)));
      assertThat(bothWaiting.await(5, TimeUnit.SECONDS)).isTrue();

      pendingReader.close();
      releaseSession.countDown();

      ExecutionException firstFailure =
          assertThrows(ExecutionException.class, () -> firstRead.get(5, TimeUnit.SECONDS));
      ExecutionException secondFailure =
          assertThrows(ExecutionException.class, () -> secondRead.get(5, TimeUnit.SECONDS));
      assertThat(firstFailure).hasCauseThat().isInstanceOf(ClosedChannelException.class);
      assertThat(secondFailure).hasCauseThat().isInstanceOf(ClosedChannelException.class);
      verify(blobReadSession, times(1)).close();
    } finally {
      releaseSession.countDown();
      pool.shutdownNow();
    }
  }

  @Test
  void prefetchVectored_closedAfterSessionLookup_throwsClosedWithoutCallingReadAs()
      throws Exception {
    GcsObjectRange range = newRange(/* offset= */ 0, /* length= */ 10);
    reset(sessionFuture);
    when(sessionFuture.isDone()).thenReturn(true);
    when(sessionFuture.get(anyLong(), any()))
        .thenAnswer(
            invocation -> {
              reader.close();
              return blobReadSession;
            });

    assertThrows(
        ClosedChannelException.class,
        () -> reader.prefetchVectored(Arrays.asList(range), ByteBuffer::allocate));

    ExecutionException failure =
        assertThrows(ExecutionException.class, () -> range.getByteBufferFuture().get());
    assertThat(failure).hasCauseThat().isInstanceOf(ClosedChannelException.class);
    verify(blobReadSession, never()).readAs(any());
    verify(blobReadSession, times(1)).close();
  }

  @Test
  void prefetchVectored_closedMidLoop_failsRemainingRangesWithClosedChannelException()
      throws Exception {
    GcsObjectRange first = newRange(/* offset= */ 0, /* length= */ 4);
    GcsObjectRange second = newRange(/* offset= */ 8, /* length= */ 4);
    when(disposableByteString.byteString()).thenReturn(sequentialBytes(0, 4));
    when(blobReadSession.readAs(any()))
        .thenAnswer(
            invocation -> {
              reader.close();
              return ApiFutures.immediateFuture(disposableByteString);
            });

    assertThrows(
        ClosedChannelException.class,
        () -> reader.prefetchVectored(Arrays.asList(first, second), ByteBuffer::allocate));

    ExecutionException failure =
        assertThrows(ExecutionException.class, () -> second.getByteBufferFuture().get());
    assertThat(failure).hasCauseThat().isInstanceOf(ClosedChannelException.class);
    verify(blobReadSession, times(1)).readAs(any());
  }

  @Test
  void promotePrefetch_validRange_isNoOpWithoutAccessingExecutor() throws Exception {
    @SuppressWarnings("unchecked")
    Supplier<ExecutorService> unusedExecutorSupplier = mock(Supplier.class);
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsObjectRange range = newRange(/* offset= */ 0, /* length= */ 10);

    try (GcsBidiReadChannel bidiChannel =
        new GcsBidiReadChannel(storage, itemId, readOptions, unusedExecutorSupplier, telemetry)) {
      bidiChannel.promotePrefetch(range);
    }

    verifyNoInteractions(unusedExecutorSupplier);
    assertThat(range.getByteBufferFuture().isDone()).isFalse();
  }

  @Test
  void promotePrefetch_nullRange_throwsNullPointerException() {
    assertThrows(NullPointerException.class, () -> reader.promotePrefetch(null));
  }

  @Test
  void readVectored_failure_completesExceptionally() throws Exception {
    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();

    Exception exception = new RuntimeException("Read failed");
    when(blobReadSession.readAs(any())).thenReturn(ApiFutures.immediateFailedFuture(exception));

    IntFunction<ByteBuffer> allocate = ByteBuffer::allocate;

    reader.readVectored(Arrays.asList(range), allocate);

    CompletableFuture<ByteBuffer> future = range.getByteBufferFuture();
    assertThat(future.isCompletedExceptionally()).isTrue();
  }

  @Test
  void readVectored_rangesWithinMergeGap_issuesSingleCombinedReadAndSplitsBuffers()
      throws Exception {
    GcsBidiReadChannel mergingReader = newReaderWithMergeOptions(/* maxMergeGap= */ 100);
    GcsObjectRange first = newRange(/* offset= */ 10, /* length= */ 4);
    GcsObjectRange second = newRange(/* offset= */ 16, /* length= */ 4);
    // Combined range is [10, 20): bytes are filled with their absolute offset.
    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString));
    when(disposableByteString.byteString()).thenReturn(sequentialBytes(10, 10));

    // Out-of-order input must still be merged and routed to the right child.
    mergingReader.readVectored(Arrays.asList(second, first), ByteBuffer::allocate);

    verify(blobReadSession, times(1))
        .readAs(ReadProjectionConfigs.asFutureByteString().withRangeSpec(RangeSpec.of(10, 10)));
    assertThat(toByteArray(first.getByteBufferFuture().get()))
        .isEqualTo(new byte[] {10, 11, 12, 13});
    assertThat(toByteArray(second.getByteBufferFuture().get()))
        .isEqualTo(new byte[] {16, 17, 18, 19});
  }

  @Test
  void readVectored_rangesBeyondMergeGap_issuesSeparateReads() throws Exception {
    GcsBidiReadChannel mergingReader = newReaderWithMergeOptions(/* maxMergeGap= */ 2);
    GcsObjectRange first = newRange(/* offset= */ 0, /* length= */ 4);
    GcsObjectRange second = newRange(/* offset= */ 6, /* length= */ 4);
    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString));
    when(disposableByteString.byteString()).thenReturn(sequentialBytes(0, 4));

    mergingReader.readVectored(Arrays.asList(first, second), ByteBuffer::allocate);

    verify(blobReadSession, times(1))
        .readAs(ReadProjectionConfigs.asFutureByteString().withRangeSpec(RangeSpec.of(0, 4)));
    verify(blobReadSession, times(1))
        .readAs(ReadProjectionConfigs.asFutureByteString().withRangeSpec(RangeSpec.of(6, 4)));
    assertThat(first.getByteBufferFuture().get().remaining()).isEqualTo(4);
    assertThat(second.getByteBufferFuture().get().remaining()).isEqualTo(4);
  }

  @Test
  void readVectored_combinedReadFails_completesAllChildrenExceptionally() throws Exception {
    GcsBidiReadChannel mergingReader = newReaderWithMergeOptions(/* maxMergeGap= */ 100);
    GcsObjectRange first = newRange(/* offset= */ 0, /* length= */ 4);
    GcsObjectRange second = newRange(/* offset= */ 6, /* length= */ 4);
    RuntimeException failure = new RuntimeException("Read failed");
    when(blobReadSession.readAs(any())).thenReturn(ApiFutures.immediateFailedFuture(failure));

    mergingReader.readVectored(Arrays.asList(first, second), ByteBuffer::allocate);

    verify(blobReadSession, times(1)).readAs(any());
    ExecutionException firstFailure =
        assertThrows(ExecutionException.class, () -> first.getByteBufferFuture().get());
    ExecutionException secondFailure =
        assertThrows(ExecutionException.class, () -> second.getByteBufferFuture().get());
    assertThat(firstFailure).hasCauseThat().isSameInstanceAs(failure);
    assertThat(secondFailure).hasCauseThat().isSameInstanceAs(failure);
  }

  @Test
  void readVectored_shortCombinedRead_completesCoveredChildAndFailsRestWithEof() throws Exception {
    GcsBidiReadChannel mergingReader = newReaderWithMergeOptions(/* maxMergeGap= */ 100);
    GcsObjectRange first = newRange(/* offset= */ 0, /* length= */ 5);
    GcsObjectRange second = newRange(/* offset= */ 15, /* length= */ 5);
    // Combined range is [0, 20) but only 10 bytes come back.
    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString));
    when(disposableByteString.byteString()).thenReturn(sequentialBytes(0, 10));

    mergingReader.readVectored(Arrays.asList(first, second), ByteBuffer::allocate);

    assertThat(toByteArray(first.getByteBufferFuture().get()))
        .isEqualTo(new byte[] {0, 1, 2, 3, 4});
    ExecutionException secondFailure =
        assertThrows(ExecutionException.class, () -> second.getByteBufferFuture().get());
    assertThat(secondFailure).hasCauseThat().isInstanceOf(EOFException.class);
  }

  @Test
  void readVectored_shortSingleRangeRead_failsWithEofInsteadOfTruncatedBuffer() throws Exception {
    GcsObjectRange range = newRange(/* offset= */ 0, /* length= */ 10);
    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString));
    when(disposableByteString.byteString()).thenReturn(sequentialBytes(0, 6));

    reader.readVectored(Arrays.asList(range), ByteBuffer::allocate);

    ExecutionException failure =
        assertThrows(ExecutionException.class, () -> range.getByteBufferFuture().get());
    assertThat(failure).hasCauseThat().isInstanceOf(EOFException.class);
  }

  @Test
  void constructor_nullItemId_throwsNullPointerException() {
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();

    Executable action =
        () ->
            new GcsBidiReadChannel(
                storage, (GcsItemId) null, readOptions, executorServiceSupplier, telemetry);

    assertThrows(NullPointerException.class, action);
  }

  @Test
  void close_validSession_closesBlobReadSession() throws Exception {
    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();

    byte[] data = new byte[10];
    ByteString byteString = ByteString.copyFrom(data);

    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString));
    when(disposableByteString.byteString()).thenReturn(byteString);

    IntFunction<ByteBuffer> allocate = ByteBuffer::allocate;
    reader.readVectored(Arrays.asList(range), allocate);

    reader.close();

    verify(blobReadSession, times(1)).close();
  }

  @Test
  void readVectored_interruptedGettingSession_throwsIOExceptionAndSetsInterrupted()
      throws Exception {
    reset(sessionFuture);
    when(sessionFuture.get(anyLong(), any())).thenThrow(new InterruptedException("Interrupted"));

    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();

    IntFunction<ByteBuffer> allocate = ByteBuffer::allocate;
    Thread.interrupted();

    Executable action = () -> reader.readVectored(Arrays.asList(range), allocate);

    IOException exception = assertThrows(IOException.class, action);
    assertThat(exception.getMessage())
        .contains("Failed to get BlobReadSession due to thread interruption");
    assertThat(Thread.currentThread().isInterrupted()).isTrue();
    Thread.interrupted();
  }

  @Test
  void readVectored_sessionFileNotFound_throwsFileNotFoundException() throws Exception {
    reset(sessionFuture);
    when(sessionFuture.get(anyLong(), any()))
        .thenThrow(new ExecutionException(new StorageException(404, "Not found")));

    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();

    IntFunction<ByteBuffer> allocate = ByteBuffer::allocate;

    Executable action = () -> reader.readVectored(Arrays.asList(range), allocate);

    FileNotFoundException exception = assertThrows(FileNotFoundException.class, action);
    assertThat(exception.getMessage()).contains("Object not found: ");
    assertThat(exception.getMessage()).contains("test-bucket");
    assertThat(exception.getMessage()).contains("test-object");
  }

  @Test
  void readVectored_sessionStorageExceptionOther_throwsIOException() throws Exception {
    reset(sessionFuture);
    when(sessionFuture.get(anyLong(), any()))
        .thenThrow(new ExecutionException(new StorageException(500, "Internal Server Error")));

    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();

    IntFunction<ByteBuffer> allocate = ByteBuffer::allocate;

    Executable action = () -> reader.readVectored(Arrays.asList(range), allocate);

    IOException exception = assertThrows(IOException.class, action);
    assertThat(exception).isNotInstanceOf(FileNotFoundException.class);
    assertThat(exception.getMessage()).contains("Failed to get BlobReadSession");
  }

  @Test
  void readVectored_sessionTimeoutException_throwsIOException() throws Exception {
    reset(sessionFuture);
    when(sessionFuture.get(anyLong(), any())).thenThrow(new TimeoutException("Timeout occurred"));

    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();

    IntFunction<ByteBuffer> allocate = ByteBuffer::allocate;

    Executable action = () -> reader.readVectored(Arrays.asList(range), allocate);

    IOException exception = assertThrows(IOException.class, action);
    assertThat(exception.getMessage())
        .contains("Failed to get BlobReadSession due to client timeout limit");
  }

  @Test
  void readVectored_afterClose_throwsIOExceptionAndCompletesExceptionally() throws Exception {
    reader.close();

    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();

    IntFunction<ByteBuffer> allocate = ByteBuffer::allocate;

    Executable action = () -> reader.readVectored(Arrays.asList(range), allocate);

    IOException exception = assertThrows(IOException.class, action);
    assertThat(exception.getMessage()).contains("Reader is closed.");
    assertThat(range.getByteBufferFuture().isCompletedExceptionally()).isTrue();

    ExecutionException executionException =
        assertThrows(ExecutionException.class, () -> range.getByteBufferFuture().get());
    assertThat(executionException.getCause()).isInstanceOf(IOException.class);
    assertThat(executionException.getCause().getMessage()).contains("Reader is closed.");
  }

  @Test
  void readVectored_nullAllocator_completesExceptionallyWithNullPointerException()
      throws Exception {
    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();

    byte[] data = new byte[10];
    Arrays.fill(data, (byte) 1);
    ByteString byteString = ByteString.copyFrom(data);

    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString));
    when(disposableByteString.byteString()).thenReturn(byteString);

    IntFunction<ByteBuffer> allocate = size -> null;

    reader.readVectored(Arrays.asList(range), allocate);

    CompletableFuture<ByteBuffer> future = range.getByteBufferFuture();
    assertThat(future.isCompletedExceptionally()).isTrue();

    ExecutionException executionException =
        assertThrows(ExecutionException.class, () -> future.get());
    assertThat(executionException.getCause()).isInstanceOf(NullPointerException.class);
    assertThat(executionException.getCause().getMessage())
        .contains("Allocator returned a null ByteBuffer!");
  }

  @Test
  void readVectored_zeroLengthRangeAtTail_completesEmptyWithoutIssuingRead() throws Exception {
    GcsObjectRange tailRange = createRange(/* offset= */ 1024, /* length= */ 0);

    reader.readVectored(Arrays.asList(tailRange), ByteBuffer::allocate);

    ByteBuffer result = tailRange.getByteBufferFuture().get();
    assertThat(result.remaining()).isEqualTo(0);
    verify(blobReadSession, never()).readAs(any());
  }

  @Test
  void readVectored_zeroLengthRangeInsideObject_completesEmptyWithoutIssuingRead()
      throws Exception {
    GcsObjectRange emptyRange = createRange(/* offset= */ 5, /* length= */ 0);

    reader.readVectored(Arrays.asList(emptyRange), ByteBuffer::allocate);

    ByteBuffer result = emptyRange.getByteBufferFuture().get();
    assertThat(result.remaining()).isEqualTo(0);
    verify(blobReadSession, never()).readAs(any());
  }

  @Test
  void readVectored_negativeOffsetRange_failsOnlyThatRangeWithEofException() throws Exception {
    GcsObjectRange first = createRange(/* offset= */ 0, /* length= */ 10);
    GcsObjectRange negative = createRange(/* offset= */ -1, /* length= */ 10);
    GcsObjectRange last = createRange(/* offset= */ 20, /* length= */ 10);
    byte[] data = new byte[10];
    Arrays.fill(data, (byte) 7);
    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString));
    when(disposableByteString.byteString()).thenReturn(ByteString.copyFrom(data));

    GcsBidiReadChannel nonMergingReader = newReaderWithMergeOptions(/* maxMergeGap= */ 0);
    nonMergingReader.readVectored(Arrays.asList(first, negative, last), ByteBuffer::allocate);

    ExecutionException e =
        assertThrows(ExecutionException.class, () -> negative.getByteBufferFuture().get());
    assertThat(e).hasCauseThat().isInstanceOf(EOFException.class);
    assertThat(e)
        .hasCauseThat()
        .hasMessageThat()
        .contains("Invalid seek offset: position value (-1) must be >= 0");
    assertThat(first.getByteBufferFuture().get().remaining()).isEqualTo(10);
    assertThat(last.getByteBufferFuture().get().remaining()).isEqualTo(10);
    verify(blobReadSession, times(2)).readAs(any());
  }

  @Test
  void readVectored_negativeLengthRange_failsWithIllegalArgumentException() throws Exception {
    GcsObjectRange negativeLength = createRange(/* offset= */ 0, /* length= */ -1);

    reader.readVectored(Arrays.asList(negativeLength), ByteBuffer::allocate);

    ExecutionException e =
        assertThrows(ExecutionException.class, () -> negativeLength.getByteBufferFuture().get());
    assertThat(e).hasCauseThat().isInstanceOf(IllegalArgumentException.class);
    verify(blobReadSession, never()).readAs(any());
  }

  private static GcsObjectRange createRange(long offset, int length) {
    return GcsObjectRange.builder()
        .setOffset(offset)
        .setLength(length)
        .setByteBufferFuture(new CompletableFuture<>())
        .build();
  }

  @Test
  void close_calledMultipleTimes_isIdempotent() throws Exception {
    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();

    byte[] data = new byte[10];
    ByteString byteString = ByteString.copyFrom(data);

    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString));
    when(disposableByteString.byteString()).thenReturn(byteString);

    IntFunction<ByteBuffer> allocate = ByteBuffer::allocate;
    reader.readVectored(Arrays.asList(range), allocate);

    // Call close() the first time
    reader.close();
    verify(blobReadSession, times(1)).close();

    // Call close() the second time
    reader.close();
    // Verify that blobReadSession.close() was still called only once
    verify(blobReadSession, times(1)).close();
  }

  @Test
  void testDummyReadStrategy_getSdkReadChannel_returnsNull() {
    ReadStrategy strategy =
        reader.createReadStrategy(storage, itemId, GcsReadOptions.builder().build(), null);

    assertThat(strategy.getSdkReadChannel()).isNull();
  }

  @Test
  void read_success_returnsBytesReadAndUpdatesPosition() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(20L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    byte[] data = new byte[10];
    Arrays.fill(data, (byte) 7);
    ByteString byteString = ByteString.copyFrom(data);

    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString));
    when(disposableByteString.byteString()).thenReturn(byteString);

    ByteBuffer dst = ByteBuffer.allocate(10);

    int bytesRead = seekableReader.read(dst);

    assertThat(bytesRead).isEqualTo(10);
    assertThat(seekableReader.position()).isEqualTo(10L);
    dst.flip();
    assertThat(dst.get(0)).isEqualTo((byte) 7);
  }

  @Test
  void read_atEndOfFile_returnsMinusOne() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(10L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    seekableReader.position(10L);
    ByteBuffer dst = ByteBuffer.allocate(5);

    int bytesRead = seekableReader.read(dst);

    assertThat(bytesRead).isEqualTo(-1);
  }

  @Test
  void read_noRemainingSpaceInBuffer_returnsZero() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(20L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    ByteBuffer dst = ByteBuffer.allocate(0);

    int bytesRead = seekableReader.read(dst);

    assertThat(bytesRead).isEqualTo(0);
  }

  @Test
  void position_validSeekAndRead_returnsBytesReadAndUpdatesPosition() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(20L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    byte[] data = new byte[5];
    Arrays.fill(data, (byte) 3);
    ByteString byteString = ByteString.copyFrom(data);

    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString));
    when(disposableByteString.byteString()).thenReturn(byteString);

    ByteBuffer dst = ByteBuffer.allocate(5);

    long initialPosition = seekableReader.position();
    seekableReader.position(5L);
    long setPosition = seekableReader.position();
    int bytesRead = seekableReader.read(dst);
    long finalPosition = seekableReader.position();

    assertThat(initialPosition).isEqualTo(0L);
    assertThat(setPosition).isEqualTo(5L);
    assertThat(bytesRead).isEqualTo(5);
    assertThat(finalPosition).isEqualTo(10L);
  }

  @Test
  void position_negativeSeek_throwsEOFException() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(20L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    Executable action = () -> seekableReader.position(-1L);

    assertThrows(EOFException.class, action);
  }

  @Test
  void readAndPositionAndSize_closedChannel_throwsClosedChannelException() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(20L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);
    seekableReader.close();
    ByteBuffer dst = ByteBuffer.allocate(10);

    Executable readAction = () -> seekableReader.read(dst);
    Executable positionGetAction = () -> seekableReader.position();
    Executable positionSetAction = () -> seekableReader.position(5L);
    Executable sizeAction = () -> seekableReader.size();

    assertThrows(ClosedChannelException.class, readAction);
    assertThrows(ClosedChannelException.class, positionGetAction);
    assertThrows(ClosedChannelException.class, positionSetAction);
    assertThrows(ClosedChannelException.class, sizeAction);
  }

  @Test
  void read_interruptedDuringStreamRead_throwsIOExceptionAndSetsInterrupted() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(20L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    ApiFuture<DisposableByteString> interruptedFuture = mock(ApiFuture.class);
    when(interruptedFuture.get(anyLong(), any()))
        .thenThrow(new InterruptedException("Interrupted"));
    when(blobReadSession.readAs(any())).thenReturn(interruptedFuture);

    ByteBuffer dst = ByteBuffer.allocate(10);

    Executable action = () -> seekableReader.read(dst);

    IOException exception = assertThrows(IOException.class, action);
    assertThat(exception.getMessage()).contains("Thread interrupted while reading from stream");
    assertThat(Thread.currentThread().isInterrupted()).isTrue();
    Thread.interrupted(); // clear status
  }

  @Test
  void read_executionExceptionDuringStreamRead_throwsIOException() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(20L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    ApiFuture<DisposableByteString> failedFuture = mock(ApiFuture.class);
    when(failedFuture.get(anyLong(), any()))
        .thenThrow(new ExecutionException(new Exception("Generic Error")));
    when(blobReadSession.readAs(any())).thenReturn(failedFuture);

    ByteBuffer dst = ByteBuffer.allocate(10);

    Executable action = () -> seekableReader.read(dst);

    IOException exception = assertThrows(IOException.class, action);
    assertThat(exception.getMessage()).contains("Failed to read bytes from bidirectional session");
  }

  @Test
  void read_runtimeExceptionDuringStreamRead_propagatesException() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(20L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    ApiFuture<DisposableByteString> failedFuture = mock(ApiFuture.class);
    when(failedFuture.get(anyLong(), any()))
        .thenThrow(new ExecutionException(new RuntimeException("gRPC Error")));
    when(blobReadSession.readAs(any())).thenReturn(failedFuture);

    ByteBuffer dst = ByteBuffer.allocate(10);

    Executable action = () -> seekableReader.read(dst);

    RuntimeException exception = assertThrows(RuntimeException.class, action);
    assertThat(exception.getMessage()).contains("gRPC Error");
  }

  @Test
  void read_fileNotFoundDuringStreamRead_throwsFileNotFoundException() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(20L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    ApiFuture<DisposableByteString> failedFuture = mock(ApiFuture.class);
    when(failedFuture.get(anyLong(), any()))
        .thenThrow(new ExecutionException(new StorageException(404, "Not found")));
    when(blobReadSession.readAs(any())).thenReturn(failedFuture);

    ByteBuffer dst = ByteBuffer.allocate(10);

    Executable action = () -> seekableReader.read(dst);

    FileNotFoundException exception = assertThrows(FileNotFoundException.class, action);
    assertThat(exception.getMessage()).contains("Object not found during read:");
  }

  @Test
  void read_timeoutDuringStreamRead_throwsIOException() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(20L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    ApiFuture<DisposableByteString> timeoutFuture = mock(ApiFuture.class);
    when(timeoutFuture.get(anyLong(), any())).thenThrow(new TimeoutException("Timeout"));
    when(blobReadSession.readAs(any())).thenReturn(timeoutFuture);

    ByteBuffer dst = ByteBuffer.allocate(10);

    Executable action = () -> seekableReader.read(dst);

    IOException exception = assertThrows(IOException.class, action);
    assertThat(exception.getMessage())
        .contains("Timed out waiting for bytes from bidirectional stream");
  }

  @Test
  void read_bufferLargerThanRemainingBytes_readsOnlyRemainingBytes() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(15L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    seekableReader.position(10L);

    byte[] data = new byte[5];
    Arrays.fill(data, (byte) 3);
    ByteString byteString = ByteString.copyFrom(data);

    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString));
    when(disposableByteString.byteString()).thenReturn(byteString);

    ByteBuffer dst = ByteBuffer.allocate(10);

    int bytesRead = seekableReader.read(dst);

    assertThat(bytesRead).isEqualTo(5);
    assertThat(seekableReader.position()).isEqualTo(15L);
    assertThat(dst.position()).isEqualTo(5);
    assertThat(dst.limit()).isEqualTo(10);
  }

  @Test
  void size_whenOpen_returnsCorrectSize() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(42L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    assertThat(seekableReader.size()).isEqualTo(42L);
  }

  @Test
  void size_lazilyFetchedFromSession_returnsCorrectSize() throws Exception {
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(-1L).build(); // Simulate uninitialized size
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    BlobInfo mockBlobInfo = mock(BlobInfo.class);
    when(mockBlobInfo.getSize()).thenReturn(150L);
    when(blobReadSession.getBlobInfo()).thenReturn(mockBlobInfo);

    // Execute
    long retrievedSize = seekableReader.size();

    // Assert
    assertThat(retrievedSize).isEqualTo(150L);
    verify(blobReadSession, times(1)).getBlobInfo();
  }

  @Test
  void size_calledMultipleTimes_cachesMetadata() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(-1L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    BlobInfo mockBlobInfo = mock(BlobInfo.class);
    when(mockBlobInfo.getSize()).thenReturn(150L);
    when(blobReadSession.getBlobInfo()).thenReturn(mockBlobInfo);

    // Call size multiple times
    long firstCall = seekableReader.size();
    long secondCall = seekableReader.size();

    // Assert size matches and is cached (only 1 invocation to getBlobInfo)
    assertThat(firstCall).isEqualTo(150L);
    assertThat(secondCall).isEqualTo(150L);
    verify(blobReadSession, times(1)).getBlobInfo();
  }

  @Test
  void size_sessionBlobInfoWithoutGeneration_keepsPinnedGeneration() throws Exception {
    GcsItemId pinnedItemId =
        GcsItemId.builder()
            .setBucketName(itemId.getBucketName())
            .setObjectName(itemId.getObjectName().get())
            .setContentGeneration(123L)
            .build();
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(pinnedItemId).setSize(-1L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);
    BlobInfo mockBlobInfo = mock(BlobInfo.class);
    when(mockBlobInfo.getSize()).thenReturn(150L);
    when(mockBlobInfo.getGeneration()).thenReturn(null);
    when(blobReadSession.getBlobInfo()).thenReturn(mockBlobInfo);

    long unused = seekableReader.size();

    assertThat(seekableReader.getItemInfo().getItemId().getContentGeneration()).hasValue(123L);
  }

  @Test
  void size_sessionBlobInfoWithoutSize_fallsBackToSuperSize() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(100L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);
    BlobInfo mockBlobInfo = mock(BlobInfo.class);
    when(mockBlobInfo.getSize()).thenReturn(null);
    when(blobReadSession.getBlobInfo()).thenReturn(mockBlobInfo);

    long resultSize = seekableReader.size();

    assertThat(resultSize).isEqualTo(100L);
  }

  @Test
  void size_blobInfoReturnsNull_fallsBackToSuperSize() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(100L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    when(blobReadSession.getBlobInfo()).thenReturn(null);

    long resultSize = seekableReader.size();

    assertThat(resultSize).isEqualTo(100L);
  }

  @Test
  void size_getBlobReadSessionThrows_fallsBackToSuperSize() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(100L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();

    Storage mockStorage = mock(Storage.class);
    when(mockStorage.blobReadSession(any(BlobId.class)))
        .thenReturn(ApiFutures.immediateFailedFuture(new IOException("Failed to get session")));

    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(
            mockStorage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    long resultSize = seekableReader.size();

    assertThat(resultSize).isEqualTo(100L);
  }

  @Test
  void read_seekBeyondSize_returnsMinusOne() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(10L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    seekableReader.position(15L);
    ByteBuffer dst = ByteBuffer.allocate(5);

    int bytesRead = seekableReader.read(dst);

    assertThat(bytesRead).isEqualTo(-1);
  }

  @Test
  void size_sessionNotFound_throwsFileNotFoundException() throws Exception {
    reset(sessionFuture);
    when(sessionFuture.get(anyLong(), any()))
        .thenThrow(new ExecutionException(new StorageException(404, "Not found")));

    assertThrows(FileNotFoundException.class, () -> reader.size());
  }

  @Test
  void size_sessionFailsAndNoItemInfoSource_throwsIOExceptionWithSuppressedSessionFailure()
      throws Exception {
    reset(sessionFuture);
    when(sessionFuture.get(anyLong(), any()))
        .thenThrow(new ExecutionException(new StorageException(500, "Internal Server Error")));

    IOException e = assertThrows(IOException.class, () -> reader.size());

    assertThat(e).hasMessageThat().contains("ItemInfo is not initialized");
    assertThat(e.getSuppressed()).hasLength(1);
    assertThat(e.getSuppressed()[0]).hasMessageThat().contains("Failed to get BlobReadSession");
  }

  @Test
  void read_unresolvedItemInfoAndSessionFails_throwsIOExceptionInsteadOfEof() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(-1L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.blobReadSession(any(BlobId.class)))
        .thenReturn(ApiFutures.immediateFailedFuture(new IOException("Failed to get session")));
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(
            mockStorage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    IOException e =
        assertThrows(IOException.class, () -> seekableReader.read(ByteBuffer.allocate(10)));

    assertThat(e).hasMessageThat().contains("ItemInfo is not initialized");
    assertThat(e.getSuppressed()[0]).hasMessageThat().contains("Failed to get BlobReadSession");
  }

  @Test
  void size_sessionBlobInfoWithNegativeSize_fallsBackToSuperSize() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(100L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);
    BlobInfo mockBlobInfo = mock(BlobInfo.class);
    when(mockBlobInfo.getSize()).thenReturn(-1L);
    when(blobReadSession.getBlobInfo()).thenReturn(mockBlobInfo);

    long resultSize = seekableReader.size();

    assertThat(resultSize).isEqualTo(100L);
  }

  @Test
  void size_sessionBlobInfoWithoutSizeAndItemInfoLookupFails_looksUpItemInfoOnlyOnce()
      throws Exception {
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    AtomicInteger itemInfoLookups = new AtomicInteger();
    GcsReadChannel.ItemInfoProvider failingProvider =
        id -> {
          itemInfoLookups.incrementAndGet();
          throw new IOException("metadata lookup failed");
        };
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(
            storage, itemId, readOptions, executorServiceSupplier, telemetry, failingProvider);
    BlobInfo mockBlobInfo = mock(BlobInfo.class);
    when(mockBlobInfo.getSize()).thenReturn(null);
    when(blobReadSession.getBlobInfo()).thenReturn(mockBlobInfo);

    IOException e = assertThrows(IOException.class, seekableReader::size);

    assertThat(e).hasMessageThat().contains("metadata lookup failed");
    assertThat(e.getSuppressed()).isEmpty();
    assertThat(itemInfoLookups.get()).isEqualTo(1);
  }

  @Test
  void size_itemInfoAlreadyResolved_doesNotReplaceItemInfoWithSessionMetadata() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(100L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);
    BlobInfo mockBlobInfo = mock(BlobInfo.class);
    when(mockBlobInfo.getSize()).thenReturn(100L);
    when(mockBlobInfo.getGeneration()).thenReturn(123L);
    when(blobReadSession.getBlobInfo()).thenReturn(mockBlobInfo);

    long unused = seekableReader.size();

    assertThat(seekableReader.getItemInfo()).isSameInstanceAs(itemInfo);
  }

  @Test
  void createReadStrategy_getReadChannel_throwsUnsupportedOperation() {
    ReadStrategy strategy =
        reader.createReadStrategy(storage, itemId, GcsReadOptions.builder().build(), null);

    UnsupportedOperationException e =
        assertThrows(UnsupportedOperationException.class, () -> strategy.getReadChannel(0L, 10));

    assertThat(e).hasMessageThat().contains("Standard read is not supported on Bidi channel yet.");
  }

  @Test
  void createReadStrategy_positionAndGetLimit_areNoOps() {
    ReadStrategy strategy =
        reader.createReadStrategy(storage, itemId, GcsReadOptions.builder().build(), null);

    strategy.position(10L);

    assertThat(strategy.getLimit()).isEqualTo(0L);
  }

  @Test
  void createReadStrategy_isEof_returnsTrue() {
    ReadStrategy strategy =
        reader.createReadStrategy(storage, itemId, GcsReadOptions.builder().build(), null);

    assertThat(strategy.isEof(0L)).isTrue();
  }

  @Test
  void read_emptyByteStringFromSession_returnsZeroWithoutAdvancingPosition() throws Exception {
    // TODO: Documents current behavior pending a fix in GcsBidiReadChannel.readBytesFromSession.
    // Returning 0 on an in-bounds blocking read into a non-empty buffer violates the
    // ReadableByteChannel contract and spins callers like SmallObjectOptimizer and
    // GcsFooterOptimizer; update this test once empty responses return -1 or throw.
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(KB).build();
    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString));
    when(disposableByteString.byteString()).thenReturn(ByteString.EMPTY);

    try (GcsBidiReadChannel seekableReader = createChannelWithItemInfo(itemInfo)) {
      seekableReader.position(5L);
      ByteBuffer dst = ByteBuffer.allocate(10);

      int bytesRead = seekableReader.read(dst);

      assertThat(bytesRead).isEqualTo(0);
      assertThat(seekableReader.position()).isEqualTo(5L);
      assertThat(dst.position()).isEqualTo(0);
    }
  }

  @Test
  void read_nonNotFoundStorageExceptionDuringRead_rethrowsStorageException() throws Exception {
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(KB).build();
    ApiFuture<DisposableByteString> failedFuture =
        ApiFutures.immediateFailedFuture(new StorageException(500, "Internal Server Error"));
    when(blobReadSession.readAs(any())).thenReturn(failedFuture);

    try (GcsBidiReadChannel seekableReader = createChannelWithItemInfo(itemInfo)) {
      ByteBuffer dst = ByteBuffer.allocate(10);

      StorageException e = assertThrows(StorageException.class, () -> seekableReader.read(dst));

      assertThat(e.getCode()).isEqualTo(500);
    }
  }

  @Test
  void readVectored_readAsThrowsRuntimeException_completesExceptionally() throws Exception {
    GcsObjectRange range = newRange(0, 10);
    when(blobReadSession.readAs(any())).thenThrow(new IllegalStateException("Session closed"));

    reader.readVectored(Arrays.asList(range), ByteBuffer::allocate);

    ExecutionException e =
        assertThrows(ExecutionException.class, () -> range.getByteBufferFuture().get());
    assertThat(e).hasCauseThat().isInstanceOf(IllegalStateException.class);
  }

  @Test
  void readVectored_oversizedPayload_completesExceptionallyAndClosesDbs() throws Exception {
    GcsObjectRange range = newRange(0, 10);
    when(blobReadSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFuture(disposableByteString));
    when(disposableByteString.byteString()).thenReturn(sequentialBytes(0, 15));

    reader.readVectored(Arrays.asList(range), ByteBuffer::allocate);

    ExecutionException e =
        assertThrows(ExecutionException.class, () -> range.getByteBufferFuture().get());
    assertThat(e).hasCauseThat().isInstanceOf(IOException.class);
    assertThat(e)
        .hasCauseThat()
        .hasMessageThat()
        .contains("Received more bytes (15) than requested (10)");
    verify(disposableByteString).close();
  }

  @Test
  void readVectored_nullDisposableByteString_completesExceptionally() throws Exception {
    GcsObjectRange range = newRange(0, 10);
    when(blobReadSession.readAs(any())).thenReturn(ApiFutures.immediateFuture(null));

    reader.readVectored(Arrays.asList(range), ByteBuffer::allocate);

    ExecutionException e =
        assertThrows(ExecutionException.class, () -> range.getByteBufferFuture().get());
    assertThat(e).hasCauseThat().isInstanceOf(NullPointerException.class);
  }

  @Test
  void size_nullBlobReadSession_fallsBackToItemInfoProvider() throws Exception {
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(KB).build();
    GcsReadChannel.ItemInfoProvider itemInfoProvider = id -> itemInfo;
    when(sessionFuture.get(anyLong(), any())).thenReturn(null);

    try (GcsBidiReadChannel seekableReader =
        new GcsBidiReadChannel(
            storage, itemId, readOptions, executorServiceSupplier, telemetry, itemInfoProvider)) {
      assertThat(seekableReader.size()).isEqualTo(KB);
    }
  }

  @Test
  void constructor_zeroContentGeneration_opensUnversionedBlobReadSession() throws Exception {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.blobReadSession(any(BlobId.class))).thenReturn(sessionFuture);
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsItemId zeroGenItemId =
        GcsItemId.builder()
            .setBucketName("test-bucket")
            .setObjectName("test-object")
            .setContentGeneration(0L)
            .build();

    try (GcsBidiReadChannel zeroGenReader =
        new GcsBidiReadChannel(
            mockStorage, zeroGenItemId, readOptions, executorServiceSupplier, telemetry)) {
      assertThat(zeroGenReader.isOpen()).isTrue();
    }

    verify(mockStorage).blobReadSession(BlobId.of("test-bucket", "test-object"));
    verify(mockStorage, never()).blobReadSession(BlobId.of("test-bucket", "test-object", 0L));
  }

  @Test
  void constructor_negativeContentGeneration_throwsIllegalArgumentExceptionWithoutOpeningSession() {
    Storage mockStorage = mock(Storage.class);
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsItemId negativeGenItemId =
        GcsItemId.builder()
            .setBucketName("test-bucket")
            .setObjectName("test-object")
            .setContentGeneration(-1L)
            .build();
    GcsItemInfo negativeGenItemInfo =
        GcsItemInfo.builder().setItemId(negativeGenItemId).setSize(KB).build();

    IllegalArgumentException itemIdException =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new GcsBidiReadChannel(
                    mockStorage,
                    negativeGenItemId,
                    readOptions,
                    executorServiceSupplier,
                    telemetry));
    IllegalArgumentException itemInfoException =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new GcsBidiReadChannel(
                    mockStorage,
                    negativeGenItemInfo,
                    readOptions,
                    executorServiceSupplier,
                    telemetry));

    assertThat(itemIdException).hasMessageThat().contains("contentGeneration");
    assertThat(itemInfoException).hasMessageThat().contains("contentGeneration");
    verify(mockStorage, never()).blobReadSession(any(BlobId.class));
  }

  @Test
  void close_withPendingSessionFutureAndNoReaderWaiter_closesSessionWhenResolved()
      throws Exception {
    SettableApiFuture<BlobReadSession> pendingSession = SettableApiFuture.create();
    Storage pendingStorage = mock(Storage.class);
    when(pendingStorage.blobReadSession(any(BlobId.class))).thenReturn(pendingSession);
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel pendingReader =
        new GcsBidiReadChannel(
            pendingStorage, itemId, readOptions, executorServiceSupplier, telemetry);

    pendingReader.close();
    verify(blobReadSession, never()).close();

    pendingSession.set(blobReadSession);
    verify(blobReadSession, times(1)).close();
  }

  @Test
  void close_cancelsInFlightVectoredReadFuture() throws Exception {
    SettableApiFuture<DisposableByteString> inFlight = SettableApiFuture.create();
    when(blobReadSession.readAs(any())).thenReturn(inFlight);
    GcsObjectRange range = newRange(0, 10);

    reader.readVectored(Arrays.asList(range), ByteBuffer::allocate);
    assertThat(inFlight.isCancelled()).isFalse();

    reader.close();
    assertThat(inFlight.isCancelled()).isTrue();
  }

  @Test
  void sessionRegistry_pinnedChannelsShareSessionAndUnpinnedOrCsekBypassRegistry()
      throws Exception {
    Storage mockStorage = mock(Storage.class);
    BlobReadSession sharedSession = mock(BlobReadSession.class);
    BlobReadSession unpinnedSession = mock(BlobReadSession.class);
    BlobReadSession csekSession = mock(BlobReadSession.class);
    when(mockStorage.blobReadSession(BlobId.of("test-bucket", "test-object", 42L)))
        .thenReturn(ApiFutures.immediateFuture(sharedSession))
        .thenReturn(ApiFutures.immediateFuture(csekSession));
    when(mockStorage.blobReadSession(BlobId.of("test-bucket", "test-object")))
        .thenReturn(ApiFutures.immediateFuture(unpinnedSession));

    GcsItemId pinnedId =
        GcsItemId.builder()
            .setBucketName("test-bucket")
            .setObjectName("test-object")
            .setContentGeneration(42L)
            .build();
    GcsItemInfo pinnedInfo =
        GcsItemInfo.builder().setItemId(pinnedId).setSize(100L).setContentGeneration(42L).build();
    GcsReadOptions defaultOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsReadOptions csekOptions =
        GcsReadOptions.builder()
            .setBidiTimeout(10)
            .setDecryptionKey("MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=")
            .build();

    try (GcsBidiSessionRegistry registry =
        new GcsBidiSessionRegistry(
            java.time.Duration.ofSeconds(60),
            64,
            java.time.Duration.ofMinutes(10),
            System::nanoTime,
            com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService(),
            null)) {
      try (GcsBidiReadChannel ch1 =
              new GcsBidiReadChannel(
                  mockStorage,
                  pinnedInfo,
                  defaultOptions,
                  executorServiceSupplier,
                  telemetry,
                  registry);
          GcsBidiReadChannel ch2 =
              new GcsBidiReadChannel(
                  mockStorage,
                  pinnedInfo,
                  defaultOptions,
                  executorServiceSupplier,
                  telemetry,
                  registry)) {
        assertThat(ch1.isOpen()).isTrue();
        assertThat(ch2.isOpen()).isTrue();
      }
      // Sequential open reuses idle sharedSession without another blobReadSession call.
      try (GcsBidiReadChannel ch3 =
          new GcsBidiReadChannel(
              mockStorage,
              pinnedInfo,
              defaultOptions,
              executorServiceSupplier,
              telemetry,
              registry)) {
        assertThat(ch3.isOpen()).isTrue();
      }
      verify(mockStorage, times(1)).blobReadSession(BlobId.of("test-bucket", "test-object", 42L));

      // Unpinned channel bypasses registry and closes privately.
      try (GcsBidiReadChannel unpinned =
          new GcsBidiReadChannel(
              mockStorage,
              itemId,
              defaultOptions,
              executorServiceSupplier,
              telemetry,
              null,
              registry)) {
        assertThat(unpinned.isOpen()).isTrue();
      }
      verify(unpinnedSession, times(1)).close();

      // CSEK channel bypasses registry and closes privately.
      try (GcsBidiReadChannel csek =
          new GcsBidiReadChannel(
              mockStorage, pinnedInfo, csekOptions, executorServiceSupplier, telemetry, registry)) {
        assertThat(csek.isOpen()).isTrue();
      }
      verify(csekSession, times(1)).close();
    }
    verify(sharedSession, times(1)).close();
  }

  @Test
  void sessionRegistry_staleIdleSessionTriggersFirstUseRetryOnFreshSession() throws Exception {
    Storage mockStorage = mock(Storage.class);
    BlobReadSession staleSession = mock(BlobReadSession.class);
    BlobReadSession freshSession = mock(BlobReadSession.class);
    BlobInfo blobInfo = mock(BlobInfo.class);
    when(blobInfo.getSize()).thenReturn(32L);
    when(blobInfo.getGeneration()).thenReturn(77L);
    when(staleSession.getBlobInfo()).thenReturn(blobInfo);
    when(freshSession.getBlobInfo()).thenReturn(blobInfo);

    when(mockStorage.blobReadSession(BlobId.of("test-bucket", "test-object", 77L)))
        .thenReturn(ApiFutures.immediateFuture(staleSession))
        .thenReturn(ApiFutures.immediateFuture(freshSession));

    DisposableByteString okBytes = mock(DisposableByteString.class);
    when(okBytes.byteString()).thenReturn(sequentialBytes(0, 4));
    when(staleSession.readAs(any()))
        .thenReturn(ApiFutures.immediateFailedFuture(new IOException("idle stream dead")));
    when(freshSession.readAs(any())).thenReturn(ApiFutures.immediateFuture(okBytes));

    GcsItemId pinnedId =
        GcsItemId.builder()
            .setBucketName("test-bucket")
            .setObjectName("test-object")
            .setContentGeneration(77L)
            .build();
    GcsItemInfo pinnedInfo =
        GcsItemInfo.builder().setItemId(pinnedId).setSize(32L).setContentGeneration(77L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();

    try (GcsBidiSessionRegistry registry =
        new GcsBidiSessionRegistry(
            java.time.Duration.ofSeconds(60),
            64,
            java.time.Duration.ofMinutes(10),
            System::nanoTime,
            com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService(),
            null)) {
      // Populate idle session.
      try (GcsBidiReadChannel ch1 =
          new GcsBidiReadChannel(
              mockStorage, pinnedInfo, readOptions, executorServiceSupplier, telemetry, registry)) {
        assertThat(ch1.size()).isEqualTo(32L);
      }

      // Second channel gets staleSession from idle; first read transparently retries on
      // freshSession.
      try (GcsBidiReadChannel ch2 =
          new GcsBidiReadChannel(
              mockStorage, pinnedInfo, readOptions, executorServiceSupplier, telemetry, registry)) {
        ByteBuffer dst = ByteBuffer.allocate(4);
        assertThat(ch2.read(dst)).isEqualTo(4);
        assertThat(dst.array()).isEqualTo(sequentialBytes(0, 4).toByteArray());
      }
    }
    verify(staleSession, times(1)).close();
    verify(freshSession, times(1)).close();
  }

  @Test
  void sessionRegistry_interruptedReadDoesNotRetireSharedSession() throws Exception {
    Storage mockStorage = mock(Storage.class);
    BlobReadSession sharedSession = mock(BlobReadSession.class);
    BlobInfo blobInfo = mock(BlobInfo.class);
    when(blobInfo.getSize()).thenReturn(32L);
    when(blobInfo.getGeneration()).thenReturn(88L);
    when(sharedSession.getBlobInfo()).thenReturn(blobInfo);
    when(mockStorage.blobReadSession(BlobId.of("test-bucket", "test-object", 88L)))
        .thenReturn(ApiFutures.immediateFuture(sharedSession));

    @SuppressWarnings("unchecked")
    ApiFuture<DisposableByteString> interruptedFuture = mock(ApiFuture.class);
    when(interruptedFuture.get(anyLong(), any()))
        .thenThrow(new InterruptedException("caller cancelled"));
    DisposableByteString okBytes = mock(DisposableByteString.class);
    when(okBytes.byteString()).thenReturn(sequentialBytes(0, 4));
    when(sharedSession.readAs(any()))
        .thenReturn(interruptedFuture)
        .thenReturn(ApiFutures.immediateFuture(okBytes));

    GcsItemId pinnedId =
        GcsItemId.builder()
            .setBucketName("test-bucket")
            .setObjectName("test-object")
            .setContentGeneration(88L)
            .build();
    GcsItemInfo pinnedInfo =
        GcsItemInfo.builder().setItemId(pinnedId).setSize(32L).setContentGeneration(88L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();

    try (GcsBidiSessionRegistry registry =
        new GcsBidiSessionRegistry(
            java.time.Duration.ofSeconds(60),
            64,
            java.time.Duration.ofMinutes(10),
            System::nanoTime,
            com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService(),
            null)) {
      try (GcsBidiReadChannel ch1 =
          new GcsBidiReadChannel(
              mockStorage, pinnedInfo, readOptions, executorServiceSupplier, telemetry, registry)) {
        assertThrows(IOException.class, () -> ch1.read(ByteBuffer.allocate(4)));
        assertThat(Thread.interrupted()).isTrue();
      }
      verify(interruptedFuture).cancel(true);
      verify(sharedSession, never()).close();

      // Next channel still reuses the healthy sharedSession.
      try (GcsBidiReadChannel ch2 =
          new GcsBidiReadChannel(
              mockStorage, pinnedInfo, readOptions, executorServiceSupplier, telemetry, registry)) {
        ByteBuffer dst = ByteBuffer.allocate(4);
        assertThat(ch2.read(dst)).isEqualTo(4);
      }
      verify(mockStorage, times(1)).blobReadSession(BlobId.of("test-bucket", "test-object", 88L));
    }
    verify(sharedSession, times(1)).close();
  }

  @Test
  void sessionRegistry_vectoredFailureAndTimeoutAndErrorRetireSharedSession() throws Exception {
    Storage mockStorage = mock(Storage.class);
    BlobReadSession s1 = mock(BlobReadSession.class);
    BlobReadSession s2 = mock(BlobReadSession.class);
    BlobReadSession s3 = mock(BlobReadSession.class);
    BlobInfo blobInfo = mock(BlobInfo.class);
    when(blobInfo.getSize()).thenReturn(32L);
    when(blobInfo.getGeneration()).thenReturn(99L);
    when(s1.getBlobInfo()).thenReturn(blobInfo);
    when(s2.getBlobInfo()).thenReturn(blobInfo);
    when(s3.getBlobInfo()).thenReturn(blobInfo);
    when(mockStorage.blobReadSession(BlobId.of("test-bucket", "test-object", 99L)))
        .thenReturn(ApiFutures.immediateFuture(s1))
        .thenReturn(ApiFutures.immediateFuture(s2))
        .thenReturn(ApiFutures.immediateFuture(s3));

    // s1 fails a vectored read -> retired.
    when(s1.readAs(any())).thenReturn(ApiFutures.immediateFailedFuture(new IOException("boom")));
    // s2 times out -> retired.
    @SuppressWarnings("unchecked")
    ApiFuture<DisposableByteString> timeoutFuture = mock(ApiFuture.class);
    when(timeoutFuture.get(anyLong(), any())).thenThrow(new TimeoutException("timed out"));
    when(s2.readAs(any())).thenReturn(timeoutFuture);
    // s3 throws Error inside ExecutionException -> propagates Error and retires.
    when(s3.readAs(any()))
        .thenReturn(ApiFutures.immediateFailedFuture(new OutOfMemoryError("oom")));

    GcsItemId pinnedId =
        GcsItemId.builder()
            .setBucketName("test-bucket")
            .setObjectName("test-object")
            .setContentGeneration(99L)
            .build();
    GcsItemInfo pinnedInfo =
        GcsItemInfo.builder().setItemId(pinnedId).setSize(32L).setContentGeneration(99L).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();

    try (GcsBidiSessionRegistry registry =
        new GcsBidiSessionRegistry(
            java.time.Duration.ofSeconds(60),
            64,
            java.time.Duration.ofMinutes(10),
            System::nanoTime,
            com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService(),
            null)) {
      try (GcsBidiReadChannel ch1 =
          new GcsBidiReadChannel(
              mockStorage, pinnedInfo, readOptions, executorServiceSupplier, telemetry, registry)) {
        GcsObjectRange range = newRange(0, 4);
        ch1.readVectored(Arrays.asList(range), ByteBuffer::allocate);
        assertThrows(ExecutionException.class, () -> range.getByteBufferFuture().get());
      }
      verify(s1, times(1)).close();

      try (GcsBidiReadChannel ch2 =
          new GcsBidiReadChannel(
              mockStorage, pinnedInfo, readOptions, executorServiceSupplier, telemetry, registry)) {
        assertThrows(IOException.class, () -> ch2.read(ByteBuffer.allocate(4)));
      }
      verify(s2, times(1)).close();

      try (GcsBidiReadChannel ch3 =
          new GcsBidiReadChannel(
              mockStorage, pinnedInfo, readOptions, executorServiceSupplier, telemetry, registry)) {
        assertThrows(OutOfMemoryError.class, () -> ch3.read(ByteBuffer.allocate(4)));
      }
      verify(s3, times(1)).close();
    }
  }

  @Test
  void close_withFailedPendingSessionFuture_doesNotThrow() throws Exception {
    SettableApiFuture<BlobReadSession> pendingSession = SettableApiFuture.create();
    Storage pendingStorage = mock(Storage.class);
    when(pendingStorage.blobReadSession(any(BlobId.class))).thenReturn(pendingSession);
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    GcsBidiReadChannel pendingReader =
        new GcsBidiReadChannel(
            pendingStorage, itemId, readOptions, executorServiceSupplier, telemetry);

    pendingReader.close();
    pendingSession.setException(new IOException("open failed"));
    assertThat(pendingReader.isOpen()).isFalse();
  }

  private GcsBidiReadChannel createChannelWithItemInfo(GcsItemInfo itemInfo) throws IOException {
    GcsReadOptions readOptions = GcsReadOptions.builder().setBidiTimeout(10).build();
    return new GcsBidiReadChannel(
        storage, itemInfo, readOptions, executorServiceSupplier, telemetry);
  }

  private GcsBidiReadChannel newReaderWithMergeOptions(int maxMergeGap) throws IOException {
    GcsReadOptions readOptions =
        GcsReadOptions.builder()
            .setBidiTimeout(10)
            .setGcsVectoredReadOptions(
                GcsVectoredReadOptions.builder()
                    .setMaxMergeGap(maxMergeGap)
                    .setMaxMergeSize(KB)
                    .build())
            .build();
    return new GcsBidiReadChannel(storage, itemId, readOptions, executorServiceSupplier, telemetry);
  }

  private static GcsObjectRange newRange(long offset, int length) {
    return GcsObjectRange.builder()
        .setOffset(offset)
        .setLength(length)
        .setByteBufferFuture(new CompletableFuture<>())
        .build();
  }

  /**
   * Returns {@code length} bytes whose values are their absolute offsets starting at {@code start}.
   */
  private static ByteString sequentialBytes(int start, int length) {
    byte[] data = new byte[length];
    for (int i = 0; i < length; i++) {
      data[i] = (byte) (start + i);
    }
    return ByteString.copyFrom(data);
  }

  private static byte[] toByteArray(ByteBuffer buffer) {
    byte[] bytes = new byte[buffer.remaining()];
    buffer.duplicate().get(bytes);
    return bytes;
  }
}
