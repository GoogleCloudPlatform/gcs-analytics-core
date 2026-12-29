/*
 * Copyright 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.gcs.analyticscore.core.prefetch;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import com.google.cloud.gcs.analyticscore.client.GcsItemId;
import com.google.cloud.gcs.analyticscore.client.GcsObjectRange;
import com.google.cloud.gcs.analyticscore.client.PrefetchBufferCache;
import com.google.cloud.gcs.analyticscore.client.VectoredSeekableByteChannel;
import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Range;
import java.io.IOException;
import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class PrefetchSchedulerTest {

  private static final GcsItemId ITEM_ID =
      GcsItemId.builder().setBucketName("bucket").setObjectName("data.parquet").build();
  private static final int CONTENT_LENGTH = 512;
  private static final int RANGE_LENGTH = 32;
  private static final long RANGE_OFFSET = 64;
  private static final long MAX_MERGE_BYTES = 4 * RANGE_LENGTH;

  private final byte[] content = createContent();
  private FakePrefetchChannel channel;
  private Telemetry telemetry;
  private PrefetchBufferCache bufferCache;
  private PrefetchScheduler scheduler;

  @BeforeEach
  void createScheduler() {
    channel = new FakePrefetchChannel(content);
    telemetry = new Telemetry(ImmutableList.of());
    bufferCache = new PrefetchBufferCache(CONTENT_LENGTH, 60, telemetry);
    scheduler =
        new PrefetchScheduler(
            bufferCache.registerStream(ITEM_ID), bufferCache.getMaxSizeBytes(), MAX_MERGE_BYTES);
  }

  @AfterEach
  void closeScheduler() {
    scheduler.close();
    telemetry.close();
  }

  @Test
  void schedule_uncachedRange_cachesItsContent() {
    schedule(RANGE_OFFSET);

    assertThat(readCachedRange(RANGE_OFFSET, RANGE_LENGTH))
        .isEqualTo(slice(RANGE_OFFSET, RANGE_LENGTH));
  }

  @Test
  void schedule_touchingRanges_fetchesOneJoinedRange() {
    schedule(0, RANGE_LENGTH);

    assertThat(channel.fetchedRanges()).containsExactly(Range.closedOpen(0L, 2L * RANGE_LENGTH));
  }

  @Test
  void schedule_rangesWithGap_fetchesEachRange() {
    schedule(0, 2 * RANGE_LENGTH);

    assertThat(channel.fetchedRanges())
        .containsExactly(
            Range.closedOpen(0L, (long) RANGE_LENGTH),
            Range.closedOpen(2L * RANGE_LENGTH, 3L * RANGE_LENGTH))
        .inOrder();
  }

  @Test
  void schedule_unsortedRanges_fetchesThemInAscendingOrder() {
    schedule(2 * RANGE_LENGTH, 0);

    assertThat(channel.fetchedRanges())
        .containsExactly(
            Range.closedOpen(0L, (long) RANGE_LENGTH),
            Range.closedOpen(2L * RANGE_LENGTH, 3L * RANGE_LENGTH))
        .inOrder();
  }

  @Test
  void schedule_touchingRangesLongerThanMergeCap_stopsJoiningAtTheCap() {
    schedule(0, 32, 64, 96, 128);

    assertThat(channel.fetchedRanges())
        .containsExactly(Range.closedOpen(0L, MAX_MERGE_BYTES), Range.closedOpen(128L, 160L))
        .inOrder();
  }

  @Test
  void schedule_rangeLongerThanMergeCapThatFitsInCache_fetchesItWhole() {
    Range<Long> longRange = Range.closedOpen(0L, 2 * MAX_MERGE_BYTES);

    scheduler.schedule(channel, ImmutableList.of(longRange), CONTENT_LENGTH);

    assertThat(channel.fetchedRanges()).containsExactly(longRange);
  }

  @Test
  void schedule_rangeInsideAnotherRange_fetchesOnlyTheOuterRange() {
    Range<Long> columnChunk = Range.closedOpen(0L, 2 * MAX_MERGE_BYTES);
    Range<Long> dictionaryPage = Range.closedOpen(0L, 8L);

    scheduler.schedule(channel, ImmutableList.of(dictionaryPage, columnChunk), CONTENT_LENGTH);

    assertThat(channel.fetchedRanges()).containsExactly(columnChunk);
  }

  @Test
  void schedule_rangeInsideAnotherRange_returnsTheOuterRange() {
    Range<Long> columnChunk = Range.closedOpen(0L, 2 * MAX_MERGE_BYTES);
    Range<Long> dictionaryPage = Range.closedOpen(0L, 8L);

    ImmutableList<Range<Long>> scheduled =
        scheduler.schedule(channel, ImmutableList.of(dictionaryPage, columnChunk), CONTENT_LENGTH);

    assertThat(scheduled).containsExactly(columnChunk);
  }

  @Test
  void schedule_rangeLongerThanCache_skipsItAndReturnsNoRanges() {
    long fileSize = 2L * CONTENT_LENGTH;

    ImmutableList<Range<Long>> scheduled =
        scheduler.schedule(channel, ImmutableList.of(Range.closedOpen(0L, fileSize)), fileSize);

    assertThat(scheduled).isEmpty();
    assertThat(channel.fetchedRanges()).isEmpty();
  }

  @Test
  void schedule_touchingRangesOnPartlyFullCache_cachesTheJoinedRangesThatFit() {
    int freeBytes = 3 * RANGE_LENGTH - 8;
    try (PrefetchBufferCache.RegisteredStream otherStream = bufferCache.registerStream(ITEM_ID)) {
      otherStream.registerRange(
          RANGE_LENGTH * 8L, CONTENT_LENGTH - freeBytes, new CompletableFuture<>(), () -> {});
      try (PrefetchScheduler smallMergeScheduler =
          new PrefetchScheduler(
              bufferCache.registerStream(ITEM_ID),
              bufferCache.getMaxSizeBytes(),
              2 * RANGE_LENGTH)) {

        ImmutableList<Range<Long>> scheduled =
            smallMergeScheduler.schedule(channel, rangesAt(0, 32, 64), CONTENT_LENGTH);

        assertThat(scheduled).containsExactly(Range.closedOpen(0L, 2L * RANGE_LENGTH));
        assertThat(bufferCache.isCovered(ITEM_ID, 0, 2 * RANGE_LENGTH)).isTrue();
      }
    }
  }

  @Test
  void schedule_rangeAlreadyInFlight_doesNotFetchIt() {
    try (PrefetchBufferCache.RegisteredStream otherStream = bufferCache.registerStream(ITEM_ID)) {
      otherStream.registerRange(RANGE_OFFSET, RANGE_LENGTH, new CompletableFuture<>(), () -> {});

      schedule(RANGE_OFFSET);

      assertThat(channel.fetchedRanges()).isEmpty();
    }
  }

  @Test
  void schedule_rangeAlreadyCached_returnsThatRange() {
    schedule(RANGE_OFFSET);

    assertThat(schedule(RANGE_OFFSET))
        .containsExactly(Range.closedOpen(RANGE_OFFSET, RANGE_OFFSET + RANGE_LENGTH));
  }

  @Test
  void schedule_cachedRangeTouchingUncachedRange_fetchesOnlyTheUncachedRange() {
    schedule(0);

    schedule(0, RANGE_LENGTH);

    assertThat(channel.fetchedRanges().get(1))
        .isEqualTo(Range.closedOpen((long) RANGE_LENGTH, 2L * RANGE_LENGTH));
  }

  @Test
  void schedule_rangeContainingCachedRange_fetchesTheWholeRange() {
    Range<Long> containingRange = Range.closedOpen(RANGE_OFFSET, RANGE_OFFSET + 2 * RANGE_LENGTH);
    schedule(RANGE_OFFSET);

    scheduler.schedule(channel, ImmutableList.of(containingRange), CONTENT_LENGTH);

    assertThat(channel.fetchedRanges().get(1)).isEqualTo(containingRange);
  }

  @Test
  void schedule_rangeEndingPastTheFile_fetchesOnlyTheBytesInsideTheFile() {
    scheduler.schedule(
        channel, ImmutableList.of(Range.closedOpen(RANGE_OFFSET, Long.MAX_VALUE)), CONTENT_LENGTH);

    assertThat(channel.fetchedRanges())
        .containsExactly(Range.closedOpen(RANGE_OFFSET, (long) CONTENT_LENGTH));
  }

  @Test
  void schedule_closedRange_fetchesItAsClosedOpen() {
    scheduler.schedule(
        channel, ImmutableList.of(Range.closed(RANGE_OFFSET, RANGE_OFFSET + 31)), CONTENT_LENGTH);

    assertThat(channel.fetchedRanges())
        .containsExactly(Range.closedOpen(RANGE_OFFSET, RANGE_OFFSET + RANGE_LENGTH));
  }

  @Test
  void schedule_rangesOutsideTheFile_fetchNothing() {
    long farOffset = (1L << 32) + RANGE_OFFSET;

    scheduler.schedule(
        channel,
        ImmutableList.of(
            Range.closedOpen((long) CONTENT_LENGTH, (long) CONTENT_LENGTH + RANGE_LENGTH),
            Range.closedOpen(farOffset, farOffset + RANGE_LENGTH)),
        CONTENT_LENGTH);

    assertThat(channel.fetchedRanges()).isEmpty();
  }

  @Test
  void schedule_negativeFileSize_throwsIllegalArgumentException() {
    ImmutableList<Range<Long>> ranges = rangesAt(0);

    assertThrows(
        IllegalArgumentException.class,
        () -> scheduler.schedule(channel, ranges, /* fileSize= */ -1));
  }

  @Test
  void schedule_nullSourceWithUncachedRange_throwsNullPointerException() {
    ImmutableList<Range<Long>> ranges = rangesAt(RANGE_OFFSET);

    NullPointerException exception =
        assertThrows(
            NullPointerException.class,
            () -> scheduler.schedule(/* source= */ null, ranges, CONTENT_LENGTH));

    assertThat(exception).hasMessageThat().isEqualTo("source cannot be null");
  }

  @Test
  void schedule_nullSourceWithNoRanges_throwsNullPointerException() {
    ImmutableList<Range<Long>> ranges = ImmutableList.of();

    NullPointerException exception =
        assertThrows(
            NullPointerException.class,
            () -> scheduler.schedule(/* source= */ null, ranges, CONTENT_LENGTH));

    assertThat(exception).hasMessageThat().isEqualTo("source cannot be null");
  }

  @Test
  void schedule_nullByteRangesAndNegativeFileSize_throwsNullPointerException() {
    NullPointerException exception =
        assertThrows(
            NullPointerException.class,
            () -> scheduler.schedule(channel, /* byteRanges= */ null, /* fileSize= */ -1));

    assertThat(exception).hasMessageThat().isEqualTo("byteRanges cannot be null");
  }

  @Test
  void schedule_channelThrowsIOException_failsEveryFetchAndReturnsNoRanges() {
    channel.failWith(new IOException("rejected"));

    ImmutableList<Range<Long>> scheduled = schedule(RANGE_OFFSET, RANGE_OFFSET + 2 * RANGE_LENGTH);

    assertThat(scheduled).isEmpty();
    assertThat(failedFetchCount()).isEqualTo(2);
  }

  @Test
  void schedule_channelThrowsRuntimeException_failsEveryFetchAndReturnsNoRanges() {
    channel.failWith(new UnsupportedOperationException("prefetch is not supported"));

    ImmutableList<Range<Long>> scheduled = schedule(RANGE_OFFSET, RANGE_OFFSET + 2 * RANGE_LENGTH);

    assertThat(scheduled).isEmpty();
    assertThat(failedFetchCount()).isEqualTo(2);
  }

  @Test
  void schedule_channelThrowsError_failsEveryFetchAndRethrows() {
    channel.failWith(new OutOfMemoryError("simulated"));

    assertThrows(
        OutOfMemoryError.class, () -> schedule(RANGE_OFFSET, RANGE_OFFSET + 2 * RANGE_LENGTH));

    assertThat(failedFetchCount()).isEqualTo(2);
  }

  @Test
  void schedule_channelThrowsAfterCompletingFirstRange_failsTheRemainingRange() throws IOException {
    long secondOffset = RANGE_OFFSET + 2 * RANGE_LENGTH;
    VectoredSeekableByteChannel partlyFailingChannel = mock(VectoredSeekableByteChannel.class);
    doAnswer(
            invocation -> {
              channel.record(invocation.getArgument(0));
              channel
                  .ranges
                  .get(0)
                  .getByteBufferFuture()
                  .complete(ByteBuffer.wrap(slice(RANGE_OFFSET, RANGE_LENGTH)));
              throw new IOException("failed on second range");
            })
        .when(partlyFailingChannel)
        .prefetchVectored(any(), any());

    scheduler.schedule(partlyFailingChannel, rangesAt(RANGE_OFFSET, secondOffset), CONTENT_LENGTH);

    assertThat(channel.ranges.get(1).getByteBufferFuture().isCompletedExceptionally()).isTrue();
  }

  @Test
  void schedule_fetchFailsAfterReturning_dropsTheRangeFromCache() {
    channel.deferCompletion();
    schedule(RANGE_OFFSET);

    channel.ranges.get(0).getByteBufferFuture().completeExceptionally(new IOException("async"));

    assertThat(bufferCache.isCovered(ITEM_ID, RANGE_OFFSET, RANGE_LENGTH)).isFalse();
  }

  @Test
  void schedule_rangeReadBeforeScheduleReturns_returnsThatRange() throws IOException {
    VectoredSeekableByteChannel readingChannel = mock(VectoredSeekableByteChannel.class);
    doAnswer(
            invocation -> {
              channel.prefetchVectored(invocation.getArgument(0), invocation.getArgument(1));
              byte[] unused = readCachedRange(RANGE_OFFSET, RANGE_LENGTH);
              return null;
            })
        .when(readingChannel)
        .prefetchVectored(any(), any());

    assertThat(scheduler.schedule(readingChannel, rangesAt(RANGE_OFFSET), CONTENT_LENGTH))
        .containsExactly(Range.closedOpen(RANGE_OFFSET, RANGE_OFFSET + RANGE_LENGTH));
  }

  @Test
  void schedule_afterClose_fetchesNothing() {
    scheduler.close();

    schedule(RANGE_OFFSET);

    assertThat(channel.fetchedRanges()).isEmpty();
  }

  @Test
  void cancelAll_pendingFetch_dropsTheRangeFromCache() {
    channel.deferCompletion();
    schedule(RANGE_OFFSET);

    scheduler.cancelAll();

    assertThat(bufferCache.isCovered(ITEM_ID, RANGE_OFFSET, 1)).isFalse();
  }

  @Test
  void cancelAll_afterReaderStartsWaiting_keepsTheFetch() {
    channel.deferCompletion();
    schedule(RANGE_OFFSET);
    startWaitingOn(RANGE_OFFSET);

    scheduler.cancelAll();

    assertThat(cancelledFetchCount()).isEqualTo(0);
  }

  @Test
  void cancelAll_rangeScheduledAgainAfterEviction_cancelsBothFetches() {
    channel.deferCompletion();
    schedule(RANGE_OFFSET);
    bufferCache.invalidateAll();
    schedule(RANGE_OFFSET);

    scheduler.cancelAll();

    assertThat(cancelledFetchCount()).isEqualTo(2);
  }

  @Test
  void cancelAll_readerStartsWaitingOnAnotherRangeDuringCancel_keepsThatFetch() {
    channel.deferCompletion();
    schedule(RANGE_OFFSET, RANGE_OFFSET + 2 * RANGE_LENGTH);
    GcsObjectRange first = channel.ranges.get(0);
    GcsObjectRange second = channel.ranges.get(1);
    startWaitingWhenComplete(/* completed= */ first, /* waited= */ second);
    startWaitingWhenComplete(/* completed= */ second, /* waited= */ first);

    scheduler.cancelAll();

    assertThat(cancelledFetchCount()).isEqualTo(1);
  }

  @Test
  void discardRangesStartingIn_pendingFetches_cancelsOnlyThoseInsideWindow() {
    long middleOffset = RANGE_OFFSET + 2 * RANGE_LENGTH;
    long laterOffset = RANGE_OFFSET + 4 * RANGE_LENGTH;
    channel.deferCompletion();
    schedule(RANGE_OFFSET, middleOffset, laterOffset);

    scheduler.discardRangesStartingIn(middleOffset, laterOffset);

    assertThat(channel.ranges.get(0).getByteBufferFuture().isDone()).isFalse();
    assertThat(channel.ranges.get(1).getByteBufferFuture().isCancelled()).isTrue();
    assertThat(channel.ranges.get(2).getByteBufferFuture().isDone()).isFalse();
    assertThat(bufferCache.isCovered(ITEM_ID, RANGE_OFFSET, 1)).isTrue();
    assertThat(bufferCache.isCovered(ITEM_ID, middleOffset, 1)).isFalse();
    assertThat(bufferCache.isCovered(ITEM_ID, laterOffset, 1)).isTrue();
  }

  @Test
  void discardRangesStartingIn_downloadedRange_evictsIt() {
    schedule(RANGE_OFFSET);

    scheduler.discardRangesStartingIn(RANGE_OFFSET, RANGE_OFFSET + RANGE_LENGTH);

    assertThat(bufferCache.isCovered(ITEM_ID, RANGE_OFFSET, 1)).isFalse();
  }

  @Test
  void discardRangesStartingIn_readerWaitsOnFetch_keepsAndServesTheFetch() throws Exception {
    channel.deferCompletion();
    schedule(RANGE_OFFSET);
    GcsObjectRange waitingRequest =
        GcsObjectRange.builder()
            .setOffset(RANGE_OFFSET)
            .setLength(RANGE_LENGTH)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    assertThat(
            bufferCache.serveVectoredFromCache(
                ITEM_ID, ImmutableList.of(waitingRequest), ByteBuffer::allocate, range -> {}))
        .isEmpty();

    scheduler.discardRangesStartingIn(RANGE_OFFSET, RANGE_OFFSET + RANGE_LENGTH);
    channel
        .ranges
        .get(0)
        .getByteBufferFuture()
        .complete(ByteBuffer.wrap(slice(RANGE_OFFSET, RANGE_LENGTH)));

    assertThat(cancelledFetchCount()).isEqualTo(0);
    ByteBuffer served = waitingRequest.getByteBufferFuture().get();
    byte[] actual = new byte[served.remaining()];
    served.get(actual);
    assertThat(actual).isEqualTo(slice(RANGE_OFFSET, RANGE_LENGTH));
  }

  @Test
  void discardRangesStartingIn_emptyWindow_isNoOp() {
    schedule(RANGE_OFFSET);

    scheduler.discardRangesStartingIn(RANGE_OFFSET, RANGE_OFFSET);

    assertThat(bufferCache.isCovered(ITEM_ID, RANGE_OFFSET, 1)).isTrue();
  }

  @Test
  void discardRangesStartingIn_invalidBounds_throwsIllegalArgumentException() {
    assertThrows(
        IllegalArgumentException.class, () -> scheduler.discardRangesStartingIn(-1, RANGE_OFFSET));
    assertThrows(
        IllegalArgumentException.class,
        () -> scheduler.discardRangesStartingIn(RANGE_OFFSET + 1, RANGE_OFFSET));
  }

  @Test
  void close_pendingFetch_cancelsIt() {
    channel.deferCompletion();
    schedule(RANGE_OFFSET);

    scheduler.close();

    assertThat(cancelledFetchCount()).isEqualTo(1);
  }

  @Test
  void close_closesStreamBeforeCancellingSoCallbackCannotRegisterNewRange() {
    long secondOffset = RANGE_OFFSET + 2 * RANGE_LENGTH;
    channel.deferCompletion();
    schedule(RANGE_OFFSET);
    CompletableFuture<ByteBuffer> unused =
        channel
            .ranges
            .get(0)
            .getByteBufferFuture()
            .whenComplete((data, e) -> schedule(secondOffset));

    scheduler.close();

    assertThat(channel.fetchedRanges())
        .containsExactly(Range.closedOpen(RANGE_OFFSET, RANGE_OFFSET + RANGE_LENGTH));
  }

  @Test
  void schedule_readerWaitsOnInFlightRange_promotesPrefetchOnce() {
    channel.deferCompletion();
    schedule(RANGE_OFFSET);
    GcsObjectRange submitted = channel.submittedRanges().get(0);

    startWaitingOn(RANGE_OFFSET);
    startWaitingOn(RANGE_OFFSET);

    assertThat(channel.promotedRanges()).containsExactly(submitted);
  }

  @Test
  void schedule_readerWaitsDuringPrefetchVectoredSubmission_promotesAfterSubmission() {
    channel.deferCompletion();
    channel.onPrefetchVectored(requested -> startWaitingOn(RANGE_OFFSET));

    schedule(RANGE_OFFSET);

    assertThat(channel.promotedRanges()).containsExactlyElementsIn(channel.submittedRanges());
  }

  @Test
  void schedule_prefetchVectoredThrowsAfterEarlyWait_doesNotPromote() {
    channel.failWith(new IOException("network error"));
    channel.onPrefetchVectored(requested -> startWaitingOn(RANGE_OFFSET));

    schedule(RANGE_OFFSET);

    assertThat(channel.promotedRanges()).isEmpty();
  }

  @Test
  void schedule_promotePrefetchThrowsAfterEarlyWait_returnsScheduledRangesAndPromotesRemaining() {
    long secondOffset = RANGE_OFFSET + 2 * RANGE_LENGTH;
    channel.deferCompletion();
    channel.failPromoteWith(new IllegalStateException("promote failed"));
    channel.onPrefetchVectored(
        requested -> {
          startWaitingOn(RANGE_OFFSET);
          startWaitingOn(secondOffset);
        });

    ImmutableList<Range<Long>> scheduled = schedule(RANGE_OFFSET, secondOffset);

    assertThat(scheduled)
        .containsExactly(
            Range.closedOpen(RANGE_OFFSET, RANGE_OFFSET + RANGE_LENGTH),
            Range.closedOpen(secondOffset, secondOffset + RANGE_LENGTH));
    assertThat(channel.promotedRanges()).containsExactlyElementsIn(channel.submittedRanges());
    assertThat(channel.submittedRanges().get(0).getByteBufferFuture().isDone()).isFalse();
    assertThat(channel.submittedRanges().get(1).getByteBufferFuture().isDone()).isFalse();
  }

  @Test
  void schedule_promotePrefetchThrowsOnReaderWait_keepsReaderWaitingOnInFlightRange() {
    channel.deferCompletion();
    channel.failPromoteWith(new IllegalStateException("promote failed"));
    schedule(RANGE_OFFSET);
    GcsObjectRange readerRange =
        GcsObjectRange.builder()
            .setOffset(RANGE_OFFSET)
            .setLength(RANGE_LENGTH)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();

    List<GcsObjectRange> unserved =
        bufferCache.serveVectoredFromCache(
            ITEM_ID, ImmutableList.of(readerRange), ByteBuffer::allocate, failed -> {});

    assertThat(unserved).isEmpty();
    assertThat(channel.promotedRanges()).containsExactlyElementsIn(channel.submittedRanges());
    assertThat(readerRange.getByteBufferFuture().isDone()).isFalse();
  }

  @Test
  void schedule_afterFetchCompletesWithOtherStreamOpen_doesNotRetainClosedChannel() {
    try (PrefetchBufferCache.RegisteredStream otherStream = bufferCache.registerStream(ITEM_ID)) {
      WeakReference<FakePrefetchChannel> channelRef =
          scheduleAndCloseTransientScheduler(
              /* deferCompletion= */ false, /* waitBeforeClose= */ false);

      assertThat(bufferCache.isCovered(ITEM_ID, RANGE_OFFSET, RANGE_LENGTH)).isTrue();
      assertThat(awaitCleared(channelRef)).isTrue();
    }
  }

  @Test
  void schedule_afterPromotionWithOtherStreamOpen_doesNotRetainClosedChannel() {
    try (PrefetchBufferCache.RegisteredStream otherStream = bufferCache.registerStream(ITEM_ID)) {
      WeakReference<FakePrefetchChannel> channelRef =
          scheduleAndCloseTransientScheduler(
              /* deferCompletion= */ true, /* waitBeforeClose= */ true);

      assertThat(bufferCache.isCovered(ITEM_ID, RANGE_OFFSET, RANGE_LENGTH)).isTrue();
      assertThat(awaitCleared(channelRef)).isTrue();
    }
  }

  private WeakReference<FakePrefetchChannel> scheduleAndCloseTransientScheduler(
      boolean deferCompletion, boolean waitBeforeClose) {
    FakePrefetchChannel transientChannel = new FakePrefetchChannel(content);
    if (deferCompletion) {
      transientChannel.deferCompletion();
    }
    try (PrefetchScheduler transientScheduler =
        new PrefetchScheduler(
            bufferCache.registerStream(ITEM_ID), bufferCache.getMaxSizeBytes(), MAX_MERGE_BYTES)) {
      transientScheduler.schedule(transientChannel, rangesAt(RANGE_OFFSET), CONTENT_LENGTH);
      if (waitBeforeClose) {
        startWaitingOn(RANGE_OFFSET);
      }
    }
    return new WeakReference<>(transientChannel);
  }

  private static boolean awaitCleared(WeakReference<?> reference) {
    for (int attempt = 0; attempt < 50; attempt++) {
      if (reference.get() == null) {
        return true;
      }
      System.gc();
      try {
        Thread.sleep(10);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }
    return reference.get() == null;
  }

  private ImmutableList<Range<Long>> schedule(long... rangeOffsets) {
    return scheduler.schedule(channel, rangesAt(rangeOffsets), CONTENT_LENGTH);
  }

  private static ImmutableList<Range<Long>> rangesAt(long... rangeOffsets) {
    return Arrays.stream(rangeOffsets)
        .mapToObj(offset -> Range.closedOpen(offset, offset + RANGE_LENGTH))
        .collect(toImmutableList());
  }

  private long failedFetchCount() {
    return channel.ranges.stream()
        .filter(range -> range.getByteBufferFuture().isCompletedExceptionally())
        .count();
  }

  private long cancelledFetchCount() {
    return channel.ranges.stream()
        .filter(range -> range.getByteBufferFuture().isCancelled())
        .count();
  }

  /** Makes a reader start waiting on {@code waited} at the moment {@code completed} completes. */
  private void startWaitingWhenComplete(GcsObjectRange completed, GcsObjectRange waited) {
    CompletableFuture<ByteBuffer> unused =
        completed
            .getByteBufferFuture()
            .whenComplete((data, error) -> startWaitingOn(waited.getOffset()));
  }

  private void startWaitingOn(long offset) {
    List<GcsObjectRange> unused =
        bufferCache.serveVectoredFromCache(
            ITEM_ID,
            ImmutableList.of(
                GcsObjectRange.builder()
                    .setOffset(offset)
                    .setLength(RANGE_LENGTH)
                    .setByteBufferFuture(new CompletableFuture<>())
                    .build()),
            ByteBuffer::allocate,
            range -> {});
  }

  private byte[] readCachedRange(long offset, int length) {
    ByteBuffer destination = ByteBuffer.allocate(length);
    int copiedBytes = bufferCache.serveFromCache(ITEM_ID, offset, destination);
    return Arrays.copyOf(destination.array(), copiedBytes);
  }

  private byte[] slice(long offset, int length) {
    return Arrays.copyOfRange(content, (int) offset, (int) offset + length);
  }

  private static byte[] createContent() {
    byte[] bytes = new byte[CONTENT_LENGTH];
    for (int index = 0; index < CONTENT_LENGTH; index++) {
      bytes[index] = (byte) (index % 251);
    }
    return bytes;
  }

  /**
   * Records the ranges passed to {@code prefetchVectored} and completes them from {@code content},
   * unless told to defer completion or to throw.
   */
  private static final class FakePrefetchChannel implements VectoredSeekableByteChannel {
    private final byte[] content;
    private final List<GcsObjectRange> ranges = new ArrayList<>();
    private final List<GcsObjectRange> promoted = Collections.synchronizedList(new ArrayList<>());
    private Consumer<List<GcsObjectRange>> prefetchHook;
    private boolean deferCompletion;
    private Throwable failure;
    private RuntimeException promoteFailure;

    private FakePrefetchChannel(byte[] content) {
      this.content = content;
    }

    void deferCompletion() {
      deferCompletion = true;
    }

    void failWith(Throwable failure) {
      this.failure = failure;
    }

    void failPromoteWith(RuntimeException promoteFailure) {
      this.promoteFailure = promoteFailure;
    }

    void onPrefetchVectored(Consumer<List<GcsObjectRange>> hook) {
      this.prefetchHook = hook;
    }

    void record(List<GcsObjectRange> requested) {
      ranges.addAll(requested);
    }

    List<GcsObjectRange> submittedRanges() {
      return ranges;
    }

    List<GcsObjectRange> promotedRanges() {
      return promoted;
    }

    ImmutableList<Range<Long>> fetchedRanges() {
      return ranges.stream()
          .map(range -> Range.closedOpen(range.getOffset(), range.getOffset() + range.getLength()))
          .collect(toImmutableList());
    }

    @Override
    public void promotePrefetch(GcsObjectRange range) {
      promoted.add(range);
      if (promoteFailure != null) {
        throw promoteFailure;
      }
    }

    @Override
    public void prefetchVectored(List<GcsObjectRange> requested, IntFunction<ByteBuffer> allocate)
        throws IOException {
      ranges.addAll(requested);
      if (prefetchHook != null) {
        prefetchHook.accept(requested);
      }
      if (failure instanceof IOException) {
        throw (IOException) failure;
      }
      if (failure instanceof RuntimeException) {
        throw (RuntimeException) failure;
      }
      if (failure instanceof Error) {
        throw (Error) failure;
      }
      if (deferCompletion) {
        return;
      }
      for (GcsObjectRange range : requested) {
        int start = (int) range.getOffset();
        range
            .getByteBufferFuture()
            .complete(
                ByteBuffer.wrap(Arrays.copyOfRange(content, start, start + range.getLength())));
      }
    }

    @Override
    public void readVectored(List<GcsObjectRange> ranges, IntFunction<ByteBuffer> allocate) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int read(ByteBuffer dst) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int write(ByteBuffer src) {
      throw new UnsupportedOperationException();
    }

    @Override
    public long position() {
      throw new UnsupportedOperationException();
    }

    @Override
    public FakePrefetchChannel position(long newPosition) {
      throw new UnsupportedOperationException();
    }

    @Override
    public long size() {
      return content.length;
    }

    @Override
    public FakePrefetchChannel truncate(long size) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean isOpen() {
      return true;
    }

    @Override
    public void close() {}
  }
}
