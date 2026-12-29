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

import static com.google.common.base.Preconditions.checkNotNull;

import com.google.cloud.gcs.analyticscore.client.AnalyticsCacheManager;
import com.google.cloud.gcs.analyticscore.client.GcsFileInfo;
import com.google.cloud.gcs.analyticscore.client.GcsItemId;
import com.google.cloud.gcs.analyticscore.client.GcsItemInfo;
import com.google.cloud.gcs.analyticscore.client.GcsObjectRange;
import com.google.cloud.gcs.analyticscore.client.PrefetchBufferCache;
import com.google.cloud.gcs.analyticscore.client.SchemaAccessHistory;
import com.google.cloud.gcs.analyticscore.client.VectoredSeekableByteChannel;
import com.google.cloud.gcs.analyticscore.core.optimizer.FormatOptimizer;
import com.google.cloud.gcs.analyticscore.core.optimizer.GcsFooterOptimizer;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableRangeSet;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeSet;
import com.google.common.math.LongMath;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link FormatOptimizer} that learns read columns per Parquet schema and prefetches dictionary
 * and data ranges on footer, dictionary and data reads.
 *
 * <p>Footer I/O is owned by {@code GcsFooterOptimizer}; this optimizer reads the stream-local
 * footer when available and falls back to {@link AnalyticsCacheManager}.
 *
 * <p>Two-stream and positional-footer predictive prefetch require a positive {@code
 * contentGeneration} on the opened {@link GcsItemId}. Streams opened without one keep prefetching
 * single-stream local and do not record filter outcomes in {@link SchemaAccessHistory}.
 *
 * <p>This class is for internal use by the library and can change without notice. Instances are
 * bound to a single stream and are not thread-safe. Two callbacks can also run on another thread:
 * fallback reads when a cached download fails, and scheduling the next row group once a vectored
 * read finishes.
 */
public final class PredictivePrefetchOptimizer implements FormatOptimizer {

  private static final Logger LOG = LoggerFactory.getLogger(PredictivePrefetchOptimizer.class);
  private static final String PARQUET_EXTENSION = ".parquet";
  // The footer length and the closing magic, which end every Parquet file.
  private static final int PARQUET_TRAILER_BYTES = 8;

  private final PrefetchBufferCache bufferCache;
  private final SchemaAccessHistory accessHistory;
  private final long maxMergeBytes;
  private final Supplier<Optional<ByteBuffer>> localFooterSupplier;

  private GcsItemId itemId;
  private AnalyticsCacheManager cacheManager;
  private long fileSize = -1;
  @Nullable private PrefetchBufferCache.RegisteredStream cacheStream;
  @Nullable private PrefetchScheduler scheduler;
  private boolean footerLookupDone;
  // The bytes this stream scheduled a prefetch for and has not read yet. A read of them that the
  // cache cannot serve is a miss.
  private final RangeSet<Long> expectedCachedRanges = TreeRangeSet.create();
  // The ranges scheduled during the current call. They are expected only once the call ends,
  // because
  // the call removes the bytes it read from expectedCachedRanges, and a column chunk scheduled by a
  // read of its dictionary page still holds those bytes.
  private final List<Range<Long>> newlyScheduledRanges = new ArrayList<>();
  // Set once on the stream thread. Only hasReached and hasPassed may be called off-thread.
  @Nullable private RowGroupPrefetchTracker tracker;
  // Fields below are touched by the next-row-group completion callback, which can run on another
  // thread (together with scheduler, fileSize, and tracker.hasReached/hasPassed, all set once
  // before the callback is registered).
  private final Queue<RowGroupPrefetch> scheduledNextRowGroups = new ConcurrentLinkedQueue<>();
  private volatile boolean closed;
  private volatile boolean trackingFailureLogged;

  /**
   * Creates an optimizer backed by {@code bufferCache} and {@code accessHistory}, merging touching
   * prefetched column chunks up to {@code maxMergeBytes}. Non-positive values disable merging.
   */
  public PredictivePrefetchOptimizer(
      PrefetchBufferCache bufferCache, SchemaAccessHistory accessHistory, long maxMergeBytes) {
    this(bufferCache, accessHistory, maxMergeBytes, Optional::empty);
  }

  /**
   * Creates an optimizer that checks {@code localFooterSupplier} for the current stream's footer
   * before falling back to {@link AnalyticsCacheManager}.
   */
  public PredictivePrefetchOptimizer(
      PrefetchBufferCache bufferCache,
      SchemaAccessHistory accessHistory,
      long maxMergeBytes,
      Supplier<Optional<ByteBuffer>> localFooterSupplier) {
    this.bufferCache = checkNotNull(bufferCache, "bufferCache cannot be null");
    this.accessHistory = checkNotNull(accessHistory, "accessHistory cannot be null");
    this.maxMergeBytes = maxMergeBytes;
    this.localFooterSupplier =
        checkNotNull(localFooterSupplier, "localFooterSupplier cannot be null");
  }

  @Override
  public boolean isApplicable(GcsItemId itemId) {
    checkNotNull(itemId, "itemId cannot be null");
    return itemId
        .getObjectName()
        .map(
            name ->
                name.regionMatches(
                    /* ignoreCase= */ true,
                    name.length() - PARQUET_EXTENSION.length(),
                    PARQUET_EXTENSION,
                    /* ooffset= */ 0,
                    PARQUET_EXTENSION.length()))
        .orElse(false);
  }

  @Override
  public void onOpen(GcsItemId itemId, AnalyticsCacheManager cacheManager) {
    this.itemId = checkNotNull(itemId, "itemId cannot be null");
    this.cacheManager = checkNotNull(cacheManager, "cacheManager cannot be null");
  }

  @Override
  public void onOpen(GcsFileInfo fileInfo, AnalyticsCacheManager cacheManager) {
    checkNotNull(fileInfo, "fileInfo cannot be null");
    this.fileSize = fileInfo.getItemInfo().getSize();
    onOpen(fileInfo.getItemInfo().getItemId(), cacheManager);
  }

  @Override
  public int read(long position, ByteBuffer dst, VectoredSeekableByteChannel source) {
    if (!registerWithCache(source)) {
      return 0;
    }
    expectScheduledNextRowGroups();
    int requestedLength = dst.remaining();
    runBestEffort(
        () -> {
          if (tracker != null) {
            tracker.onBeforeSingleRead(position, requestedLength);
          }
        });
    int servedBytes = cacheStream.serveFromCache(position, dst);
    if (servedBytes > 0) {
      runBestEffort(
          () -> {
            ensureTrackerLoaded(source, readsFileTrailer(position, servedBytes));
            observeSingleRead(position, servedBytes);
          });
    } else if (requestedLength > 0 && expectsCachedByteAt(position)) {
      bufferCache.recordCacheMiss();
    }
    expectNewlyScheduledRanges();
    return servedBytes;
  }

  @Override
  public void afterRead(long position, int bytesRead, VectoredSeekableByteChannel source) {
    if (!registerWithCache(source)) {
      return;
    }
    ensureTrackerLoaded(source, readsFileTrailer(position, bytesRead));
    observeSingleRead(position, bytesRead);
    expectNewlyScheduledRanges();
  }

  @Override
  public List<GcsObjectRange> readVectored(
      List<GcsObjectRange> ranges,
      IntFunction<ByteBuffer> allocate,
      VectoredSeekableByteChannel source) {
    if (!registerWithCache(source)) {
      return ranges;
    }
    expectScheduledNextRowGroups();
    runBestEffort(() -> ensureTrackerLoaded(source, /* readsFileTrailer= */ false));
    // A download that fails later runs the fallback on another thread, so it gets its own copy.
    ImmutableRangeSet<Long> expectedRanges = ImmutableRangeSet.copyOf(expectedCachedRanges);
    List<GcsObjectRange> unservedRanges =
        cacheStream.serveVectoredFromCache(
            ranges,
            allocate,
            failedRange -> fallbackRead(source, failedRange, allocate, expectedRanges));
    if (!expectedRanges.isEmpty()) {
      recordCacheMisses(unservedRanges, expectedRanges);
      stopExpecting(ranges);
    }
    runBestEffort(
        () -> {
          if (tracker != null) {
            tracker
                .onVectoredRead(ranges)
                .ifPresent(next -> scheduleOnceRead(ranges, next, source));
          }
        });
    expectNewlyScheduledRanges();
    return unservedRanges;
  }

  @Override
  public void onClose() {
    closed = true;
    // The cache stream is released first, so a failure in the tracker cannot leak it.
    if (scheduler != null) {
      scheduler.close();
    }
    if (tracker != null) {
      tracker.onClose();
    }
  }

  /**
   * Runs a step that only tracks the read or schedules prefetches, so its failure must not fail the
   * read. Logs the first failure only, so a failure on every read does not flood the log.
   */
  private void runBestEffort(Runnable step) {
    try {
      step.run();
    } catch (RuntimeException e) {
      if (!trackingFailureLogged) {
        trackingFailureLogged = true;
        LOG.warn("Prefetch tracking failed; the read is not affected", e);
      }
    }
  }

  /**
   * Loads the layout from the stream-local footer buffer first, falling back to the shared footer
   * cache only when the resolved {@link GcsItemId} carries a positive content generation.
   * Two-stream and positional-footer predictive prefetch require a positive {@code
   * contentGeneration} on the opened {@link GcsItemId}; streams opened without one keep prefetching
   * single-stream local and do not record filter outcomes in {@link SchemaAccessHistory}. The
   * lookup runs after each single-buffer read and on each vectored read. It stops when the footer
   * is found, or after the first single-buffer read of the file trailer, whether or not a footer
   * was available by then: every Parquet reader reads the trailer, and the footer optimizer loads
   * the footer no later than on that read. A vectored read does not go through the footer
   * optimizer, so it never stops the lookup.
   */
  private void ensureTrackerLoaded(VectoredSeekableByteChannel source, boolean readsFileTrailer) {
    if (footerLookupDone) {
      return;
    }
    GcsItemId resolvedItemId = resolveItemId(source);
    Optional<ByteBuffer> footer = localFooterSupplier.get();
    if (!footer.isPresent() && GcsFooterOptimizer.hasPinnedGeneration(resolvedItemId)) {
      footer = cacheManager.getFooter(resolvedItemId);
    }
    if (!footer.isPresent()) {
      footerLookupDone = readsFileTrailer;
      return;
    }
    footerLookupDone = true;
    ByteBuffer cachedFooter = footer.get();
    if (fileSize < cachedFooter.remaining()) {
      return;
    }
    Optional<ParquetFileLayout> layout = ParquetFooterParser.parse(cachedFooter, fileSize);
    if (layout.isPresent()) {
      tracker =
          new RowGroupPrefetchTracker(
              layout.get(),
              resolvedItemId,
              accessHistory,
              cacheStream::isCovered,
              ranges -> scheduleRanges(source, ranges),
              this::discardRangesStartingIn,
              GcsFooterOptimizer.hasPinnedGeneration(this.itemId));
    }
  }

  /**
   * Registers this stream with the buffer cache once the object size is known. A stream that knows
   * which generation it reads shares ranges with the other streams on that generation. Any other
   * stream keeps its ranges to itself, so it never reads bytes of another generation. A channel
   * learns the generation together with the size or not at all, so the choice holds for the rest of
   * the stream.
   */
  private boolean registerWithCache(VectoredSeekableByteChannel source) {
    if (cacheStream != null) {
      return true;
    }
    if (resolveFileSize(source) < 0) {
      return false;
    }
    GcsItemId resolvedItemId = resolveItemId(source);
    cacheStream =
        GcsFooterOptimizer.hasPinnedGeneration(resolvedItemId)
            ? bufferCache.registerStream(resolvedItemId)
            : bufferCache.registerPrivateStream();
    scheduler = new PrefetchScheduler(cacheStream, bufferCache.getMaxSizeBytes(), maxMergeBytes);
    return true;
  }

  /** Returns the id that names the generation this stream reads, or the opened id if unknown. */
  private GcsItemId resolveItemId(VectoredSeekableByteChannel source) {
    GcsItemInfo itemInfo = source.getItemInfo();
    if (itemInfo != null && GcsFooterOptimizer.hasPinnedGeneration(itemInfo.getItemId())) {
      return itemInfo.getItemId();
    }
    return itemId;
  }

  private long resolveFileSize(VectoredSeekableByteChannel source) {
    if (fileSize < 0) {
      GcsItemInfo itemInfo = source.getItemInfo();
      if (itemInfo != null && itemInfo.getSize() >= 0) {
        fileSize = itemInfo.getSize();
      }
    }
    return fileSize;
  }

  private boolean readsFileTrailer(long position, int length) {
    return LongMath.saturatedAdd(position, length) > fileSize - PARQUET_TRAILER_BYTES;
  }

  private void observeSingleRead(long position, int length) {
    if (!expectedCachedRanges.isEmpty()) {
      expectedCachedRanges.remove(
          Range.closedOpen(position, LongMath.saturatedAdd(position, length)));
    }
    if (tracker == null) {
      return;
    }
    tracker.onSingleRead(position, length);
  }

  private boolean scheduleRanges(
      VectoredSeekableByteChannel source, ImmutableList<Range<Long>> ranges) {
    ImmutableList<Range<Long>> scheduled = scheduler.schedule(source, ranges, fileSize);
    newlyScheduledRanges.addAll(scheduled);
    return !scheduled.isEmpty();
  }

  /**
   * Schedules {@code next} once every range of {@code foregroundReads} is read. Nothing is
   * scheduled if a read fails, or if the stream has closed or reached that row group by then.
   */
  private void scheduleOnceRead(
      List<GcsObjectRange> foregroundReads,
      RowGroupPrefetch next,
      VectoredSeekableByteChannel source) {
    CompletableFuture<?>[] reads =
        foregroundReads.stream()
            .map(GcsObjectRange::getByteBufferFuture)
            .toArray(CompletableFuture<?>[]::new);
    CompletableFuture<Void> unused =
        CompletableFuture.allOf(reads)
            .thenRun(
                () -> {
                  try {
                    runBestEffort(() -> scheduleUnlessReached(next, source));
                  } catch (Error e) {
                    LOG.error("Unexpected error while scheduling next-row-group prefetch", e);
                    throw e;
                  }
                });
  }

  /**
   * Runs when the foreground vectored read finishes, either on the thread completing its last range
   * or inline on the stream thread when every range was already downloaded in the cache.
   */
  private void scheduleUnlessReached(RowGroupPrefetch next, VectoredSeekableByteChannel source) {
    ParquetRowGroup rowGroup = next.getRowGroup();
    if (closed || tracker.hasReached(rowGroup.getIndex())) {
      return;
    }
    ImmutableList<Range<Long>> scheduled = scheduler.schedule(source, next.getRanges(), fileSize);
    if (closed || scheduled.isEmpty()) {
      return;
    }
    // The stream thread may have discarded this row group before its ranges were in the cache.
    if (tracker.hasPassed(rowGroup.getIndex())) {
      scheduler.discardRangesStartingIn(rowGroup.getStartOffset(), rowGroup.getEndOffset());
      return;
    }
    scheduledNextRowGroups.add(RowGroupPrefetch.create(rowGroup, scheduled));
  }

  private void discardRangesStartingIn(long startOffset, long endOffset) {
    // Ranges scheduled earlier in this call must not be expected again after the discard.
    expectNewlyScheduledRanges();
    scheduler.discardRangesStartingIn(startOffset, endOffset);
    expectedCachedRanges.remove(Range.closedOpen(startOffset, endOffset));
  }

  private void expectNewlyScheduledRanges() {
    expectedCachedRanges.addAll(newlyScheduledRanges);
    newlyScheduledRanges.clear();
  }

  private void expectScheduledNextRowGroups() {
    RowGroupPrefetch scheduled = scheduledNextRowGroups.poll();
    while (scheduled != null) {
      if (!tracker.hasReached(scheduled.getRowGroup().getIndex())) {
        expectedCachedRanges.addAll(scheduled.getRanges());
      }
      scheduled = scheduledNextRowGroups.poll();
    }
  }

  private boolean expectsCachedByteAt(long position) {
    return !expectedCachedRanges.isEmpty() && expectedCachedRanges.contains(position);
  }

  private void recordCacheMisses(
      List<GcsObjectRange> unservedRanges, RangeSet<Long> expectedRanges) {
    for (int i = 0; i < unservedRanges.size(); i++) {
      if (isExpectedInCache(unservedRanges.get(i), expectedRanges)) {
        bufferCache.recordCacheMiss();
      }
    }
  }

  /** The cache serves a vectored range only when it holds all of it. */
  private static boolean isExpectedInCache(GcsObjectRange range, RangeSet<Long> expectedRanges) {
    return range.getLength() > 0 && expectedRanges.encloses(byteRangeOf(range));
  }

  /** A range that was read once is not expected again: the cache drops bytes once they are read. */
  private void stopExpecting(List<GcsObjectRange> readRanges) {
    for (int i = 0; i < readRanges.size(); i++) {
      if (readRanges.get(i).getLength() > 0) {
        expectedCachedRanges.remove(byteRangeOf(readRanges.get(i)));
      }
    }
  }

  private static Range<Long> byteRangeOf(GcsObjectRange range) {
    return Range.closedOpen(
        range.getOffset(), LongMath.saturatedAdd(range.getOffset(), range.getLength()));
  }

  private void fallbackRead(
      VectoredSeekableByteChannel source,
      GcsObjectRange failedRange,
      IntFunction<ByteBuffer> allocate,
      RangeSet<Long> expectedRanges) {
    if (isExpectedInCache(failedRange, expectedRanges)) {
      bufferCache.recordCacheMiss();
    }
    try {
      source.readVectored(ImmutableList.of(failedRange), allocate);
    } catch (IOException e) {
      failedRange.getByteBufferFuture().completeExceptionally(e);
    }
  }
}
