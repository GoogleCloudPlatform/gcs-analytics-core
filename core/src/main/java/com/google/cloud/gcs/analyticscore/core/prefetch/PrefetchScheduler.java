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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.collect.ImmutableList.toImmutableList;

import com.google.cloud.gcs.analyticscore.client.GcsObjectRange;
import com.google.cloud.gcs.analyticscore.client.PrefetchBufferCache;
import com.google.cloud.gcs.analyticscore.client.VectoredSeekableByteChannel;
import com.google.common.collect.DiscreteDomain;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Range;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Schedules and cancels speculative range requests for a single open stream against {@link
 * PrefetchBufferCache}.
 *
 * <p>A requested range is skipped when one range in {@link PrefetchBufferCache}, cached or in
 * flight, covers all of it. Any other range is fetched whole, even when the cache already holds
 * some of its bytes. The cache drops a range once all of it has been read, so a column chunk
 * fetched next to its cached dictionary page is still served after the dictionary page is read.
 *
 * <p>This class is thread-safe.
 */
final class PrefetchScheduler implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(PrefetchScheduler.class);

  /**
   * The longest range that one request fetches into one buffer. Some JVMs reserve header words in
   * every array, so this is the largest array length that all of them can allocate.
   */
  private static final long MAX_RANGE_BYTES = Integer.MAX_VALUE - 8;

  private static final Comparator<Range<Long>> BY_START_THEN_LONGEST_FIRST =
      Comparator.<Range<Long>, Long>comparing(Range::lowerEndpoint)
          .thenComparing(Range::upperEndpoint, Comparator.reverseOrder());

  private final PrefetchBufferCache.RegisteredStream registeredStream;
  private final long maxRangeBytes;
  private final long maxMergeBytes;
  // The fetches that no reader waits on yet. Futures compare by identity, so two fetches of the
  // same bytes are two entries.
  private final ConcurrentHashMap.KeySetView<GcsObjectRange, Boolean> cancellableFetches =
      ConcurrentHashMap.newKeySet();

  /**
   * @param registeredStream the stream's handle on the cache, which {@link #close()} closes
   * @param cacheMaxSizeBytes the byte limit of the cache; a longer range is never fetched
   * @param maxMergeBytes the longest range that touching ranges are joined into; a single range
   *     longer than this is still fetched whole when it fits in the cache
   */
  PrefetchScheduler(
      PrefetchBufferCache.RegisteredStream registeredStream,
      long cacheMaxSizeBytes,
      long maxMergeBytes) {
    this.registeredStream = checkNotNull(registeredStream, "registeredStream cannot be null");
    this.maxRangeBytes = Math.min(MAX_RANGE_BYTES, cacheMaxSizeBytes);
    this.maxMergeBytes = Math.min(maxMergeBytes, maxRangeBytes);
  }

  /**
   * Schedules speculative reads for the bytes of the given ranges that lie inside the file.
   *
   * <p>A range is skipped when one cached range already covers it, or when it is longer than the
   * cache's byte limit (or {@code MAX_RANGE_BYTES}). Touching ranges are fetched as one range while
   * the joined range stays within {@code maxMergeBytes}.
   *
   * @param byteRanges byte ranges of the object, in any order
   * @param fileSize the size of the object; bytes outside {@code [0, fileSize)} are not fetched
   * @return the in-file ranges that are cached or being fetched when this method returns. A range
   *     that was too long, or whose fetch the cache did not store, is left out. Empty if {@code
   *     source} threw. A fetch that fails after this method returns is not reported here: the cache
   *     drops its range, and a read of those bytes goes to the object.
   * @throws NullPointerException if {@code source} or {@code byteRanges} is null
   * @throws IllegalArgumentException if {@code fileSize} is negative
   */
  ImmutableList<Range<Long>> schedule(
      VectoredSeekableByteChannel source, Collection<Range<Long>> byteRanges, long fileSize) {
    checkNotNull(source, "source cannot be null");
    checkNotNull(byteRanges, "byteRanges cannot be null");
    checkArgument(fileSize >= 0, "fileSize must not be negative: %s", fileSize);
    Range<Long> file = Range.closedOpen(0L, fileSize);
    List<Range<Long>> cachedRanges = new ArrayList<>(byteRanges.size());
    List<Range<Long>> uncachedRanges = new ArrayList<>(byteRanges.size());
    for (Range<Long> range : byteRanges) {
      if (!range.isConnected(file)) {
        continue;
      }
      Range<Long> rangeInFile = range.intersection(file).canonical(DiscreteDomain.longs());
      if (rangeInFile.isEmpty() || lengthOf(rangeInFile) > maxRangeBytes) {
        continue;
      }
      if (isCovered(rangeInFile)) {
        cachedRanges.add(rangeInFile);
      } else {
        uncachedRanges.add(rangeInFile);
      }
    }
    // A cache reader waits on a registered range without a timeout, so every registered range must
    // complete, even when scheduling fails part way. Every fetch is created before any of them is
    // registered, so a failure can fail all of them.
    ImmutableList<GcsObjectRange> fetches = newFetches(joinTouching(uncachedRanges));
    List<GcsObjectRange> registeredFetches = submitFetches(source, fetches);
    if (registeredFetches == null) {
      return ImmutableList.of();
    }
    for (GcsObjectRange fetch : registeredFetches) {
      cachedRanges.add(Range.closedOpen(fetch.getOffset(), fetch.getOffset() + fetch.getLength()));
    }
    return ImmutableList.copyOf(cachedRanges);
  }

  @Nullable
  private List<GcsObjectRange> submitFetches(
      VectoredSeekableByteChannel source, List<GcsObjectRange> fetches) {
    AtomicBoolean submitted = new AtomicBoolean();
    List<GcsObjectRange> registeredFetches = new ArrayList<>(fetches.size());
    List<AtomicBoolean> promotionFlags = new ArrayList<>(fetches.size());
    try {
      for (GcsObjectRange fetch : fetches) {
        AtomicBoolean promoted = new AtomicBoolean();
        if (register(source, fetch, promoted, submitted)) {
          registeredFetches.add(fetch);
          promotionFlags.add(promoted);
        }
      }
      if (!registeredFetches.isEmpty()) {
        source.prefetchVectored(registeredFetches, ByteBuffer::allocate);
      }
    } catch (IOException | RuntimeException e) {
      failIncompleteRanges(fetches, e);
      return null;
    } catch (Error e) {
      failIncompleteRanges(fetches, e);
      throw e;
    }
    if (!registeredFetches.isEmpty()) {
      submitted.set(true);
      promoteEarlyWaiters(source, registeredFetches, promotionFlags);
    }
    return registeredFetches;
  }

  /**
   * Joins touching or overlapping ranges while the joined range stays within {@code maxMergeBytes},
   * and drops a range that lies inside the range before it.
   */
  private ImmutableList<Range<Long>> joinTouching(List<Range<Long>> ranges) {
    ranges.sort(BY_START_THEN_LONGEST_FIRST);
    ImmutableList.Builder<Range<Long>> joinedRanges = ImmutableList.builder();
    Range<Long> current = null;
    for (Range<Long> next : ranges) {
      if (current == null) {
        current = next;
      } else if (current.encloses(next)) {
        continue;
      } else if (current.isConnected(next) && lengthOf(current.span(next)) <= maxMergeBytes) {
        current = current.span(next);
      } else {
        joinedRanges.add(current);
        current = next;
      }
    }
    if (current != null) {
      joinedRanges.add(current);
    }
    return joinedRanges.build();
  }

  private static ImmutableList<GcsObjectRange> newFetches(List<Range<Long>> ranges) {
    return ranges.stream()
        .map(
            range ->
                GcsObjectRange.builder()
                    .setOffset(range.lowerEndpoint())
                    .setLength(Math.toIntExact(lengthOf(range)))
                    .setByteBufferFuture(new CompletableFuture<>())
                    .build())
        .collect(toImmutableList());
  }

  /** Offers the fetch to the cache and returns whether the cache stored its range. */
  private boolean register(
      VectoredSeekableByteChannel source,
      GcsObjectRange fetch,
      AtomicBoolean promoted,
      AtomicBoolean submitted) {
    CompletableFuture<ByteBuffer> fetchFuture = fetch.getByteBufferFuture();
    // Clear the channel reference once promotion or completion happens so shared cache entries do
    // not keep closed channels in memory.
    AtomicReference<VectoredSeekableByteChannel> sourceRef = new AtomicReference<>(source);
    Runnable stopTracking = () -> cancellableFetches.remove(fetch);
    // The fetch is tracked before the cache can hand the range to a reader. A reader that starts
    // waiting on the fetch stops cancellation tracking and promotes the background read.
    Runnable onReaderWait =
        () -> {
          stopTracking.run();
          if (promoted.compareAndSet(false, true)) {
            VectoredSeekableByteChannel channel = sourceRef.getAndSet(null);
            if (submitted.get() && channel != null) {
              promoteBestEffort(channel, fetch);
            }
          }
        };
    cancellableFetches.add(fetch);
    CompletableFuture<ByteBuffer> unused =
        fetchFuture.whenComplete(
            (data, error) -> {
              stopTracking.run();
              sourceRef.set(null);
            });
    boolean stored =
        registeredStream.registerRange(
            fetch.getOffset(), fetch.getLength(), fetchFuture, onReaderWait);
    if (!stored) {
      stopTracking.run();
      sourceRef.set(null);
    }
    return stored;
  }

  private static void promoteEarlyWaiters(
      VectoredSeekableByteChannel source,
      List<GcsObjectRange> registeredFetches,
      List<AtomicBoolean> promotionFlags) {
    for (int i = 0; i < registeredFetches.size(); i++) {
      if (promotionFlags.get(i).get()) {
        promoteBestEffort(source, registeredFetches.get(i));
      }
    }
  }

  private static void promoteBestEffort(VectoredSeekableByteChannel source, GcsObjectRange fetch) {
    try {
      source.promotePrefetch(fetch);
    } catch (RuntimeException e) {
      LOG.debug("Failed to promote prefetched range; continuing without promotion", e);
    }
  }

  private static void failIncompleteRanges(List<GcsObjectRange> ranges, Throwable failure) {
    for (GcsObjectRange range : ranges) {
      range.getByteBufferFuture().completeExceptionally(failure);
    }
  }

  private boolean isCovered(Range<Long> range) {
    return registeredStream.isCovered(range.lowerEndpoint(), (int) lengthOf(range));
  }

  private static long lengthOf(Range<Long> range) {
    return range.upperEndpoint() - range.lowerEndpoint();
  }

  /**
   * Cancels every outstanding speculative request that no reader waits on, which removes its range
   * from the cache. A download that has already started still runs to its end, and its bytes are
   * dropped.
   */
  void cancelAll() {
    cancellableFetches.forEach(this::cancelUnlessReaderWaits);
  }

  /**
   * Drops the ranges this scheduler fetched that start inside {@code [startOffset, endOffset)}.
   * Requests that no reader waits on are cancelled, and cached bytes are evicted.
   */
  void discardRangesStartingIn(long startOffset, long endOffset) {
    checkArgument(startOffset >= 0, "startOffset %s must be non-negative", startOffset);
    checkArgument(
        endOffset >= startOffset,
        "endOffset %s must be at least startOffset %s",
        endOffset,
        startOffset);
    if (startOffset == endOffset) {
      return;
    }
    for (GcsObjectRange fetch : cancellableFetches) {
      long offset = fetch.getOffset();
      if (offset >= startOffset && offset < endOffset) {
        cancelUnlessReaderWaits(fetch);
      }
    }
    registeredStream.evictRangesStartingIn(startOffset, endOffset);
  }

  private void cancelUnlessReaderWaits(GcsObjectRange fetch) {
    // Only the thread that removes the fetch cancels it; a reader promoting it after removal
    // sees a cancelled future and falls back to reading from the object.
    if (cancellableFetches.remove(fetch)) {
      fetch.getByteBufferFuture().cancel(/* mayInterruptIfRunning= */ false);
    }
  }

  @Override
  public void close() {
    // The stream closes first, so a schedule() call that runs at the same time cannot register a
    // range after the cancel.
    registeredStream.close();
    cancelAll();
  }
}
