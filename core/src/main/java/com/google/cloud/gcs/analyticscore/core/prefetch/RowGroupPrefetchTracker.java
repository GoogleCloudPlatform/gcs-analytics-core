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

import com.google.cloud.gcs.analyticscore.client.GcsItemId;
import com.google.cloud.gcs.analyticscore.client.GcsObjectRange;
import com.google.cloud.gcs.analyticscore.client.SchemaAccessHistory;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import com.google.common.math.LongMath;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import javax.annotation.Nullable;

/**
 * Tracks reads on a single Parquet stream, records touched columns and the file's filter outcome in
 * {@link SchemaAccessHistory}, and schedules speculative ranges on footer, dictionary and data
 * reads.
 *
 * <p>A column is recorded as a dictionary column when a read takes bytes of its dictionary page
 * only, and the next read does not go on into the rest of that column chunk. A reader that filters
 * on a dictionary reads it that way: it reads the dictionary page, then closes the stream, moves to
 * bytes outside the chunk, or reads the chunk again from its start. A reader that reads the chunk
 * front to back goes on from the dictionary page to later bytes of the chunk, in the same read or
 * in the next one.
 *
 * <p>During an upfront dictionary sweep across multiple row groups (as in parquet-mr and Iceberg),
 * data prefetching is capped to one pending row group ahead of the highest data-read row group so
 * unverified row groups do not flood the shared cache. The sweep therefore prefetches the data of
 * only the first row group it checks. The first data read of each row group then prefetches the
 * next row group whose dictionary was read (when the dictionary gate is open), and discards this
 * stream's prefetches between the lowest row group it read and the current row group, dictionary
 * pages included. Earlier untouched row groups stay cached for other splits sharing the file. The
 * tracker does not see whether a dictionary matched, so the next row group may still be one that
 * the filter rejected.
 *
 * <p>The first single-buffer read that reaches the footer counts as a footer read, even if it also
 * holds data pages. Some readers fetch a fixed-size tail of the file to get the footer, and that
 * does not show which columns they need.
 *
 * <p>A reader may open one stream for the footer and another for the data of the same file. Both
 * two-stream footer sharing and filter-outcome tracking in {@link SchemaAccessHistory} require a
 * positive {@code contentGeneration} on the opened stream: the footer-only stream records a footer
 * rejection, and the data stream replaces it on its first data read. Until then the file counts as
 * rejected, so many footer-only streams at the same time can still close the footer gate for a
 * while. Streams opened without a positive {@code contentGeneration} do not record filter outcomes
 * in {@link SchemaAccessHistory}, so they neither close nor reopen either gate.
 */
final class RowGroupPrefetchTracker {

  /**
   * Checks whether a single cached or in-flight range already covers {@code [offset, offset +
   * length)}.
   */
  @FunctionalInterface
  interface RangeCoverageChecker {
    boolean isCovered(long offset, int length);
  }

  /** Schedules speculative byte ranges and returns whether at least one range is now cached. */
  @FunctionalInterface
  interface RangeScheduler {
    boolean schedule(ImmutableList<Range<Long>> ranges);
  }

  /** Discards the prefetched ranges that start inside {@code [startOffset, endOffset)}. */
  @FunctionalInterface
  interface RangeDiscarder {
    void discard(long startOffset, long endOffset);
  }

  private static final Comparator<GcsObjectRange> BY_OFFSET =
      Comparator.comparingLong(GcsObjectRange::getOffset);

  private final ParquetFileLayout layout;
  private final GcsItemId itemId;
  private final SchemaAccessHistory accessHistory;
  private final RangeCoverageChecker rangeCoverageChecker;
  private final RangeScheduler rangeScheduler;
  private final RangeDiscarder rangeDiscarder;
  private final boolean recordOutcomes;
  private final RowGroupReadState readState = new RowGroupReadState();
  private final Set<Integer> attemptedRowGroups = new HashSet<>();
  // Row groups that already have a confirmed prefetch (single-buffer path) or are claimed for
  // deferred prefetching after a vectored read finishes (even if that read fails or is refused).
  private final Set<Integer> claimedRowGroups = new HashSet<>();
  private ImmutableSet<String> attemptedDictionaryColumns = ImmutableSet.of();
  private boolean footerPrefetchEvaluated;
  private boolean outcomeRecorded;
  @Nullable private Range<Long> lastObservedDataPageRange;
  // The chunk whose dictionary page held all of the last read, its row group, and where that read
  // ended.
  @Nullable private ParquetColumnChunk pendingDictionaryChunk;
  private int pendingDictionaryRowGroupIndex = -1;
  private long pendingDictionaryReadEnd;

  RowGroupPrefetchTracker(
      ParquetFileLayout layout,
      GcsItemId itemId,
      SchemaAccessHistory accessHistory,
      RangeCoverageChecker rangeCoverageChecker,
      RangeScheduler rangeScheduler,
      RangeDiscarder rangeDiscarder) {
    this(
        layout,
        itemId,
        accessHistory,
        rangeCoverageChecker,
        rangeScheduler,
        rangeDiscarder,
        /* recordOutcomes= */ true);
  }

  RowGroupPrefetchTracker(
      ParquetFileLayout layout,
      GcsItemId itemId,
      SchemaAccessHistory accessHistory,
      RangeCoverageChecker rangeCoverageChecker,
      RangeScheduler rangeScheduler,
      RangeDiscarder rangeDiscarder,
      boolean recordOutcomes) {
    this.layout = checkNotNull(layout, "layout cannot be null");
    this.itemId = checkNotNull(itemId, "itemId cannot be null");
    this.accessHistory = checkNotNull(accessHistory, "accessHistory cannot be null");
    this.rangeCoverageChecker =
        checkNotNull(rangeCoverageChecker, "rangeCoverageChecker cannot be null");
    this.rangeScheduler = checkNotNull(rangeScheduler, "rangeScheduler cannot be null");
    this.rangeDiscarder = checkNotNull(rangeDiscarder, "rangeDiscarder cannot be null");
    this.recordOutcomes = recordOutcomes;
  }

  /**
   * Inspects a single-buffer read at {@code [position, position + length)} before waiting on its
   * bytes. When the read targets a known dictionary page that is already covered in the cache
   * (possibly still downloading), schedules triggered speculative ranges immediately so they
   * overlap with the dictionary read. Uncached dictionary reads defer triggering to {@link
   * #onSingleRead} once the page ends, so a newly scheduled column chunk cannot intercept later
   * slices of that dictionary page.
   */
  void onBeforeSingleRead(long position, int length) {
    if (length <= 0 || isWithinLastDataPageRange(position, length)) {
      return;
    }
    Set<String> knownDictionaryColumns =
        accessHistory.getDictionaryColumns(layout.getSchemaFingerprint());
    if (knownDictionaryColumns.isEmpty()) {
      return;
    }
    Optional<ParquetRowGroup> maybeRowGroup = layout.findRowGroupAt(position);
    if (!maybeRowGroup.isPresent()) {
      return;
    }
    ParquetRowGroup rowGroup = maybeRowGroup.get();
    long endOffset = LongMath.saturatedAdd(position, length);
    Optional<ParquetColumnChunk> knownChunk =
        findKnownDictionaryChunk(rowGroup, position, endOffset, knownDictionaryColumns);
    if (!knownChunk.isPresent() || !rangeCoverageChecker.isCovered(position, length)) {
      return;
    }
    // The read can still fail, so it is recorded only after its bytes were read.
    prefetchAfterDictionaryRead(
        rowGroup.getIndex(),
        knownDictionaryColumns,
        /* columnsBeingRead= */ ImmutableSet.of(knownChunk.get().getColumnPath()));
  }

  /**
   * Observes a completed single-buffer read and schedules any prefetches it triggers.
   *
   * <p>Unlike {@link #onVectoredRead}, advancing to a new row group schedules the next row group
   * synchronously on the first data read. It therefore competes with the rest of the current row
   * group's reads, does not retry after a cache refusal, and on a cold schema prefetches only the
   * data columns observed so far.
   */
  void onSingleRead(long position, int length) {
    if (isWithinLastDataPageRange(position, length)) {
      return;
    }
    long endOffset = LongMath.saturatedAdd(position, length);
    if (!footerPrefetchEvaluated && endOffset > layout.getFooterStartOffset()) {
      evaluateFooterTrigger();
      return;
    }
    int previousDataReadIndex = readState.getHighestDataReadIndex();
    ImmutableList<ParquetRowGroup> rowGroups = observeRange(position, endOffset);
    if (rowGroups.isEmpty()) {
      return;
    }
    ParquetRowGroup firstRowGroup = rowGroups.get(0);
    if (rowGroups.size() == 1) {
      triggerForKnownDictionaryReadAtPageEnd(firstRowGroup, position, endOffset);
    }
    lastObservedDataPageRange = firstRowGroup.findDataPageRangeAt(position).orElse(null);
    int currentDataReadIndex = readState.getHighestDataReadIndex();
    if (currentDataReadIndex != previousDataReadIndex) {
      discardPassedRowGroups(currentDataReadIndex);
      nextRowGroupToPrefetch(currentDataReadIndex).ifPresent(this::prefetchRowGroup);
    }
  }

  /**
   * Records the columns touched by a vectored read and fires any dictionary-only triggers.
   *
   * @return the data ranges of the next row group, which the caller schedules once the vectored
   *     read has finished, so they do not compete with it. The row group counts as claimed from now
   *     on, even if that read fails or the cache refuses it. Empty if there is nothing to prefetch.
   */
  Optional<RowGroupPrefetch> onVectoredRead(List<GcsObjectRange> ranges) {
    int previousDataReadIndex = readState.getHighestDataReadIndex();
    List<GcsObjectRange> rangesInByteOrder = nonEmptyRangesInByteOrder(ranges);
    for (GcsObjectRange range : rangesInByteOrder) {
      ImmutableList<ParquetRowGroup> unused = observeRange(range.getOffset(), endOffsetOf(range));
    }
    int currentDataReadIndex = readState.getHighestDataReadIndex();
    boolean dataReadAdvanced = currentDataReadIndex != previousDataReadIndex;
    if (dataReadAdvanced) {
      discardPassedRowGroups(currentDataReadIndex);
    }
    triggerForKnownDictionaryReads(
        rangesInByteOrder, currentDataReadIndex, /* allowDataPrefetch= */ !dataReadAdvanced);
    if (!dataReadAdvanced) {
      return Optional.empty();
    }
    OptionalInt nextRowGroup = nextRowGroupToPrefetch(currentDataReadIndex);
    if (!nextRowGroup.isPresent()) {
      return Optional.empty();
    }
    int nextIndex = nextRowGroup.getAsInt();
    ImmutableList<Range<Long>> nextRanges = learnedDataRanges(nextIndex);
    if (nextRanges.isEmpty()) {
      return Optional.empty();
    }
    attemptedRowGroups.add(nextIndex);
    claimedRowGroups.add(nextIndex);
    return Optional.of(RowGroupPrefetch.create(layout.getRowGroups().get(nextIndex), nextRanges));
  }

  private void triggerForKnownDictionaryReads(
      List<GcsObjectRange> rangesInByteOrder, int highestDataReadIndex, boolean allowDataPrefetch) {
    Set<String> knownDictionaryColumns =
        accessHistory.getDictionaryColumns(layout.getSchemaFingerprint());
    if (knownDictionaryColumns.isEmpty()) {
      return;
    }
    // Every dictionary read of the call is recorded before any prefetch is scheduled, so a page
    // that this call already reads is not prefetched.
    Set<Integer> triggeredRowGroups = new LinkedHashSet<>();
    for (GcsObjectRange range : rangesInByteOrder) {
      Optional<ParquetRowGroup> rowGroup = layout.findRowGroupAt(range.getOffset());
      if (!rowGroup.isPresent()) {
        continue;
      }
      Optional<ParquetColumnChunk> knownChunk =
          findKnownDictionaryChunk(
              rowGroup.get(), range.getOffset(), endOffsetOf(range), knownDictionaryColumns);
      if (knownChunk.isPresent()) {
        int rowGroupIndex = rowGroup.get().getIndex();
        readState.recordDictionaryRead(rowGroupIndex, knownChunk.get().getColumnPath());
        if (rowGroupIndex > highestDataReadIndex
            && readsToDictionaryPageEnd(endOffsetOf(range), knownChunk.get())) {
          triggeredRowGroups.add(rowGroupIndex);
        }
      }
    }
    for (int rowGroupIndex : triggeredRowGroups) {
      if (allowDataPrefetch) {
        prefetchAfterDictionaryRead(
            rowGroupIndex, knownDictionaryColumns, /* columnsBeingRead= */ ImmutableSet.of());
      } else {
        speculateDictionaryPagesFrom(
            rowGroupIndex, knownDictionaryColumns, /* columnsBeingRead= */ ImmutableSet.of());
      }
    }
  }

  /**
   * Returns whether the reader has read data of this row group or a later one. Safe to call from
   * any thread.
   */
  boolean hasReached(int rowGroupIndex) {
    return readState.getHighestDataReadIndex() >= rowGroupIndex;
  }

  /** Returns whether the reader has read data of a later row group. Safe on any thread. */
  boolean hasPassed(int rowGroupIndex) {
    return readState.getHighestDataReadIndex() > rowGroupIndex;
  }

  private void discardPassedRowGroups(int currentIndex) {
    int lowestTouchedIndex = readState.getLowestTouchedIndex();
    if (lowestTouchedIndex < 0 || lowestTouchedIndex >= currentIndex) {
      return;
    }
    long startOffset = layout.getRowGroups().get(lowestTouchedIndex).getStartOffset();
    long endOffset = layout.getRowGroups().get(currentIndex).getStartOffset();
    rangeDiscarder.discard(startOffset, endOffset);
  }

  private OptionalInt nextRowGroupToPrefetch(int currentIndex) {
    if (!accessHistory.shouldSpeculateOnDictionary(layout.getSchemaFingerprint())) {
      return OptionalInt.empty();
    }
    OptionalInt nextIndex = readState.findNextRowGroupWithDictionaryRead(currentIndex);
    boolean alreadyClaimed =
        nextIndex.isPresent() && claimedRowGroups.contains(nextIndex.getAsInt());
    return alreadyClaimed ? OptionalInt.empty() : nextIndex;
  }

  private static List<GcsObjectRange> nonEmptyRangesInByteOrder(List<GcsObjectRange> ranges) {
    List<GcsObjectRange> nonEmptyRanges = new ArrayList<>(ranges.size());
    for (GcsObjectRange range : ranges) {
      if (range.getLength() > 0) {
        nonEmptyRanges.add(range);
      }
    }
    nonEmptyRanges.sort(BY_OFFSET);
    return nonEmptyRanges;
  }

  private static long endOffsetOf(GcsObjectRange range) {
    return LongMath.saturatedAdd(range.getOffset(), range.getLength());
  }

  /**
   * Confirms any pending dictionary page read and records a rejection outcome if a non-empty file
   * closed without reading any data page.
   */
  void onClose() {
    if (pendingDictionaryChunk != null) {
      recordPendingDictionaryColumn();
    }
    if (layout.getRowGroups().isEmpty()) {
      return;
    }
    if (readState.hasDictionaryReads()) {
      recordOutcomeOnce(SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);
    } else {
      recordOutcomeOnce(SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
    }
  }

  /** Records what the read touched and returns the row groups it overlaps. */
  private ImmutableList<ParquetRowGroup> observeRange(long startOffset, long endOffset) {
    resolvePendingDictionaryRead(startOffset);
    ImmutableList<ParquetRowGroup> rowGroups = layout.findRowGroupsInRange(startOffset, endOffset);
    for (ParquetRowGroup rowGroup : rowGroups) {
      footerPrefetchEvaluated = true;
      recordDataColumns(rowGroup, startOffset, endOffset);
      holdDictionaryPageRead(rowGroup, startOffset, endOffset);
    }
    return rowGroups;
  }

  private void recordDataColumns(ParquetRowGroup rowGroup, long startOffset, long endOffset) {
    Set<String> touchedDataColumns = rowGroup.findDataColumnsInRange(startOffset, endOffset);
    if (touchedDataColumns.isEmpty()) {
      return;
    }
    for (String columnPath : touchedDataColumns) {
      accessHistory.recordDataAccess(layout.getSchemaFingerprint(), columnPath);
    }
    recordOutcomeOnce(SchemaAccessHistory.FileFilterOutcome.SURVIVED);
    readState.recordDataRead(rowGroup.getIndex());
  }

  private void holdDictionaryPageRead(ParquetRowGroup rowGroup, long startOffset, long endOffset) {
    Optional<ParquetColumnChunk> dictionaryChunk =
        rowGroup.findChunkWithDictionaryPageEnclosing(startOffset, endOffset);
    if (dictionaryChunk.isPresent()) {
      pendingDictionaryChunk = dictionaryChunk.get();
      pendingDictionaryRowGroupIndex = rowGroup.getIndex();
      pendingDictionaryReadEnd = endOffset;
      // The next read must be observed to settle the pending read, so it cannot be skipped.
      lastObservedDataPageRange = null;
    }
  }

  private void resolvePendingDictionaryRead(long nextReadStart) {
    if (pendingDictionaryChunk == null) {
      return;
    }
    boolean readsOnIntoChunk =
        nextReadStart >= pendingDictionaryReadEnd
            && nextReadStart < pendingDictionaryChunk.getEndOffset();
    if (readsOnIntoChunk) {
      pendingDictionaryChunk = null;
      pendingDictionaryRowGroupIndex = -1;
    } else {
      recordPendingDictionaryColumn();
    }
  }

  private void recordPendingDictionaryColumn() {
    String columnPath = pendingDictionaryChunk.getColumnPath();
    accessHistory.recordDictionaryAccess(layout.getSchemaFingerprint(), columnPath);
    readState.recordDictionaryRead(pendingDictionaryRowGroupIndex, columnPath);
    pendingDictionaryChunk = null;
    pendingDictionaryRowGroupIndex = -1;
  }

  private void recordOutcomeOnce(SchemaAccessHistory.FileFilterOutcome outcome) {
    if (!recordOutcomes || outcomeRecorded) {
      return;
    }
    outcomeRecorded = true;
    accessHistory.recordFileOutcome(layout.getSchemaFingerprint(), itemId, outcome);
  }

  private void evaluateFooterTrigger() {
    footerPrefetchEvaluated = true;
    if (!accessHistory.shouldSpeculateAtFooter(layout.getSchemaFingerprint())) {
      return;
    }
    Set<String> knownDictionaryColumns =
        accessHistory.getDictionaryColumns(layout.getSchemaFingerprint());
    if (!knownDictionaryColumns.isEmpty()) {
      speculateDictionaryPagesFrom(
          0, knownDictionaryColumns, /* columnsBeingRead= */ ImmutableSet.of());
    } else if (layout.getRowGroups().size() == 1) {
      prefetchRowGroup(0);
    }
  }

  private Optional<ParquetColumnChunk> findKnownDictionaryChunk(
      ParquetRowGroup rowGroup,
      long startOffset,
      long endOffset,
      Set<String> knownDictionaryColumns) {
    if (knownDictionaryColumns.isEmpty() || readState.hasDataRead(rowGroup.getIndex())) {
      return Optional.empty();
    }
    Optional<ParquetColumnChunk> dictionaryChunk =
        rowGroup.findChunkWithDictionaryPageEnclosing(startOffset, endOffset);
    if (!dictionaryChunk.isPresent()
        || !knownDictionaryColumns.contains(dictionaryChunk.get().getColumnPath())) {
      return Optional.empty();
    }
    return dictionaryChunk;
  }

  /**
   * Fires the dictionary trigger once an uncached or un-triggered dictionary read reaches the end
   * of its dictionary page, so a newly scheduled column chunk cannot intercept later slices of that
   * same dictionary page.
   */
  private void triggerForKnownDictionaryReadAtPageEnd(
      ParquetRowGroup rowGroup, long startOffset, long endOffset) {
    Set<String> knownDictionaryColumns =
        accessHistory.getDictionaryColumns(layout.getSchemaFingerprint());
    Optional<ParquetColumnChunk> knownChunk =
        findKnownDictionaryChunk(rowGroup, startOffset, endOffset, knownDictionaryColumns);
    if (!knownChunk.isPresent() || !readsToDictionaryPageEnd(endOffset, knownChunk.get())) {
      return;
    }
    readState.recordDictionaryRead(rowGroup.getIndex(), knownChunk.get().getColumnPath());
    prefetchAfterDictionaryRead(
        rowGroup.getIndex(), knownDictionaryColumns, /* columnsBeingRead= */ ImmutableSet.of());
  }

  private static boolean readsToDictionaryPageEnd(long endOffset, ParquetColumnChunk chunk) {
    return endOffset == chunk.getDataPageOffset();
  }

  /**
   * Prefetches the remaining dictionary pages before the row group's data, because the reader
   * checks the dictionaries of all its row groups before it reads any data. The pages of {@code
   * columnsBeingRead} in this row group are not prefetched, because the reader is reading them now.
   */
  private void prefetchAfterDictionaryRead(
      int rowGroupIndex, Set<String> dictionaryColumns, Set<String> columnsBeingRead) {
    speculateDictionaryPagesFrom(rowGroupIndex, dictionaryColumns, columnsBeingRead);
    if (!attemptedRowGroups.contains(rowGroupIndex)
        && accessHistory.shouldSpeculateOnDictionary(layout.getSchemaFingerprint())
        && !hasPendingDataPrefetchBefore(rowGroupIndex)) {
      prefetchRowGroup(rowGroupIndex);
    }
  }

  private boolean hasPendingDataPrefetchBefore(int rowGroupIndex) {
    int highestDataReadIndex = readState.getHighestDataReadIndex();
    for (int claimedIndex : claimedRowGroups) {
      if (claimedIndex > highestDataReadIndex && claimedIndex < rowGroupIndex) {
        return true;
      }
    }
    return false;
  }

  private void speculateDictionaryPagesFrom(
      int startRowGroupIndex, Set<String> dictionaryColumns, Set<String> columnsBeingRead) {
    Set<String> newColumns = Sets.difference(dictionaryColumns, attemptedDictionaryColumns);
    if (newColumns.isEmpty()) {
      return;
    }
    ImmutableList.Builder<Range<Long>> dictionaryRanges = ImmutableList.builder();
    ImmutableList<ParquetRowGroup> rowGroups = layout.getRowGroups();
    for (int index = startRowGroupIndex; index < rowGroups.size(); index++) {
      if (readState.hasDataRead(index)) {
        continue;
      }
      Set<String> unreadColumns =
          Sets.difference(newColumns, readState.getDictionaryColumnsRead(index));
      if (index == startRowGroupIndex) {
        unreadColumns = Sets.difference(unreadColumns, columnsBeingRead);
      }
      dictionaryRanges.addAll(rowGroups.get(index).getDictionaryPageRanges(unreadColumns));
    }
    attemptedDictionaryColumns = ImmutableSet.copyOf(dictionaryColumns);
    ImmutableList<Range<Long>> ranges = dictionaryRanges.build();
    if (!ranges.isEmpty()) {
      boolean unused = rangeScheduler.schedule(ranges);
    }
  }

  private void prefetchRowGroup(int rowGroupIndex) {
    ImmutableList<Range<Long>> ranges = learnedDataRanges(rowGroupIndex);
    if (ranges.isEmpty()) {
      return;
    }
    attemptedRowGroups.add(rowGroupIndex);
    if (rangeScheduler.schedule(ranges)) {
      claimedRowGroups.add(rowGroupIndex);
    }
  }

  private ImmutableList<Range<Long>> learnedDataRanges(int rowGroupIndex) {
    Set<String> dataColumns = accessHistory.getDataColumns(layout.getSchemaFingerprint());
    return layout.getRowGroups().get(rowGroupIndex).getColumnChunkRanges(dataColumns);
  }

  private boolean isWithinLastDataPageRange(long position, int length) {
    return lastObservedDataPageRange != null
        && position >= lastObservedDataPageRange.lowerEndpoint()
        && LongMath.saturatedAdd(position, length) <= lastObservedDataPageRange.upperEndpoint();
  }
}
