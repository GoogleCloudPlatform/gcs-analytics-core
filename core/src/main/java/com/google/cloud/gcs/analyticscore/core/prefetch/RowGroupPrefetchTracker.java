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

import com.google.cloud.gcs.analyticscore.client.GcsObjectRange;
import com.google.cloud.gcs.analyticscore.client.SchemaAccessHistory;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Range;
import com.google.common.math.LongMath;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nullable;

/**
 * Tracks reads on a single Parquet stream, records touched columns in {@link SchemaAccessHistory},
 * and picks the ranges to prefetch on the footer read of warm unfiltered single-row-group files.
 *
 * <p>A column is recorded as a dictionary column when a read takes bytes of its dictionary page
 * only, and the next read does not go on into the rest of that column chunk. A reader that filters
 * on a dictionary reads it that way: it reads the dictionary page, then closes the stream, moves to
 * bytes outside the chunk, or reads the chunk again from its start. A reader that reads the chunk
 * front to back goes on from the dictionary page to later bytes of the chunk, in the same read or
 * in the next one.
 */
final class RowGroupPrefetchTracker {

  private static final Comparator<GcsObjectRange> BY_OFFSET =
      Comparator.comparingLong(GcsObjectRange::getOffset);

  private final ParquetFileLayout layout;
  private final SchemaAccessHistory accessHistory;
  private boolean firstRowGroupPrefetched;
  @Nullable private Range<Long> lastObservedDataPageRange;
  // The chunk whose dictionary page held all of the last read, and where that read ended.
  @Nullable private ParquetColumnChunk pendingDictionaryChunk;
  private long pendingDictionaryReadEnd;

  RowGroupPrefetchTracker(ParquetFileLayout layout, SchemaAccessHistory accessHistory) {
    this.layout = checkNotNull(layout, "layout cannot be null");
    this.accessHistory = checkNotNull(accessHistory, "accessHistory cannot be null");
  }

  /**
   * Observes a single-buffer read and returns the ranges to prefetch, which are empty unless the
   * read is the first read of the footer.
   */
  ImmutableList<Range<Long>> onSingleRead(long position, int length) {
    if (isWithinLastDataPageRange(position, length)) {
      return ImmutableList.of();
    }
    long endOffset = LongMath.saturatedAdd(position, length);
    ImmutableList<ParquetRowGroup> rowGroups = observeRange(position, endOffset);
    if (rowGroups.isEmpty()) {
      return endOffset > layout.getFooterStartOffset()
          ? firstRowGroupRangesOnce()
          : ImmutableList.of();
    }
    lastObservedDataPageRange = rowGroups.get(0).findDataPageRangeAt(position).orElse(null);
    return ImmutableList.of();
  }

  /** Records the columns touched by a vectored read. */
  void onVectoredRead(List<GcsObjectRange> ranges) {
    List<GcsObjectRange> rangesInByteOrder = new ArrayList<>(ranges);
    rangesInByteOrder.sort(BY_OFFSET);
    for (GcsObjectRange range : rangesInByteOrder) {
      if (range.getLength() > 0) {
        long endOffset = LongMath.saturatedAdd(range.getOffset(), range.getLength());
        ImmutableList<ParquetRowGroup> unused = observeRange(range.getOffset(), endOffset);
      }
    }
  }

  /** Records the dictionary column of a dictionary page read that no later read continued. */
  void onClose() {
    if (pendingDictionaryChunk != null) {
      recordPendingDictionaryColumn();
    }
  }

  /** Records what the read touched and returns the row groups it overlaps. */
  private ImmutableList<ParquetRowGroup> observeRange(long startOffset, long endOffset) {
    resolvePendingDictionaryRead(startOffset);
    ImmutableList<ParquetRowGroup> rowGroups = layout.findRowGroupsInRange(startOffset, endOffset);
    for (ParquetRowGroup rowGroup : rowGroups) {
      firstRowGroupPrefetched = true;
      recordDataColumns(rowGroup, startOffset, endOffset);
      holdDictionaryPageRead(rowGroup, startOffset, endOffset);
    }
    return rowGroups;
  }

  private void recordDataColumns(ParquetRowGroup rowGroup, long startOffset, long endOffset) {
    for (String columnPath : rowGroup.findDataColumnsInRange(startOffset, endOffset)) {
      accessHistory.recordDataAccess(layout.getSchemaFingerprint(), columnPath);
    }
  }

  private void holdDictionaryPageRead(ParquetRowGroup rowGroup, long startOffset, long endOffset) {
    Optional<ParquetColumnChunk> dictionaryChunk =
        rowGroup.findChunkWithDictionaryPageEnclosing(startOffset, endOffset);
    if (dictionaryChunk.isPresent()) {
      pendingDictionaryChunk = dictionaryChunk.get();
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
    } else {
      recordPendingDictionaryColumn();
    }
  }

  private void recordPendingDictionaryColumn() {
    accessHistory.recordDictionaryAccess(
        layout.getSchemaFingerprint(), pendingDictionaryChunk.getColumnPath());
    pendingDictionaryChunk = null;
  }

  private ImmutableList<Range<Long>> firstRowGroupRangesOnce() {
    if (firstRowGroupPrefetched) {
      return ImmutableList.of();
    }
    firstRowGroupPrefetched = true;
    if (!isUnfilteredSingleRowGroupFile()) {
      return ImmutableList.of();
    }
    Set<String> dataColumns = accessHistory.getDataColumns(layout.getSchemaFingerprint());
    return layout.getRowGroups().get(0).getColumnChunkRanges(dataColumns);
  }

  private boolean isUnfilteredSingleRowGroupFile() {
    return layout.getRowGroups().size() == 1
        && accessHistory.getDictionaryColumns(layout.getSchemaFingerprint()).isEmpty();
  }

  private boolean isWithinLastDataPageRange(long position, int length) {
    return lastObservedDataPageRange != null
        && position >= lastObservedDataPageRange.lowerEndpoint()
        && LongMath.saturatedAdd(position, length) <= lastObservedDataPageRange.upperEndpoint();
  }
}
