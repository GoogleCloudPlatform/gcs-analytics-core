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

import static com.google.cloud.gcs.analyticscore.core.prefetch.ParquetLayoutFixtures.columnChunk;
import static com.google.cloud.gcs.analyticscore.core.prefetch.ParquetLayoutFixtures.dictionaryEncodedColumnChunk;
import static com.google.cloud.gcs.analyticscore.core.prefetch.ParquetLayoutFixtures.layout;
import static com.google.cloud.gcs.analyticscore.core.prefetch.ParquetLayoutFixtures.rowGroup;
import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.cloud.gcs.analyticscore.client.GcsObjectRange;
import com.google.cloud.gcs.analyticscore.client.SchemaAccessHistory;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Range;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RowGroupPrefetchTrackerTest {

  private static final long SCHEMA_FINGERPRINT = 7L;

  private SchemaAccessHistory accessHistory;
  private RowGroupPrefetchTracker tracker;

  @BeforeEach
  void createTrackerForTwoRowGroups() {
    accessHistory = new SchemaAccessHistory();
    ParquetFileLayout fileLayout =
        layout(
            rowGroup(
                0,
                columnChunk("id", 100, 50),
                dictionaryEncodedColumnChunk("category", 150, 50, 170)),
            rowGroup(
                1,
                columnChunk("id", 300, 50),
                dictionaryEncodedColumnChunk("category", 350, 50, 370)));
    tracker = new RowGroupPrefetchTracker(fileLayout, accessHistory);
  }

  @Test
  void constructor_nullLayout_throwsNullPointerException() {
    assertThrows(
        NullPointerException.class, () -> new RowGroupPrefetchTracker(null, accessHistory));
  }

  @Test
  void constructor_nullAccessHistory_throwsNullPointerException() {
    ParquetFileLayout fileLayout = layout(rowGroup(0, columnChunk("id", 100, 50)));

    assertThrows(NullPointerException.class, () -> new RowGroupPrefetchTracker(fileLayout, null));
  }

  @Test
  void onSingleRead_dataPageRead_recordsColumnInHistory() {
    tracker.onSingleRead(100, 16);

    assertThat(accessHistory.getDataColumns(SCHEMA_FINGERPRINT)).containsExactly("id");
  }

  @Test
  void onSingleRead_secondSliceInsideSameDataPage_skipsReobserving() {
    tracker.onSingleRead(100, 16);
    accessHistory.invalidateAll();

    tracker.onSingleRead(116, 16);

    assertThat(accessHistory.getDataColumns(SCHEMA_FINGERPRINT)).isEmpty();
  }

  @Test
  void onSingleRead_readBeforeLastObservedDataPage_observesNewPosition() {
    tracker.onSingleRead(170, 16);

    tracker.onSingleRead(100, 16);

    assertThat(accessHistory.getDataColumns(SCHEMA_FINGERPRINT)).containsExactly("category", "id");
  }

  @Test
  void onSingleRead_readRunningPastLastObservedDataPage_observesTheRead() {
    tracker.onSingleRead(100, 16);

    tracker.onSingleRead(120, 60);

    assertThat(accessHistory.getDataColumns(SCHEMA_FINGERPRINT)).containsExactly("category", "id");
  }

  @Test
  void onSingleRead_chunkReadFromDictionaryPage_doesNotRecordDictionaryColumn() {
    tracker.onSingleRead(150, 50);

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).isEmpty();
    assertThat(accessHistory.getDataColumns(SCHEMA_FINGERPRINT)).containsExactly("category");
  }

  @Test
  void onSingleRead_dictionaryPageReadBeforeChunkRead_keepsDictionaryColumn() {
    tracker.onSingleRead(150, 20);

    tracker.onSingleRead(150, 50);

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).containsExactly("category");
  }

  @Test
  void onSingleRead_footerReadWithoutLearnedColumns_returnsNoRanges() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        new RowGroupPrefetchTracker(layout(rowGroup(0, columnChunk("id", 100, 50))), accessHistory);

    ImmutableList<Range<Long>> prefetchRanges = singleRowGroupTracker.onSingleRead(900, 16);

    assertThat(prefetchRanges).isEmpty();
  }

  @Test
  void onSingleRead_multiRowGroupFooterReadWithLearnedColumn_returnsNoRanges() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");

    ImmutableList<Range<Long>> prefetchRanges = tracker.onSingleRead(900, 16);

    assertThat(prefetchRanges).isEmpty();
  }

  @Test
  void onSingleRead_singleRowGroupWithLearnedDataColumn_returnsRowGroupDataRanges() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        new RowGroupPrefetchTracker(layout(rowGroup(0, columnChunk("id", 100, 50))), accessHistory);
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");

    ImmutableList<Range<Long>> prefetchRanges = singleRowGroupTracker.onSingleRead(900, 16);

    assertThat(prefetchRanges).containsExactly(Range.closedOpen(100L, 150L));
  }

  @Test
  void onSingleRead_singleRowGroupSecondFooterRead_returnsRangesOnlyOnce() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        new RowGroupPrefetchTracker(layout(rowGroup(0, columnChunk("id", 100, 50))), accessHistory);
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    singleRowGroupTracker.onSingleRead(900, 16);

    ImmutableList<Range<Long>> secondFooterRead = singleRowGroupTracker.onSingleRead(916, 16);

    assertThat(secondFooterRead).isEmpty();
  }

  @Test
  void onSingleRead_singleRowGroupWithLearnedDictionaryColumn_returnsNoRanges() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        new RowGroupPrefetchTracker(
            layout(
                rowGroup(
                    0,
                    columnChunk("id", 100, 50),
                    dictionaryEncodedColumnChunk("category", 150, 50, 170))),
            accessHistory);
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");

    ImmutableList<Range<Long>> prefetchRanges = singleRowGroupTracker.onSingleRead(900, 16);

    assertThat(prefetchRanges).isEmpty();
  }

  @Test
  void onSingleRead_singleRowGroupWithUnknownLearnedColumn_returnsNoRanges() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        new RowGroupPrefetchTracker(layout(rowGroup(0, columnChunk("id", 100, 50))), accessHistory);
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "missing");

    ImmutableList<Range<Long>> prefetchRanges = singleRowGroupTracker.onSingleRead(900, 16);

    assertThat(prefetchRanges).isEmpty();
  }

  @Test
  void onSingleRead_footerReadAfterDataRead_returnsNoRanges() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        new RowGroupPrefetchTracker(layout(rowGroup(0, columnChunk("id", 100, 50))), accessHistory);
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    singleRowGroupTracker.onSingleRead(100, 16);

    ImmutableList<Range<Long>> prefetchRanges = singleRowGroupTracker.onSingleRead(900, 16);

    assertThat(prefetchRanges).isEmpty();
  }

  @Test
  void onVectoredRead_rangeInsideRowGroup_recordsDataColumn() {
    GcsObjectRange range = range(100, 50);

    tracker.onVectoredRead(ImmutableList.of(range));

    assertThat(accessHistory.getDataColumns(SCHEMA_FINGERPRINT)).containsExactly("id");
  }

  @Test
  void onClose_afterVectoredReadOfDictionaryPageOnly_recordsDictionaryColumn() {
    tracker.onVectoredRead(ImmutableList.of(range(150, 20)));

    tracker.onClose();

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).containsExactly("category");
  }

  @Test
  void onVectoredRead_rangeOutsideAllRowGroups_recordsNothing() {
    GcsObjectRange range = range(900, 16);

    tracker.onVectoredRead(ImmutableList.of(range));

    assertThat(accessHistory.getDataColumns(SCHEMA_FINGERPRINT)).isEmpty();
  }

  @Test
  void onVectoredRead_beforeFooterRead_preventsLaterFooterPrefetch() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        new RowGroupPrefetchTracker(layout(rowGroup(0, columnChunk("id", 100, 50))), accessHistory);
    singleRowGroupTracker.onVectoredRead(ImmutableList.of(range(100, 50)));

    ImmutableList<Range<Long>> prefetchRanges = singleRowGroupTracker.onSingleRead(900, 16);

    assertThat(prefetchRanges).isEmpty();
  }

  @Test
  void onSingleRead_readStartingBeforeRowGroup_recordsOverlappedColumn() {
    tracker.onSingleRead(0, 120);

    assertThat(accessHistory.getDataColumns(SCHEMA_FINGERPRINT)).containsExactly("id");
  }

  @Test
  void onSingleRead_readSpanningTwoRowGroups_recordsColumnsOfBoth() {
    tracker.onSingleRead(180, 130);

    assertThat(accessHistory.getDataColumns(SCHEMA_FINGERPRINT)).containsExactly("category", "id");
  }

  @Test
  void onSingleRead_readStartingBeforeRowGroup_returnsNoRanges() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        new RowGroupPrefetchTracker(
            layout(rowGroup(0, columnChunk("id", 100, 50), columnChunk("price", 150, 50))),
            accessHistory);
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "price");

    ImmutableList<Range<Long>> prefetchRanges = singleRowGroupTracker.onSingleRead(0, 120);

    assertThat(prefetchRanges).isEmpty();
  }

  @Test
  void onSingleRead_footerReadAfterReadBeforeFirstRowGroup_returnsRowGroupDataRanges() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        new RowGroupPrefetchTracker(layout(rowGroup(0, columnChunk("id", 100, 50))), accessHistory);
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    singleRowGroupTracker.onSingleRead(0, 4);

    ImmutableList<Range<Long>> prefetchRanges = singleRowGroupTracker.onSingleRead(900, 16);

    assertThat(prefetchRanges).containsExactly(Range.closedOpen(100L, 150L));
  }

  @Test
  void onSingleRead_readBetweenLastRowGroupAndFooter_returnsNoRanges() {
    RowGroupPrefetchTracker trackerWithIndexRegion = singleRowGroupTrackerWithFooterAt(800);
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");

    ImmutableList<Range<Long>> prefetchRanges = trackerWithIndexRegion.onSingleRead(200, 16);

    assertThat(prefetchRanges).isEmpty();
  }

  @Test
  void onSingleRead_footerReadAfterReadBetweenLastRowGroupAndFooter_returnsRowGroupDataRanges() {
    RowGroupPrefetchTracker trackerWithIndexRegion = singleRowGroupTrackerWithFooterAt(800);
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    trackerWithIndexRegion.onSingleRead(200, 16);

    ImmutableList<Range<Long>> prefetchRanges = trackerWithIndexRegion.onSingleRead(900, 16);

    assertThat(prefetchRanges).containsExactly(Range.closedOpen(100L, 150L));
  }

  @Test
  void onSingleRead_readRunningIntoTheFooter_returnsRowGroupDataRanges() {
    RowGroupPrefetchTracker trackerWithIndexRegion = singleRowGroupTrackerWithFooterAt(800);
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");

    ImmutableList<Range<Long>> prefetchRanges = trackerWithIndexRegion.onSingleRead(790, 20);

    assertThat(prefetchRanges).containsExactly(Range.closedOpen(100L, 150L));
  }

  @Test
  void onSingleRead_readEndingWhereTheFooterStarts_returnsNoRanges() {
    RowGroupPrefetchTracker trackerWithIndexRegion = singleRowGroupTrackerWithFooterAt(800);
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");

    ImmutableList<Range<Long>> prefetchRanges = trackerWithIndexRegion.onSingleRead(790, 10);

    assertThat(prefetchRanges).isEmpty();
  }

  @Test
  void onSingleRead_footerReadOfFileWithoutRowGroups_returnsNoRanges() {
    RowGroupPrefetchTracker emptyFileTracker = new RowGroupPrefetchTracker(layout(), accessHistory);

    ImmutableList<Range<Long>> prefetchRanges = emptyFileTracker.onSingleRead(900, 16);

    assertThat(prefetchRanges).isEmpty();
  }

  @Test
  void onVectoredRead_rangeStartingBeforeRowGroup_recordsOverlappedColumn() {
    tracker.onVectoredRead(ImmutableList.of(range(0, 120)));

    assertThat(accessHistory.getDataColumns(SCHEMA_FINGERPRINT)).containsExactly("id");
  }

  @Test
  void onSingleRead_dictionaryPageRead_isNotRecordedBeforeTheNextRead() {
    tracker.onSingleRead(150, 20);

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).isEmpty();
  }

  @Test
  void onClose_afterDictionaryPageRead_recordsDictionaryColumn() {
    tracker.onSingleRead(150, 20);

    tracker.onClose();

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).containsExactly("category");
  }

  @Test
  void onClose_withoutDictionaryPageRead_recordsNoDictionaryColumn() {
    tracker.onSingleRead(100, 16);

    tracker.onClose();

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).isEmpty();
  }

  @Test
  void onSingleRead_dictionaryPageThenItsDataPages_doesNotRecordDictionaryColumn() {
    tracker.onSingleRead(150, 20);

    tracker.onSingleRead(170, 30);
    tracker.onClose();

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).isEmpty();
  }

  @Test
  void onSingleRead_dictionaryPageInSlicesThenDataPages_doesNotRecordDictionaryColumn() {
    tracker.onSingleRead(150, 10);
    tracker.onSingleRead(160, 10);

    tracker.onSingleRead(170, 30);
    tracker.onClose();

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).isEmpty();
  }

  @Test
  void onSingleRead_dictionaryPageThenLaterDataPageOfSameChunk_doesNotRecordDictionaryColumn() {
    tracker.onSingleRead(150, 20);

    tracker.onSingleRead(180, 10);
    tracker.onClose();

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).isEmpty();
  }

  @Test
  void onSingleRead_readRunningFromDataIntoNextDictionaryPage_doesNotRecordDictionaryColumn() {
    tracker.onSingleRead(100, 60);

    tracker.onSingleRead(160, 40);
    tracker.onClose();

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).isEmpty();
  }

  @Test
  void onSingleRead_overReadIntoDictionaryPageThenOtherRowGroup_doesNotRecordDictionaryColumn() {
    tracker.onSingleRead(100, 60);

    tracker.onSingleRead(300, 50);
    tracker.onClose();

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).isEmpty();
  }

  @Test
  void onSingleRead_dictionaryPageThenReadInAnotherRowGroup_recordsDictionaryColumn() {
    tracker.onSingleRead(150, 20);

    tracker.onSingleRead(300, 16);

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).containsExactly("category");
  }

  @Test
  void onSingleRead_dictionaryPageThenFooterRead_recordsDictionaryColumn() {
    tracker.onSingleRead(150, 20);

    tracker.onSingleRead(900, 16);

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).containsExactly("category");
  }

  @Test
  void onSingleRead_afterVectoredDictionaryPageRead_insideLastDataPage_recordsDictionaryColumn() {
    tracker.onSingleRead(100, 16);
    tracker.onVectoredRead(ImmutableList.of(range(150, 20)));

    tracker.onSingleRead(116, 16);

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).containsExactly("category");
  }

  @Test
  void onVectoredRead_dictionaryPageAndDataPagesAsTwoRanges_doesNotRecordDictionaryColumn() {
    tracker.onVectoredRead(ImmutableList.of(range(150, 20), range(170, 30)));

    tracker.onClose();

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).isEmpty();
  }

  @Test
  void onVectoredRead_dataPagesRangeListedBeforeDictionaryPage_doesNotRecordDictionaryColumn() {
    tracker.onVectoredRead(ImmutableList.of(range(170, 30), range(150, 20)));

    tracker.onClose();

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).isEmpty();
  }

  @Test
  void onVectoredRead_dataPagesInTheCallAfterTheDictionaryPage_doesNotRecordDictionaryColumn() {
    tracker.onVectoredRead(ImmutableList.of(range(150, 20)));

    tracker.onVectoredRead(ImmutableList.of(range(170, 30)));
    tracker.onClose();

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).isEmpty();
  }

  @Test
  void onVectoredRead_chunkFromItsStartAfterDictionaryPageRead_recordsDictionaryColumn() {
    tracker.onVectoredRead(ImmutableList.of(range(150, 20)));

    tracker.onVectoredRead(ImmutableList.of(range(150, 50)));

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).containsExactly("category");
  }

  @Test
  void onVectoredRead_emptyRangeAfterDictionaryPageRead_leavesItPending() {
    tracker.onVectoredRead(ImmutableList.of(range(150, 20)));

    tracker.onVectoredRead(ImmutableList.of(range(300, 0)));

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).isEmpty();
  }

  private RowGroupPrefetchTracker singleRowGroupTrackerWithFooterAt(long footerStartOffset) {
    ParquetFileLayout fileLayout =
        ParquetFileLayout.create(
            SCHEMA_FINGERPRINT,
            ImmutableList.of(rowGroup(0, columnChunk("id", 100, 50))),
            footerStartOffset);
    return new RowGroupPrefetchTracker(fileLayout, accessHistory);
  }

  private static GcsObjectRange range(long offset, int length) {
    return GcsObjectRange.builder()
        .setOffset(offset)
        .setLength(length)
        .setByteBufferFuture(new CompletableFuture<>())
        .build();
  }
}
