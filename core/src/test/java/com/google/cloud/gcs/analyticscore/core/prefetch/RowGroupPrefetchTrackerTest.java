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

import com.google.cloud.gcs.analyticscore.client.GcsItemId;
import com.google.cloud.gcs.analyticscore.client.GcsObjectRange;
import com.google.cloud.gcs.analyticscore.client.SchemaAccessHistory;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Range;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RowGroupPrefetchTrackerTest {

  private static final long SCHEMA_FINGERPRINT = 7L;
  private static final GcsItemId ITEM_ID = itemId("data.parquet");

  private SchemaAccessHistory accessHistory;
  private ParquetFileLayout twoRowGroupLayout;
  private List<Range<Long>> scheduled;
  private List<Range<Long>> discarded;
  private RowGroupPrefetchTracker tracker;

  @BeforeEach
  void createTrackerForTwoRowGroups() {
    accessHistory = new SchemaAccessHistory();
    twoRowGroupLayout =
        layout(
            rowGroup(
                0,
                columnChunk("id", 100, 50),
                dictionaryEncodedColumnChunk("category", 150, 50, 170),
                dictionaryEncodedColumnChunk("value", 200, 50, 220)),
            rowGroup(
                1,
                columnChunk("id", 300, 50),
                dictionaryEncodedColumnChunk("category", 350, 50, 370),
                dictionaryEncodedColumnChunk("value", 400, 50, 420)));
    scheduled = new ArrayList<>();
    discarded = new ArrayList<>();
    tracker = newTracker(twoRowGroupLayout, collectInto(scheduled));
  }

  @Test
  void constructor_nullArguments_throwNullPointerException() {
    ParquetFileLayout fileLayout = layout(rowGroup(0, columnChunk("id", 100, 50)));

    assertThrows(
        NullPointerException.class,
        () ->
            new RowGroupPrefetchTracker(
                null,
                ITEM_ID,
                accessHistory,
                RowGroupPrefetchTrackerTest::alwaysCovered,
                RowGroupPrefetchTrackerTest::acceptAll,
                RowGroupPrefetchTrackerTest::ignoreDiscard));
    assertThrows(
        NullPointerException.class,
        () ->
            new RowGroupPrefetchTracker(
                fileLayout,
                null,
                accessHistory,
                RowGroupPrefetchTrackerTest::alwaysCovered,
                RowGroupPrefetchTrackerTest::acceptAll,
                RowGroupPrefetchTrackerTest::ignoreDiscard));
    assertThrows(
        NullPointerException.class,
        () ->
            new RowGroupPrefetchTracker(
                fileLayout,
                ITEM_ID,
                null,
                RowGroupPrefetchTrackerTest::alwaysCovered,
                RowGroupPrefetchTrackerTest::acceptAll,
                RowGroupPrefetchTrackerTest::ignoreDiscard));
    assertThrows(
        NullPointerException.class,
        () ->
            new RowGroupPrefetchTracker(
                fileLayout,
                ITEM_ID,
                accessHistory,
                null,
                RowGroupPrefetchTrackerTest::acceptAll,
                RowGroupPrefetchTrackerTest::ignoreDiscard));
    assertThrows(
        NullPointerException.class,
        () ->
            new RowGroupPrefetchTracker(
                fileLayout,
                ITEM_ID,
                accessHistory,
                RowGroupPrefetchTrackerTest::alwaysCovered,
                null,
                RowGroupPrefetchTrackerTest::ignoreDiscard));
    assertThrows(
        NullPointerException.class,
        () ->
            new RowGroupPrefetchTracker(
                fileLayout,
                ITEM_ID,
                accessHistory,
                RowGroupPrefetchTrackerTest::alwaysCovered,
                RowGroupPrefetchTrackerTest::acceptAll,
                null));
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
  void onSingleRead_footerReadWithoutLearnedColumns_schedulesNothing() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        newTracker(layout(rowGroup(0, columnChunk("id", 100, 50))), collectInto(scheduled));

    singleRowGroupTracker.onSingleRead(900, 16);

    assertThat(scheduled).isEmpty();
  }

  @Test
  void onSingleRead_multiRowGroupFooterReadWithoutDictionaryColumns_schedulesNothing() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");

    tracker.onSingleRead(900, 16);

    assertThat(scheduled).isEmpty();
  }

  @Test
  void onSingleRead_singleRowGroupWithLearnedDataColumn_schedulesRowGroupDataRanges() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        newTracker(layout(rowGroup(0, columnChunk("id", 100, 50))), collectInto(scheduled));
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");

    singleRowGroupTracker.onSingleRead(900, 16);

    assertThat(scheduled).containsExactly(Range.closedOpen(100L, 150L));
  }

  @Test
  void onSingleRead_singleRowGroupSecondFooterRead_schedulesOnlyOnce() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        newTracker(layout(rowGroup(0, columnChunk("id", 100, 50))), collectInto(scheduled));
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    singleRowGroupTracker.onSingleRead(900, 16);
    scheduled.clear();

    singleRowGroupTracker.onSingleRead(916, 16);

    assertThat(scheduled).isEmpty();
  }

  @Test
  void onSingleRead_filteredSingleRowGroupAtFooter_schedulesDictionaryPagesOnly() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        newTracker(
            layout(
                rowGroup(
                    0,
                    columnChunk("id", 100, 50),
                    dictionaryEncodedColumnChunk("category", 150, 50, 170))),
            collectInto(scheduled));
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");

    singleRowGroupTracker.onSingleRead(900, 16);

    assertThat(scheduled).containsExactly(Range.closedOpen(150L, 170L));
  }

  @Test
  void onSingleRead_filteredMultiRowGroupAtFooter_schedulesAllRowGroupsDictionaryPages() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");

    tracker.onSingleRead(900, 16);

    assertThat(scheduled)
        .containsExactly(Range.closedOpen(150L, 170L), Range.closedOpen(350L, 370L))
        .inOrder();
  }

  @Test
  void onSingleRead_footerGateClosed_skipsFooterPrefetch() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        newTracker(layout(rowGroup(0, columnChunk("id", 100, 50))), collectInto(scheduled));
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    closeFooterGate();

    singleRowGroupTracker.onSingleRead(900, 16);

    assertThat(scheduled).isEmpty();
  }

  @Test
  void onBeforeSingleRead_footerGateClosed_prefetchesRemainingDictionariesAndRowGroupData() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "value");
    closeFooterGate();
    tracker.onSingleRead(900, 16);
    assertThat(scheduled).isEmpty();

    tracker.onBeforeSingleRead(150, 20);

    assertThat(scheduled)
        .containsExactly(
            Range.closedOpen(200L, 220L),
            Range.closedOpen(350L, 370L),
            Range.closedOpen(400L, 420L),
            Range.closedOpen(100L, 150L))
        .inOrder();
  }

  @Test
  void onBeforeSingleRead_uncoveredKnownDictionaryPage_defersToOnSingleRead() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    RowGroupPrefetchTracker uncoveredTracker =
        newTracker(
            twoRowGroupLayout, RowGroupPrefetchTrackerTest::neverCovered, collectInto(scheduled));

    uncoveredTracker.onBeforeSingleRead(150, 20);

    assertThat(scheduled).isEmpty();
  }

  @Test
  void onBeforeSingleRead_nonDictionaryOrInvalidReads_neverCheckCacheCoverage() {
    AtomicInteger coverageChecks = new AtomicInteger();
    RowGroupPrefetchTracker.RangeCoverageChecker countingCoverage =
        (offset, length) -> {
          coverageChecks.incrementAndGet();
          return true;
        };
    RowGroupPrefetchTracker countingTracker =
        newTracker(twoRowGroupLayout, countingCoverage, collectInto(scheduled));

    // Empty dictionary history.
    countingTracker.onBeforeSingleRead(150, 20);

    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    // Non-positive length, outside all row groups, unknown dictionary column, data read, and
    // slice inside last data page range.
    countingTracker.onBeforeSingleRead(150, 0);
    countingTracker.onBeforeSingleRead(900, 16);
    countingTracker.onBeforeSingleRead(200, 20);
    countingTracker.onBeforeSingleRead(150, 50);
    countingTracker.onSingleRead(100, 16);
    countingTracker.onBeforeSingleRead(116, 16);
    // Already data-read row group.
    countingTracker.onBeforeSingleRead(150, 20);

    assertThat(coverageChecks.get()).isEqualTo(0);
    assertThat(scheduled).isEmpty();
  }

  @Test
  void onBeforeSingleRead_severalKnownDictionaryColumns_prefetchesDataOnFirstKnownDictionaryRead() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "value");
    tracker.onSingleRead(900, 16);
    scheduled.clear();

    tracker.onBeforeSingleRead(150, 20);

    assertThat(scheduled).containsExactly(Range.closedOpen(100L, 150L));
  }

  @Test
  void onBeforeSingleRead_parquetMrUpfrontSweepOrder_prefetchesOnlyFirstRowGroup() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    tracker.onSingleRead(900, 16);
    scheduled.clear();

    tracker.onBeforeSingleRead(150, 20);
    tracker.onSingleRead(150, 20);
    tracker.onBeforeSingleRead(350, 20);
    tracker.onSingleRead(350, 20);

    assertThat(scheduled).containsExactly(Range.closedOpen(100L, 150L));
  }

  @Test
  void onBeforeSingleRead_afterFirstRowGroupDataRead_unblocksNextRowGroupDataPrefetch() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    tracker.onSingleRead(900, 16);
    scheduled.clear();

    tracker.onBeforeSingleRead(150, 20);
    assertThat(scheduled).containsExactly(Range.closedOpen(100L, 150L));
    scheduled.clear();

    tracker.onSingleRead(100, 50);
    tracker.onBeforeSingleRead(350, 20);

    assertThat(scheduled).containsExactly(Range.closedOpen(300L, 350L));
  }

  @Test
  void onBeforeSingleRead_outOfOrderRowGroupAfterLaterScheduled_stillPrefetchesEarlierRowGroup() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    tracker.onSingleRead(900, 16);
    scheduled.clear();

    tracker.onBeforeSingleRead(350, 20);
    assertThat(scheduled).containsExactly(Range.closedOpen(300L, 350L));
    scheduled.clear();

    tracker.onBeforeSingleRead(150, 20);

    assertThat(scheduled).containsExactly(Range.closedOpen(100L, 150L));
  }

  @Test
  void onBeforeSingleRead_earlierRowGroupRefusedByCache_allowsLaterRowGroupPrefetch() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    List<Range<Long>> accepted = new ArrayList<>();
    AtomicInteger calls = new AtomicInteger();
    RowGroupPrefetchTracker.RangeScheduler rejectSecondCallOnly =
        ranges -> {
          if (calls.incrementAndGet() == 2) {
            return false;
          }
          accepted.addAll(ranges);
          return true;
        };
    RowGroupPrefetchTracker rejectingTracker = newTracker(twoRowGroupLayout, rejectSecondCallOnly);
    rejectingTracker.onSingleRead(900, 16);
    accepted.clear();

    // RG 0 data prefetch is refused by cache; RG 1 data prefetch is still allowed.
    rejectingTracker.onBeforeSingleRead(150, 20);
    rejectingTracker.onBeforeSingleRead(350, 20);

    assertThat(accepted).containsExactly(Range.closedOpen(300L, 350L));
  }

  @Test
  void onBeforeSingleRead_refusedByCache_attemptsOnlyOncePerRowGroupAndDictionarySet() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    AtomicInteger scheduleCalls = new AtomicInteger();
    RowGroupPrefetchTracker rejectingTracker =
        newTracker(
            twoRowGroupLayout,
            ranges -> {
              scheduleCalls.incrementAndGet();
              return false;
            });
    rejectingTracker.onSingleRead(900, 16);
    int callsAfterFooter = scheduleCalls.get();

    // Multiple reads in the same row group's dictionary page trigger only one data attempt.
    rejectingTracker.onBeforeSingleRead(150, 10);
    rejectingTracker.onSingleRead(150, 10);
    rejectingTracker.onBeforeSingleRead(160, 10);
    rejectingTracker.onSingleRead(160, 10);

    assertThat(scheduleCalls.get() - callsAfterFooter).isEqualTo(1);
  }

  @Test
  void onBeforeSingleRead_newlyLearnedDictionaryColumn_schedulesOnlyNewColumnAndAttemptsOnce() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    List<ImmutableList<Range<Long>>> batches = new ArrayList<>();
    RowGroupPrefetchTracker batchTracker =
        newTracker(
            twoRowGroupLayout,
            ranges -> {
              batches.add(ranges);
              return false;
            });
    batchTracker.onSingleRead(900, 16);
    batches.clear();

    // Another stream teaches "value" after the footer already attempted "category".
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "value");

    batchTracker.onBeforeSingleRead(150, 20);
    batchTracker.onBeforeSingleRead(150, 20);

    // Only "value" dictionary ranges are submitted (not "category"), followed by one RG 0 data
    // attempt; the second read does not retry either refused batch.
    assertThat(batches)
        .containsExactly(
            ImmutableList.of(Range.closedOpen(200L, 220L), Range.closedOpen(400L, 420L)),
            ImmutableList.of(Range.closedOpen(100L, 150L)))
        .inOrder();
  }

  @Test
  void onBeforeSingleRead_laterRowGroupDataAlreadyRead_skipsItsDictionaryPages() {
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "value");
    tracker.onSingleRead(300, 16);

    tracker.onBeforeSingleRead(150, 20);

    assertThat(scheduled)
        .containsExactly(Range.closedOpen(200L, 220L), Range.closedOpen(100L, 150L))
        .inOrder();
  }

  @Test
  void onSingleRead_partialUncachedDictionaryRead_triggersOnlyWhenReadReachesPageEnd() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    closeFooterGate();
    tracker.onSingleRead(900, 16);
    assertThat(scheduled).isEmpty();

    tracker.onSingleRead(150, 10);
    assertThat(scheduled).isEmpty();

    tracker.onSingleRead(160, 10);
    assertThat(scheduled)
        .containsExactly(Range.closedOpen(350L, 370L), Range.closedOpen(100L, 150L))
        .inOrder();
  }

  @Test
  void onBeforeSingleRead_dictionaryGateClosed_skipsDataPrefetchButStillPrefetchesDicts() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    closeDictionaryGate();

    tracker.onBeforeSingleRead(150, 20);

    assertThat(scheduled).containsExactly(Range.closedOpen(350L, 370L));
  }

  @Test
  void onBeforeSingleRead_unknownDictionaryColumn_doesNotMutateHistoryOrPrefetch() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");

    tracker.onBeforeSingleRead(150, 20);

    assertThat(scheduled).isEmpty();
    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).isEmpty();
  }

  @Test
  void onSingleRead_coldMultiRowGroupDictionarySweep_prefetchesRemainingRowGroupDictionaries() {
    ParquetFileLayout threeRowGroups =
        layout(
            rowGroup(0, dictionaryEncodedColumnChunk("category", 100, 50, 120)),
            rowGroup(1, dictionaryEncodedColumnChunk("category", 200, 50, 220)),
            rowGroup(2, dictionaryEncodedColumnChunk("category", 300, 50, 320)));
    RowGroupPrefetchTracker coldTracker = newTracker(threeRowGroups, collectInto(scheduled));

    coldTracker.onSingleRead(100, 20);
    assertThat(scheduled).isEmpty();

    coldTracker.onSingleRead(200, 20);

    assertThat(scheduled).containsExactly(Range.closedOpen(300L, 320L));
  }

  @Test
  void onSingleRead_singleRowGroupWithUnknownLearnedColumn_schedulesNothing() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        newTracker(layout(rowGroup(0, columnChunk("id", 100, 50))), collectInto(scheduled));
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "missing");

    singleRowGroupTracker.onSingleRead(900, 16);

    assertThat(scheduled).isEmpty();
  }

  @Test
  void onSingleRead_footerReadAfterDataRead_schedulesNothing() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        newTracker(layout(rowGroup(0, columnChunk("id", 100, 50))), collectInto(scheduled));
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    singleRowGroupTracker.onSingleRead(100, 16);
    scheduled.clear();

    singleRowGroupTracker.onSingleRead(900, 16);

    assertThat(scheduled).isEmpty();
  }

  @Test
  void onVectoredRead_rangeInsideRowGroup_recordsDataColumn() {
    GcsObjectRange range = range(100, 50);

    tracker.onVectoredRead(ImmutableList.of(range));

    assertThat(accessHistory.getDataColumns(SCHEMA_FINGERPRINT)).containsExactly("id");
  }

  @Test
  void onVectoredRead_knownDictionaryPageOnly_triggersRowGroupDataPrefetch() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    tracker.onSingleRead(900, 16);
    scheduled.clear();

    tracker.onVectoredRead(ImmutableList.of(range(150, 20), range(350, 20)));

    assertThat(scheduled).containsExactly(Range.closedOpen(100L, 150L));
  }

  @Test
  void onVectoredRead_coldMultiRowGroupDictionarySweep_learnsMidLoopAndPrefetchesRemainingDicts() {
    ParquetFileLayout threeRowGroups =
        layout(
            rowGroup(0, dictionaryEncodedColumnChunk("category", 100, 50, 120)),
            rowGroup(1, dictionaryEncodedColumnChunk("category", 200, 50, 220)),
            rowGroup(2, dictionaryEncodedColumnChunk("category", 300, 50, 320)));
    RowGroupPrefetchTracker coldTracker = newTracker(threeRowGroups, collectInto(scheduled));

    coldTracker.onVectoredRead(ImmutableList.of(range(100, 20), range(200, 20)));

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).containsExactly("category");
    assertThat(scheduled).containsExactly(Range.closedOpen(300L, 320L));
  }

  @Test
  void onVectoredRead_dictionaryColumnLearnedInTheCall_prefetchesDataOfFirstRowGroup() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");

    tracker.onVectoredRead(ImmutableList.of(range(150, 20), range(350, 20)));

    assertThat(scheduled).containsExactly(Range.closedOpen(100L, 150L));
  }

  @Test
  void onVectoredRead_footerGateClosedMultiRowGroupDictSweep_skipsDictionariesReadInSameCall() {
    ParquetFileLayout threeRowGroups =
        layout(
            rowGroup(
                0,
                columnChunk("id", 100, 50),
                dictionaryEncodedColumnChunk("category", 150, 50, 170)),
            rowGroup(
                1,
                columnChunk("id", 300, 50),
                dictionaryEncodedColumnChunk("category", 350, 50, 370)),
            rowGroup(
                2,
                columnChunk("id", 500, 50),
                dictionaryEncodedColumnChunk("category", 550, 50, 570)));
    RowGroupPrefetchTracker threeRowGroupTracker =
        newTracker(threeRowGroups, collectInto(scheduled));
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    closeFooterGate();
    threeRowGroupTracker.onSingleRead(900, 16);
    assertThat(scheduled).isEmpty();

    threeRowGroupTracker.onVectoredRead(ImmutableList.of(range(150, 20), range(350, 20)));

    assertThat(scheduled)
        .containsExactly(Range.closedOpen(550L, 570L), Range.closedOpen(100L, 150L))
        .inOrder();
  }

  @Test
  void onVectoredRead_partialDictionaryPage_prefetchesOnlyOnceTheReadReachesThePageEnd() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "category");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");

    tracker.onVectoredRead(ImmutableList.of(range(150, 10)));
    assertThat(scheduled).isEmpty();

    tracker.onVectoredRead(ImmutableList.of(range(160, 10)));
    assertThat(scheduled)
        .containsExactly(Range.closedOpen(350L, 370L), Range.closedOpen(150L, 200L))
        .inOrder();
  }

  @Test
  void onVectoredRead_knownDictionaryPageAndDataPagesInSameCall_doesNotPrefetchSameRowGroup() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    tracker.onSingleRead(900, 16);
    scheduled.clear();

    tracker.onVectoredRead(ImmutableList.of(range(150, 20), range(170, 30)));

    assertThat(scheduled).isEmpty();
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
        newTracker(layout(rowGroup(0, columnChunk("id", 100, 50))), collectInto(scheduled));
    singleRowGroupTracker.onVectoredRead(ImmutableList.of(range(100, 50)));
    scheduled.clear();

    singleRowGroupTracker.onSingleRead(900, 16);

    assertThat(scheduled).isEmpty();
  }

  @Test
  void onSingleRead_readStartingBeforeRowGroup_recordsOverlappedColumn() {
    tracker.onSingleRead(0, 120);

    assertThat(accessHistory.getDataColumns(SCHEMA_FINGERPRINT)).containsExactly("id");
  }

  @Test
  void onSingleRead_readSpanningTwoRowGroups_recordsColumnsOfBoth() {
    tracker.onSingleRead(180, 130);

    assertThat(accessHistory.getDataColumns(SCHEMA_FINGERPRINT))
        .containsExactly("category", "value", "id");
  }

  @Test
  void onSingleRead_readStartingBeforeRowGroup_schedulesNothing() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        newTracker(
            layout(rowGroup(0, columnChunk("id", 100, 50), columnChunk("price", 150, 50))),
            collectInto(scheduled));
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "price");

    singleRowGroupTracker.onSingleRead(0, 120);

    assertThat(scheduled).isEmpty();
  }

  @Test
  void onSingleRead_footerReadAfterReadBeforeFirstRowGroup_schedulesRowGroupDataRanges() {
    RowGroupPrefetchTracker singleRowGroupTracker =
        newTracker(layout(rowGroup(0, columnChunk("id", 100, 50))), collectInto(scheduled));
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    singleRowGroupTracker.onSingleRead(0, 4);

    singleRowGroupTracker.onSingleRead(900, 16);

    assertThat(scheduled).containsExactly(Range.closedOpen(100L, 150L));
  }

  @Test
  void onSingleRead_readBetweenLastRowGroupAndFooter_schedulesNothing() {
    RowGroupPrefetchTracker trackerWithIndexRegion = singleRowGroupTrackerWithFooterAt(800);
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");

    trackerWithIndexRegion.onSingleRead(200, 16);

    assertThat(scheduled).isEmpty();
  }

  @Test
  void onSingleRead_footerReadAfterReadBetweenLastRowGroupAndFooter_schedulesRowGroupDataRanges() {
    RowGroupPrefetchTracker trackerWithIndexRegion = singleRowGroupTrackerWithFooterAt(800);
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    trackerWithIndexRegion.onSingleRead(200, 16);

    trackerWithIndexRegion.onSingleRead(900, 16);

    assertThat(scheduled).containsExactly(Range.closedOpen(100L, 150L));
  }

  @Test
  void onSingleRead_readRunningIntoTheFooter_schedulesRowGroupDataRanges() {
    RowGroupPrefetchTracker trackerWithIndexRegion = singleRowGroupTrackerWithFooterAt(800);
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");

    trackerWithIndexRegion.onSingleRead(790, 20);

    assertThat(scheduled).containsExactly(Range.closedOpen(100L, 150L));
  }

  @Test
  void onSingleRead_tailReadHoldingDataPagesAndFooter_countsAsFooterRead() {
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    accessHistory.recordFileOutcome(
        SCHEMA_FINGERPRINT,
        itemId("other1.parquet"),
        SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);

    tracker.onSingleRead(380, 100);
    tracker.onClose();

    assertThat(scheduled)
        .containsExactly(Range.closedOpen(150L, 170L), Range.closedOpen(350L, 370L))
        .inOrder();
    assertThat(accessHistory.getDataColumns(SCHEMA_FINGERPRINT)).isEmpty();
    assertThat(accessHistory.shouldSpeculateAtFooter(SCHEMA_FINGERPRINT)).isFalse();
  }

  @Test
  void onSingleRead_dataReadAfterTailRead_recordsDataColumn() {
    tracker.onSingleRead(380, 100);

    tracker.onSingleRead(420, 30);

    assertThat(accessHistory.getDataColumns(SCHEMA_FINGERPRINT)).containsExactly("value");
  }

  @Test
  void onSingleRead_readEndingWhereTheFooterStarts_schedulesNothing() {
    RowGroupPrefetchTracker trackerWithIndexRegion = singleRowGroupTrackerWithFooterAt(800);
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");

    trackerWithIndexRegion.onSingleRead(790, 10);

    assertThat(scheduled).isEmpty();
  }

  @Test
  void onSingleRead_footerReadOfFileWithoutRowGroups_schedulesNothing() {
    RowGroupPrefetchTracker emptyFileTracker = newTracker(layout(), collectInto(scheduled));

    emptyFileTracker.onSingleRead(900, 16);

    assertThat(scheduled).isEmpty();
  }

  @Test
  void onClose_emptyFileWithNoRowGroups_doesNotRecordFooterRejected() {
    for (int i = 0; i < 2; i++) {
      RowGroupPrefetchTracker emptyFileTracker =
          newTracker(layout(), RowGroupPrefetchTrackerTest::acceptAll);
      emptyFileTracker.onSingleRead(900, 16);
      emptyFileTracker.onClose();
    }

    assertThat(accessHistory.shouldSpeculateAtFooter(SCHEMA_FINGERPRINT)).isTrue();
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
  void onClose_afterDictionaryPageRead_recordsDictionaryColumnAndDictRejectedOutcome() {
    accessHistory.recordFileOutcome(
        SCHEMA_FINGERPRINT,
        itemId("other1.parquet"),
        SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);
    tracker.onSingleRead(150, 20);

    tracker.onClose();

    assertThat(accessHistory.getDictionaryColumns(SCHEMA_FINGERPRINT)).containsExactly("category");
    assertThat(accessHistory.shouldSpeculateOnDictionary(SCHEMA_FINGERPRINT)).isFalse();
    assertThat(accessHistory.shouldSpeculateAtFooter(SCHEMA_FINGERPRINT)).isTrue();
  }

  @Test
  void onClose_withoutAnyRowGroupRead_recordsFooterRejectedOutcome() {
    accessHistory.recordFileOutcome(
        SCHEMA_FINGERPRINT,
        itemId("other2.parquet"),
        SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
    tracker.onSingleRead(900, 16);

    tracker.onClose();

    assertThat(accessHistory.shouldSpeculateAtFooter(SCHEMA_FINGERPRINT)).isFalse();
    assertThat(accessHistory.shouldSpeculateOnDictionary(SCHEMA_FINGERPRINT)).isTrue();
  }

  @Test
  void onClose_afterCoveredDictionaryReadThatReturnedNoBytes_recordsFooterRejectedOutcome() {
    accessHistory.recordFileOutcome(
        SCHEMA_FINGERPRINT,
        itemId("other1.parquet"),
        SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    tracker.onSingleRead(900, 16);
    tracker.onBeforeSingleRead(150, 20);

    tracker.onClose();

    assertThat(accessHistory.shouldSpeculateAtFooter(SCHEMA_FINGERPRINT)).isFalse();
  }

  @Test
  void onClose_calledTwice_recordsOutcomeOnlyOnce() {
    tracker.onSingleRead(900, 16);

    tracker.onClose();
    tracker.onClose();

    assertThat(accessHistory.shouldSpeculateAtFooter(SCHEMA_FINGERPRINT)).isTrue();
  }

  @Test
  void onSingleRead_dataPageRead_recordsSurvivedImmediatelyBeforeClose() {
    closeDictionaryGate();
    accessHistory.recordFileOutcome(
        SCHEMA_FINGERPRINT,
        itemId("other3.parquet"),
        SchemaAccessHistory.FileFilterOutcome.SURVIVED);
    assertThat(accessHistory.shouldSpeculateOnDictionary(SCHEMA_FINGERPRINT)).isFalse();

    tracker.onSingleRead(100, 16);

    assertThat(accessHistory.shouldSpeculateOnDictionary(SCHEMA_FINGERPRINT)).isTrue();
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

  @Test
  void onSingleRead_firstDataReadOfRowGroup_prefetchesNextRowGroupWhoseDictionaryWasRead() {
    tracker = warmThreeRowGroupTracker();
    readDictionariesOf(0, 2);
    scheduled.clear();

    tracker.onSingleRead(100, 16);

    assertThat(scheduled).containsExactly(Range.closedOpen(500L, 550L));
  }

  @Test
  void onSingleRead_moreReadsInTheSameRowGroup_prefetchNextRowGroupOnlyOnce() {
    tracker = warmThreeRowGroupTracker();
    readDictionariesOf(0, 1, 2);
    tracker.onSingleRead(100, 16);
    scheduled.clear();

    tracker.onSingleRead(116, 34);
    tracker.onSingleRead(170, 30);

    assertThat(scheduled).isEmpty();
  }

  @Test
  void onSingleRead_filterRejectedPrefetchedRowGroup_discardsItAndPrefetchesNext() {
    tracker = warmThreeRowGroupTracker();
    readDictionariesOf(0, 1, 2);
    assertThat(scheduled).contains(Range.closedOpen(100L, 150L));
    scheduled.clear();

    tracker.onSingleRead(300, 16);

    assertThat(discarded).containsExactly(Range.closedOpen(100L, 300L));
    assertThat(scheduled).containsExactly(Range.closedOpen(500L, 550L));
  }

  @Test
  void onSingleRead_dataReadOfLastCheckedRowGroup_prefetchesNothing() {
    tracker = warmThreeRowGroupTracker();
    readDictionariesOf(0, 1);
    tracker.onSingleRead(100, 16);
    scheduled.clear();

    tracker.onSingleRead(300, 16);

    assertThat(scheduled).isEmpty();
  }

  @Test
  void onSingleRead_dataReadWithoutDictionaryReads_prefetchesNothing() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");

    tracker.onSingleRead(100, 16);

    assertThat(scheduled).isEmpty();
  }

  @Test
  void onSingleRead_nextRowGroupRefusedByCacheBefore_triesItAgain() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    List<Range<Long>> refused = new ArrayList<>();
    tracker =
        newTracker(
            twoRowGroupLayout,
            ranges -> {
              refused.addAll(ranges);
              return false;
            });
    readDictionariesOf(0, 1);
    refused.clear();

    tracker.onSingleRead(100, 16);

    assertThat(refused).containsExactly(Range.closedOpen(300L, 350L));
  }

  @Test
  void onVectoredRead_dataRead_returnsNextRowGroupWithoutSchedulingIt() {
    tracker = warmThreeRowGroupTracker();
    readDictionariesOf(0, 1, 2);
    scheduled.clear();

    Optional<RowGroupPrefetch> next = tracker.onVectoredRead(ImmutableList.of(range(100, 50)));

    assertThat(next.orElseThrow().getRanges()).containsExactly(Range.closedOpen(300L, 350L));
    assertThat(scheduled).isEmpty();
  }

  @Test
  void onVectoredRead_nextRowGroupAlreadyReturned_doesNotReturnItAgain() {
    tracker = warmThreeRowGroupTracker();
    readDictionariesOf(0, 1, 2);
    Optional<RowGroupPrefetch> unused = tracker.onVectoredRead(ImmutableList.of(range(100, 50)));

    Optional<RowGroupPrefetch> next = tracker.onVectoredRead(ImmutableList.of(range(170, 30)));

    assertThat(next.isPresent()).isFalse();
  }

  @Test
  void onVectoredRead_dataReadOfLastCheckedRowGroup_returnsNothing() {
    tracker = warmThreeRowGroupTracker();
    readDictionariesOf(0);

    Optional<RowGroupPrefetch> next = tracker.onVectoredRead(ImmutableList.of(range(100, 50)));

    assertThat(next.isPresent()).isFalse();
  }

  @Test
  void onSingleRead_dictionaryReadOfReturnedRowGroup_doesNotPrefetchItTwice() {
    tracker = warmThreeRowGroupTracker();
    readDictionariesOf(0, 1);
    Optional<RowGroupPrefetch> unused = tracker.onVectoredRead(ImmutableList.of(range(100, 50)));
    scheduled.clear();

    readDictionariesOf(1);

    assertThat(scheduled).isEmpty();
  }

  @Test
  void onVectoredRead_historyClearedMidStream_stillDiscardsPassedRowGroups() {
    tracker = warmThreeRowGroupTracker();
    readDictionariesOf(0, 1);
    // Settles the last dictionary read, so the next read does not learn the column again.
    tracker.onSingleRead(900, 16);
    accessHistory.invalidateAll();

    Optional<RowGroupPrefetch> unused = tracker.onVectoredRead(ImmutableList.of(range(300, 50)));

    assertThat(discarded).containsExactly(Range.closedOpen(100L, 300L));
  }

  @Test
  void onSingleRead_startsAtLaterRowGroup_doesNotDiscardEarlierUntouchedRowGroups() {
    tracker = warmThreeRowGroupTracker();

    tracker.onSingleRead(500, 16);

    assertThat(discarded).isEmpty();
  }

  @Test
  void onSingleRead_dictionaryGateClosed_discardsPassedButSkipsNextRowGroup() {
    tracker = warmThreeRowGroupTracker();
    readDictionariesOf(0, 1, 2);
    closeDictionaryGate();
    scheduled.clear();

    tracker.onSingleRead(300, 16);

    assertThat(discarded).containsExactly(Range.closedOpen(100L, 300L));
    assertThat(scheduled).isEmpty();
  }

  @Test
  void onVectoredRead_dictionaryGateClosed_discardsPassedButReturnsEmpty() {
    tracker = warmThreeRowGroupTracker();
    readDictionariesOf(0, 1, 2);
    closeDictionaryGate();
    scheduled.clear();

    Optional<RowGroupPrefetch> next = tracker.onVectoredRead(ImmutableList.of(range(300, 50)));

    assertThat(discarded).containsExactly(Range.closedOpen(100L, 300L));
    assertThat(next.isPresent()).isFalse();
    assertThat(scheduled).isEmpty();
  }

  @Test
  void onVectoredRead_dataAndLaterDictionaryInOneCall_defersLaterRowGroupDataPrefetch() {
    tracker = warmThreeRowGroupTracker();
    // Prime dictionary tracking so row group 1's dictionary page is already attempted.
    readDictionariesOf(0);
    scheduled.clear();

    Optional<RowGroupPrefetch> next =
        tracker.onVectoredRead(ImmutableList.of(range(100, 50), range(350, 20)));

    assertThat(scheduled).isEmpty();
    assertThat(next.orElseThrow().getRowGroup().getIndex()).isEqualTo(1);
    assertThat(next.orElseThrow().getRanges()).containsExactly(Range.closedOpen(300L, 350L));
  }

  /**
   * Returns a tracker for three row groups that knows {@code id} is read and filtered by category.
   */
  private RowGroupPrefetchTracker warmThreeRowGroupTracker() {
    accessHistory.recordDataAccess(SCHEMA_FINGERPRINT, "id");
    accessHistory.recordDictionaryAccess(SCHEMA_FINGERPRINT, "category");
    ParquetFileLayout fileLayout =
        layout(
            rowGroup(
                0,
                columnChunk("id", 100, 50),
                dictionaryEncodedColumnChunk("category", 150, 50, 170)),
            rowGroup(
                1,
                columnChunk("id", 300, 50),
                dictionaryEncodedColumnChunk("category", 350, 50, 370)),
            rowGroup(
                2,
                columnChunk("id", 500, 50),
                dictionaryEncodedColumnChunk("category", 550, 50, 570)));
    return newTracker(fileLayout, collectInto(scheduled));
  }

  private void readDictionariesOf(int... rowGroupIndices) {
    for (int rowGroupIndex : rowGroupIndices) {
      tracker.onSingleRead(150 + 200L * rowGroupIndex, 20);
    }
  }

  private RowGroupPrefetchTracker newTracker(
      ParquetFileLayout fileLayout, RowGroupPrefetchTracker.RangeScheduler scheduler) {
    return newTracker(fileLayout, RowGroupPrefetchTrackerTest::alwaysCovered, scheduler);
  }

  private RowGroupPrefetchTracker newTracker(
      ParquetFileLayout fileLayout,
      RowGroupPrefetchTracker.RangeCoverageChecker coverageChecker,
      RowGroupPrefetchTracker.RangeScheduler scheduler) {
    return new RowGroupPrefetchTracker(
        fileLayout,
        ITEM_ID,
        accessHistory,
        coverageChecker,
        scheduler,
        (start, end) -> discarded.add(Range.closedOpen(start, end)));
  }

  private void closeFooterGate() {
    accessHistory.recordFileOutcome(
        SCHEMA_FINGERPRINT,
        itemId("other1.parquet"),
        SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
    accessHistory.recordFileOutcome(
        SCHEMA_FINGERPRINT,
        itemId("other2.parquet"),
        SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
  }

  private void closeDictionaryGate() {
    accessHistory.recordFileOutcome(
        SCHEMA_FINGERPRINT,
        itemId("other1.parquet"),
        SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);
    accessHistory.recordFileOutcome(
        SCHEMA_FINGERPRINT,
        itemId("other2.parquet"),
        SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);
  }

  private static GcsItemId itemId(String objectName) {
    return GcsItemId.builder().setBucketName("bucket").setObjectName(objectName).build();
  }

  private static boolean alwaysCovered(long offset, int length) {
    return true;
  }

  private static boolean neverCovered(long offset, int length) {
    return false;
  }

  private static void ignoreDiscard(long startOffset, long endOffset) {}

  private static boolean acceptAll(ImmutableList<Range<Long>> ranges) {
    return true;
  }

  private static RowGroupPrefetchTracker.RangeScheduler collectInto(List<Range<Long>> sink) {
    return ranges -> {
      sink.addAll(ranges);
      return true;
    };
  }

  private RowGroupPrefetchTracker singleRowGroupTrackerWithFooterAt(long footerStartOffset) {
    ParquetFileLayout fileLayout =
        ParquetFileLayout.create(
            SCHEMA_FINGERPRINT,
            ImmutableList.of(rowGroup(0, columnChunk("id", 100, 50))),
            footerStartOffset);
    return newTracker(fileLayout, collectInto(scheduled));
  }

  private static GcsObjectRange range(long offset, int length) {
    return GcsObjectRange.builder()
        .setOffset(offset)
        .setLength(length)
        .setByteBufferFuture(new CompletableFuture<>())
        .build();
  }
}
