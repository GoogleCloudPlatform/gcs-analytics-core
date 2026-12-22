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

package com.google.cloud.gcs.analyticscore.client;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.common.collect.ImmutableList;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.IntConsumer;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SchemaAccessHistoryTest {

  private static final long SCHEMA = 0x1234_5678_9ABC_DEF0L;
  // Differs from SCHEMA only above the low 32 bits.
  private static final long OTHER_SCHEMA = 0x0FED_CBA9_9ABC_DEF0L;
  private static final long CONCURRENCY_TIMEOUT_SECONDS = 10;
  private static final GcsItemId FILE = itemId("file");

  private SchemaAccessHistory history;
  private int newFileCount;

  @BeforeEach
  void createHistory() {
    history = new SchemaAccessHistory();
  }

  @Test
  void getDataColumns_unknownSchema_returnsEmpty() {
    assertThat(history.getDataColumns(SCHEMA)).isEmpty();
  }

  @Test
  void getDictionaryColumns_unknownSchema_returnsEmpty() {
    assertThat(history.getDictionaryColumns(SCHEMA)).isEmpty();
  }

  @Test
  void recordDataAccess_nullColumnPath_throwsNullPointerException() {
    NullPointerException exception =
        assertThrows(NullPointerException.class, () -> history.recordDataAccess(SCHEMA, null));

    assertThat(exception).hasMessageThat().isEqualTo("columnPath cannot be null");
  }

  @Test
  void recordDictionaryAccess_nullColumnPath_throwsNullPointerException() {
    NullPointerException exception =
        assertThrows(
            NullPointerException.class, () -> history.recordDictionaryAccess(SCHEMA, null));

    assertThat(exception).hasMessageThat().isEqualTo("columnPath cannot be null");
  }

  @Test
  void recordDataAccess_nullColumnPath_doesNotConsumeSchemaSlot() {
    for (long schema = 0; schema < SchemaAccessHistory.MAX_TRACKED_SCHEMAS - 1; schema++) {
      history.recordDataAccess(schema, "customer_id");
    }

    assertThrows(NullPointerException.class, () -> history.recordDataAccess(SCHEMA, null));
    history.recordDataAccess(OTHER_SCHEMA, "customer_id");

    assertThat(history.getDataColumns(OTHER_SCHEMA)).containsExactly("customer_id");
  }

  @Test
  void recordDataAccess_nullColumnPathAtSchemaLimit_throwsNullPointerException() {
    for (long schema = 0; schema < SchemaAccessHistory.MAX_TRACKED_SCHEMAS; schema++) {
      history.recordDataAccess(schema, "customer_id");
    }

    assertThrows(NullPointerException.class, () -> history.recordDataAccess(OTHER_SCHEMA, null));
  }

  @Test
  void recordDictionaryAccess_nullColumnPathAtSchemaLimit_throwsNullPointerException() {
    for (long schema = 0; schema < SchemaAccessHistory.MAX_TRACKED_SCHEMAS; schema++) {
      history.recordDataAccess(schema, "customer_id");
    }

    assertThrows(
        NullPointerException.class, () -> history.recordDictionaryAccess(OTHER_SCHEMA, null));
  }

  @Test
  void recordDataAccess_sameColumnTwice_returnsItOnceAsDataColumn() {
    history.recordDataAccess(SCHEMA, "customer_id");
    history.recordDataAccess(SCHEMA, "customer_id");

    assertThat(history.getDataColumns(SCHEMA)).containsExactly("customer_id");
  }

  @Test
  void recordDataAccess_doesNotMakeTheColumnADictionaryColumn() {
    history.recordDataAccess(SCHEMA, "customer_id");

    assertThat(history.getDictionaryColumns(SCHEMA)).isEmpty();
  }

  @Test
  void recordDictionaryAccess_returnsTheColumnAsDictionaryColumn() {
    history.recordDictionaryAccess(SCHEMA, "category");

    assertThat(history.getDictionaryColumns(SCHEMA)).containsExactly("category");
  }

  @Test
  void recordDictionaryAccess_doesNotMakeTheColumnADataColumn() {
    history.recordDictionaryAccess(SCHEMA, "category");

    assertThat(history.getDataColumns(SCHEMA)).isEmpty();
  }

  @Test
  void recordDataAccess_afterDictionaryAccess_tracksColumnAsBothDataAndDictionary() {
    history.recordDictionaryAccess(SCHEMA, "category");

    history.recordDataAccess(SCHEMA, "category");

    assertThat(history.getDictionaryColumns(SCHEMA)).containsExactly("category");
    assertThat(history.getDataColumns(SCHEMA)).containsExactly("category");
  }

  @Test
  void recordDataAccess_otherSchema_isNotReturnedForThisSchema() {
    history.recordDataAccess(OTHER_SCHEMA, "customer_id");

    assertThat(history.getDataColumns(SCHEMA)).isEmpty();
  }

  @Test
  void getDataColumns_returnsSnapshotUnaffectedByLaterWrites() {
    history.recordDataAccess(SCHEMA, "customer_id");
    Set<String> snapshot = history.getDataColumns(SCHEMA);

    history.recordDataAccess(SCHEMA, "price");

    assertThat(snapshot).containsExactly("customer_id");
  }

  @Test
  void getDataColumns_returnsUnmodifiableSet() {
    history.recordDataAccess(SCHEMA, "customer_id");
    Set<String> columns = history.getDataColumns(SCHEMA);

    assertThrows(UnsupportedOperationException.class, () -> columns.add("price"));
  }

  @Test
  void getDictionaryColumns_returnsSnapshotUnaffectedByLaterWrites() {
    history.recordDictionaryAccess(SCHEMA, "category");
    Set<String> snapshot = history.getDictionaryColumns(SCHEMA);

    history.recordDictionaryAccess(SCHEMA, "region");

    assertThat(snapshot).containsExactly("category");
  }

  @Test
  void getDictionaryColumns_returnsUnmodifiableSet() {
    history.recordDictionaryAccess(SCHEMA, "category");
    Set<String> columns = history.getDictionaryColumns(SCHEMA);

    assertThrows(UnsupportedOperationException.class, () -> columns.add("region"));
  }

  @Test
  void signatures_doNotExposeGuavaTypes() {
    ApiSignatureTestUtils.assertNoGuavaTypesInSignatures(
        SchemaAccessHistory.class, SchemaAccessHistory.FileFilterOutcome.class);
  }

  @Test
  void shouldSpeculateAtFooter_unknownSchema_returnsTrue() {
    assertThat(history.shouldSpeculateAtFooter(SCHEMA)).isTrue();
  }

  @Test
  void shouldSpeculateOnDictionary_unknownSchema_returnsTrue() {
    assertThat(history.shouldSpeculateOnDictionary(SCHEMA)).isTrue();
  }

  @Test
  void recordFileOutcome_nullOutcome_throwsNullPointerException() {
    NullPointerException exception =
        assertThrows(
            NullPointerException.class, () -> history.recordFileOutcome(SCHEMA, FILE, null));

    assertThat(exception).hasMessageThat().isEqualTo("outcome cannot be null");
  }

  @Test
  void recordFileOutcome_nullOutcome_doesNotConsumeSchemaSlot() {
    for (long schema = 0; schema < SchemaAccessHistory.MAX_TRACKED_SCHEMAS - 1; schema++) {
      history.recordDataAccess(schema, "customer_id");
    }

    assertThrows(NullPointerException.class, () -> history.recordFileOutcome(SCHEMA, FILE, null));
    history.recordDataAccess(OTHER_SCHEMA, "customer_id");

    assertThat(history.getDataColumns(OTHER_SCHEMA)).containsExactly("customer_id");
  }

  @Test
  void shouldSpeculateAtFooter_singleRejection_staysOpen() {
    recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);

    assertThat(history.shouldSpeculateAtFooter(SCHEMA)).isTrue();
  }

  @Test
  void shouldSpeculateAtFooter_halfPassedFooter_staysOpen() {
    recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
    recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);

    assertThat(history.shouldSpeculateAtFooter(SCHEMA)).isTrue();
  }

  @Test
  void shouldSpeculateAtFooter_mostlyFooterRejected_closesAndRecoversInSlidingWindow() {
    recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
    recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
    assertThat(history.shouldSpeculateAtFooter(SCHEMA)).isFalse();

    for (int i = 0; i < SchemaAccessHistory.OUTCOME_WINDOW_SIZE; i++) {
      recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
    }
    for (int i = 0; i < 3; i++) {
      recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.SURVIVED);
    }
    assertThat(history.shouldSpeculateAtFooter(SCHEMA)).isFalse();

    recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.SURVIVED);

    assertThat(history.shouldSpeculateAtFooter(SCHEMA)).isTrue();
  }

  @Test
  void shouldSpeculateOnDictionary_footerRejectionsDoNotAffectDictionaryGate() {
    for (int i = 0; i < SchemaAccessHistory.OUTCOME_WINDOW_SIZE; i++) {
      recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
    }

    assertThat(history.shouldSpeculateAtFooter(SCHEMA)).isFalse();
    assertThat(history.shouldSpeculateOnDictionary(SCHEMA)).isTrue();
  }

  @Test
  void shouldSpeculateOnDictionary_singleDictRejection_staysOpen() {
    recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);

    assertThat(history.shouldSpeculateOnDictionary(SCHEMA)).isTrue();
  }

  @Test
  void shouldSpeculateOnDictionary_halfSurvived_staysOpen() {
    recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);
    recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.SURVIVED);

    assertThat(history.shouldSpeculateOnDictionary(SCHEMA)).isTrue();
  }

  @Test
  void shouldSpeculateOnDictionary_mostlyDictRejected_closesAndRecoversInSlidingWindow() {
    for (int i = 0; i < SchemaAccessHistory.OUTCOME_WINDOW_SIZE; i++) {
      recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);
    }
    assertThat(history.shouldSpeculateAtFooter(SCHEMA)).isTrue();
    assertThat(history.shouldSpeculateOnDictionary(SCHEMA)).isFalse();

    for (int i = 0; i < 3; i++) {
      recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.SURVIVED);
    }
    assertThat(history.shouldSpeculateOnDictionary(SCHEMA)).isFalse();

    recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.SURVIVED);

    assertThat(history.shouldSpeculateOnDictionary(SCHEMA)).isTrue();
  }

  @Test
  void recordFileOutcome_otherSchema_doesNotAffectThisSchema() {
    recordNewFile(OTHER_SCHEMA, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
    recordNewFile(OTHER_SCHEMA, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);

    assertThat(history.shouldSpeculateAtFooter(OTHER_SCHEMA)).isFalse();
    assertThat(history.shouldSpeculateAtFooter(SCHEMA)).isTrue();
  }

  @Test
  void recordFileOutcome_afterSchemaLimitReached_ignoresUntrackedSchema() {
    for (long schema = 0; schema < SchemaAccessHistory.MAX_TRACKED_SCHEMAS; schema++) {
      history.recordDataAccess(schema, "customer_id");
    }

    recordNewFile(OTHER_SCHEMA, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
    recordNewFile(OTHER_SCHEMA, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);

    assertThat(history.shouldSpeculateAtFooter(OTHER_SCHEMA)).isTrue();
  }

  @Test
  void invalidateAll_resetsClosedGates() {
    recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
    recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
    recordNewFile(OTHER_SCHEMA, SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);
    recordNewFile(OTHER_SCHEMA, SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);

    history.invalidateAll();

    assertThat(history.shouldSpeculateAtFooter(SCHEMA)).isTrue();
    assertThat(history.shouldSpeculateOnDictionary(OTHER_SCHEMA)).isTrue();
  }

  @Test
  void recordFileOutcome_concurrentStreamsOnTheSameFiles_keepsTheFurthestOutcomeOfEachFile()
      throws Exception {
    SchemaAccessHistory.FileFilterOutcome[] outcomes =
        SchemaAccessHistory.FileFilterOutcome.values();
    int files = SchemaAccessHistory.OUTCOME_WINDOW_SIZE;
    for (int round = 0; round < 200; round++) {
      long schema = round;
      runConcurrently(
          outcomes.length,
          worker -> {
            for (int file = 0; file < files; file++) {
              history.recordFileOutcome(schema, itemId("shared_" + file), outcomes[worker]);
            }
          });

      // Every file survived, so each gate closes on exactly the fifth new rejection.
      recordNewFiles(schema, 4, SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);
      assertThat(history.shouldSpeculateOnDictionary(schema)).isTrue();
      recordNewFiles(schema, 1, SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);
      assertThat(history.shouldSpeculateOnDictionary(schema)).isFalse();
      recordNewFiles(schema, 4, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
      assertThat(history.shouldSpeculateAtFooter(schema)).isTrue();
      recordNewFiles(schema, 1, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
      assertThat(history.shouldSpeculateAtFooter(schema)).isFalse();
    }
  }

  @Test
  void recordFileOutcome_nullItemId_throwsNullPointerException() {
    NullPointerException exception =
        assertThrows(
            NullPointerException.class,
            () ->
                history.recordFileOutcome(
                    SCHEMA, null, SchemaAccessHistory.FileFilterOutcome.SURVIVED));

    assertThat(exception).hasMessageThat().isEqualTo("itemId cannot be null");
  }

  @Test
  void recordFileOutcome_footerOnlyStreamThenDataStreamPerFile_keepsFooterGateOpen() {
    for (int file = 0; file < SchemaAccessHistory.OUTCOME_WINDOW_SIZE; file++) {
      GcsItemId itemId = itemId("file_" + file);
      history.recordFileOutcome(
          SCHEMA, itemId, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
      assertThat(history.shouldSpeculateAtFooter(SCHEMA)).isTrue();

      history.recordFileOutcome(SCHEMA, itemId, SchemaAccessHistory.FileFilterOutcome.SURVIVED);
    }
  }

  @Test
  void recordFileOutcome_sameFileStopsSoonerLater_keepsEarlierOutcome() {
    recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);
    history.recordFileOutcome(SCHEMA, FILE, SchemaAccessHistory.FileFilterOutcome.SURVIVED);

    history.recordFileOutcome(SCHEMA, FILE, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
    history.recordFileOutcome(SCHEMA, FILE, SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);

    assertThat(history.shouldSpeculateAtFooter(SCHEMA)).isTrue();
    assertThat(history.shouldSpeculateOnDictionary(SCHEMA)).isTrue();
  }

  @Test
  void recordFileOutcome_sameFileSurvivesAfterDictRejection_reopensDictionaryGate() {
    recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);
    history.recordFileOutcome(SCHEMA, FILE, SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);
    assertThat(history.shouldSpeculateOnDictionary(SCHEMA)).isFalse();

    history.recordFileOutcome(SCHEMA, FILE, SchemaAccessHistory.FileFilterOutcome.SURVIVED);

    assertThat(history.shouldSpeculateOnDictionary(SCHEMA)).isTrue();
  }

  @Test
  void recordFileOutcome_twoGenerationsOfOneObject_countAsTwoFiles() {
    history.recordFileOutcome(
        SCHEMA, itemId("file", 1L), SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
    history.recordFileOutcome(
        SCHEMA, itemId("file", 2L), SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);

    assertThat(history.shouldSpeculateAtFooter(SCHEMA)).isFalse();
  }

  @Test
  void shouldSpeculateAtFooter_survivedOutcomesAgeOutOfSlidingWindow_closesGate() {
    for (int i = 0; i < SchemaAccessHistory.OUTCOME_WINDOW_SIZE; i++) {
      recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.SURVIVED);
    }
    for (int i = 0; i < 4; i++) {
      recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
    }
    assertThat(history.shouldSpeculateAtFooter(SCHEMA)).isTrue();

    recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);

    assertThat(history.shouldSpeculateAtFooter(SCHEMA)).isFalse();
  }

  @Test
  void shouldSpeculateOnDictionary_survivedOutcomesAgeOutOfSlidingWindow_closesGate() {
    for (int i = 0; i < SchemaAccessHistory.OUTCOME_WINDOW_SIZE; i++) {
      recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.SURVIVED);
    }
    for (int i = 0; i < 4; i++) {
      recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);
    }
    assertThat(history.shouldSpeculateOnDictionary(SCHEMA)).isTrue();

    recordNewFile(SCHEMA, SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);

    assertThat(history.shouldSpeculateOnDictionary(SCHEMA)).isFalse();
  }

  @Test
  void recordDataAccess_moreColumnsThanTheLimit_keepsFirstColumnsAndIgnoresRest() {
    for (int index = 0; index < SchemaAccessHistory.MAX_COLUMNS_PER_SCHEMA + 50; index++) {
      history.recordDataAccess(SCHEMA, "column_" + index);
    }

    ImmutableList<String> expected =
        IntStream.range(0, SchemaAccessHistory.MAX_COLUMNS_PER_SCHEMA)
            .mapToObj(index -> "column_" + index)
            .collect(toImmutableList());
    assertThat(history.getDataColumns(SCHEMA)).containsExactlyElementsIn(expected);
  }

  @Test
  void recordDictionaryAccess_moreColumnsThanTheLimit_keepsFirstColumnsAndIgnoresRest() {
    for (int index = 0; index < SchemaAccessHistory.MAX_COLUMNS_PER_SCHEMA + 50; index++) {
      history.recordDictionaryAccess(SCHEMA, "column_" + index);
    }

    ImmutableList<String> expected =
        IntStream.range(0, SchemaAccessHistory.MAX_COLUMNS_PER_SCHEMA)
            .mapToObj(index -> "column_" + index)
            .collect(toImmutableList());
    assertThat(history.getDictionaryColumns(SCHEMA)).containsExactlyElementsIn(expected);
  }

  @Test
  void recordDataAndDictionaryAccess_sameSchema_haveIndependentColumnLimits() {
    for (int index = 0; index < SchemaAccessHistory.MAX_COLUMNS_PER_SCHEMA; index++) {
      history.recordDataAccess(SCHEMA, "data_" + index);
      history.recordDictionaryAccess(SCHEMA, "dict_" + index);
    }

    assertThat(history.getDataColumns(SCHEMA)).hasSize(SchemaAccessHistory.MAX_COLUMNS_PER_SCHEMA);
    assertThat(history.getDictionaryColumns(SCHEMA))
        .hasSize(SchemaAccessHistory.MAX_COLUMNS_PER_SCHEMA);
  }

  @Test
  void recordDataAccess_moreSchemasThanTheLimit_keepsFirstSchemasAndIgnoresRest() {
    int schemaCount = SchemaAccessHistory.MAX_TRACKED_SCHEMAS + 50;
    for (long schema = 0; schema < schemaCount; schema++) {
      history.recordDataAccess(schema, "customer_id");
    }

    ImmutableList<Long> trackedSchemas =
        LongStream.range(0, schemaCount)
            .filter(schema -> !history.getDataColumns(schema).isEmpty())
            .boxed()
            .collect(toImmutableList());
    ImmutableList<Long> expected =
        LongStream.range(0, SchemaAccessHistory.MAX_TRACKED_SCHEMAS)
            .boxed()
            .collect(toImmutableList());
    assertThat(trackedSchemas).containsExactlyElementsIn(expected);
  }

  @Test
  void recordDictionaryAccess_afterSchemaLimitReached_ignoresNewSchema() {
    for (long schema = 0; schema < SchemaAccessHistory.MAX_TRACKED_SCHEMAS; schema++) {
      history.recordDataAccess(schema, "customer_id");
    }

    history.recordDictionaryAccess(OTHER_SCHEMA, "category");

    assertThat(history.getDictionaryColumns(OTHER_SCHEMA)).isEmpty();
  }

  @Test
  void recordDataAccess_afterSchemaLimitReached_stillRecordsNewColumnsForTrackedSchema() {
    for (long schema = 0; schema < SchemaAccessHistory.MAX_TRACKED_SCHEMAS; schema++) {
      history.recordDataAccess(schema, "customer_id");
    }

    history.recordDataAccess(0L, "price");

    assertThat(history.getDataColumns(0L)).containsExactly("customer_id", "price");
  }

  @Test
  void invalidateAll_clearsRecordedSchemasAndAllowsTrackingNewSchemas() {
    for (long schema = 0; schema <= SchemaAccessHistory.MAX_TRACKED_SCHEMAS; schema++) {
      history.recordDataAccess(schema, "customer_id");
    }
    history.recordDictionaryAccess(0L, "category");

    history.invalidateAll();
    history.recordDataAccess(OTHER_SCHEMA, "price");

    assertThat(history.getDataColumns(0L)).isEmpty();
    assertThat(history.getDictionaryColumns(0L)).isEmpty();
    assertThat(history.getDataColumns(OTHER_SCHEMA)).containsExactly("price");
  }

  @Test
  void recordDataAccess_concurrentWritesPastColumnLimit_respectsLimit() throws Exception {
    runConcurrently(
        8,
        worker -> {
          for (int index = 0; index < SchemaAccessHistory.MAX_COLUMNS_PER_SCHEMA; index++) {
            history.recordDataAccess(SCHEMA, "w" + worker + "_col_" + index);
          }
        });

    assertThat(history.getDataColumns(SCHEMA)).hasSize(SchemaAccessHistory.MAX_COLUMNS_PER_SCHEMA);
  }

  @Test
  void recordDataAccess_concurrentWritesPastSchemaLimit_respectsLimit() throws Exception {
    int threads = 8;
    int schemasPerThread = SchemaAccessHistory.MAX_TRACKED_SCHEMAS;

    runConcurrently(
        threads,
        worker -> {
          long base = (long) worker * schemasPerThread;
          for (int index = 0; index < schemasPerThread; index++) {
            history.recordDataAccess(base + index, "customer_id");
          }
        });

    long trackedSchemas =
        LongStream.range(0, (long) threads * schemasPerThread)
            .filter(schema -> !history.getDataColumns(schema).isEmpty())
            .count();
    assertThat(trackedSchemas).isEqualTo(SchemaAccessHistory.MAX_TRACKED_SCHEMAS);
  }

  @Test
  void recordDataAccess_concurrentWritesOverlappingSchemasPastLimit_preservesAllWorkerColumns()
      throws Exception {
    int threads = 8;
    int schemaCount = SchemaAccessHistory.MAX_TRACKED_SCHEMAS + 50;
    ImmutableList<String> expectedColumns =
        IntStream.range(0, threads).mapToObj(worker -> "w" + worker).collect(toImmutableList());

    runConcurrently(
        threads,
        worker -> {
          String column = "w" + worker;
          for (long schema = 0; schema < schemaCount; schema++) {
            history.recordDataAccess(schema, column);
          }
        });

    ImmutableList<Long> trackedSchemas =
        LongStream.range(0, schemaCount)
            .filter(schema -> !history.getDataColumns(schema).isEmpty())
            .boxed()
            .collect(toImmutableList());
    assertThat(trackedSchemas).hasSize(SchemaAccessHistory.MAX_TRACKED_SCHEMAS);
    for (long schema : trackedSchemas) {
      assertThat(history.getDataColumns(schema)).containsExactlyElementsIn(expectedColumns);
    }
  }

  @Test
  void invalidateAll_concurrentWithReadsAndWrites_keepsSchemasBoundedAndRecovers()
      throws Exception {
    int schemaCount = SchemaAccessHistory.MAX_TRACKED_SCHEMAS + 50;

    runConcurrently(
        8,
        worker -> {
          if (worker == 0) {
            for (int round = 0; round < 50; round++) {
              history.invalidateAll();
            }
          } else if (worker <= 2) {
            for (long schema = 0; schema < schemaCount; schema++) {
              history.getDataColumns(schema);
              history.getDictionaryColumns(schema);
            }
          } else {
            String column = "w" + worker;
            for (long schema = 0; schema < schemaCount; schema++) {
              history.recordDataAccess(schema, column);
              history.recordDictionaryAccess(schema, column);
            }
          }
        });

    long trackedSchemas =
        LongStream.range(0, schemaCount)
            .filter(
                schema ->
                    !history.getDataColumns(schema).isEmpty()
                        || !history.getDictionaryColumns(schema).isEmpty())
            .count();
    assertThat(trackedSchemas).isAtMost(SchemaAccessHistory.MAX_TRACKED_SCHEMAS);

    history.invalidateAll();
    history.recordDataAccess(OTHER_SCHEMA, "price");
    assertThat(history.getDataColumns(OTHER_SCHEMA)).containsExactly("price");
  }

  private void recordNewFiles(
      long schema, int count, SchemaAccessHistory.FileFilterOutcome outcome) {
    for (int i = 0; i < count; i++) {
      recordNewFile(schema, outcome);
    }
  }

  private void recordNewFile(long schema, SchemaAccessHistory.FileFilterOutcome outcome) {
    history.recordFileOutcome(schema, itemId("new_" + newFileCount++), outcome);
  }

  private static GcsItemId itemId(String objectName) {
    return GcsItemId.builder().setBucketName("bucket").setObjectName(objectName).build();
  }

  private static GcsItemId itemId(String objectName, long generation) {
    return GcsItemId.builder()
        .setBucketName("bucket")
        .setObjectName(objectName)
        .setContentGeneration(generation)
        .build();
  }

  private static void runConcurrently(int threads, IntConsumer task) throws Exception {
    ExecutorService executor = Executors.newFixedThreadPool(threads);
    CountDownLatch ready = new CountDownLatch(threads);
    CountDownLatch start = new CountDownLatch(1);
    try {
      List<Future<?>> futures = new ArrayList<>();
      for (int worker = 0; worker < threads; worker++) {
        int workerId = worker;
        futures.add(
            executor.submit(
                () -> {
                  ready.countDown();
                  start.await();
                  task.accept(workerId);
                  return null;
                }));
      }
      assertThat(ready.await(CONCURRENCY_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      start.countDown();
      for (Future<?> future : futures) {
        future.get(CONCURRENCY_TIMEOUT_SECONDS, TimeUnit.SECONDS);
      }
    } finally {
      executor.shutdownNow();
    }
  }
}
