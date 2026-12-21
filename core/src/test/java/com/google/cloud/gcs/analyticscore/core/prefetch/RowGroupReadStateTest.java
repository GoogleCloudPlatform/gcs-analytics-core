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
import static com.google.cloud.gcs.analyticscore.core.prefetch.ParquetLayoutFixtures.rowGroup;
import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RowGroupReadStateTest {

  private ParquetRowGroup rowGroupWithTwoDictionaries;
  private ParquetRowGroup rowGroupWithOneDictionary;
  private RowGroupReadState tracker;

  @BeforeEach
  void setUp() {
    rowGroupWithTwoDictionaries =
        rowGroup(
            0,
            columnChunk("id", 100, 50),
            dictionaryEncodedColumnChunk("category", 150, 50, 170),
            dictionaryEncodedColumnChunk("value", 200, 50, 220));
    rowGroupWithOneDictionary =
        rowGroup(
            1,
            columnChunk("id", 300, 50),
            columnChunk("category", 350, 50),
            dictionaryEncodedColumnChunk("value", 400, 50, 420));
    tracker = new RowGroupReadState();
  }

  @Test
  void initialState_hasNoDictionaryReadsAndNegativeOneHighestDataReadIndex() {
    assertThat(tracker.hasDictionaryReads()).isFalse();
    assertThat(tracker.getHighestDataReadIndex()).isEqualTo(-1);
    assertThat(tracker.hasDataRead(0)).isFalse();
    assertThat(tracker.getDictionaryColumnsRead(0)).isEmpty();
  }

  @Test
  void recordDictionaryRead_nullColumnPath_throwsNullPointerException() {
    assertThrows(NullPointerException.class, () -> tracker.recordDictionaryRead(0, null));
  }

  @Test
  void recordDictionaryRead_recordsColumnAndMarksDictionaryReadsPresent() {
    tracker.recordDictionaryRead(0, "category");

    assertThat(tracker.hasDictionaryReads()).isTrue();
    assertThat(tracker.getDictionaryColumnsRead(0)).containsExactly("category");
  }

  @Test
  void recordDictionaryRead_afterDataReadForSameRowGroup_isIgnored() {
    tracker.recordDataRead(0);

    tracker.recordDictionaryRead(0, "category");

    assertThat(tracker.hasDictionaryReads()).isFalse();
    assertThat(tracker.getDictionaryColumnsRead(0)).isEmpty();
  }

  @Test
  void getDictionaryColumnsRead_returnsUnmodifiableSet() {
    tracker.recordDictionaryRead(0, "category");
    Set<String> columns = tracker.getDictionaryColumnsRead(0);

    assertThrows(UnsupportedOperationException.class, () -> columns.add("value"));
  }

  @Test
  void recordDataRead_tracksHighestIndexEvenOutOfOrder() {
    tracker.recordDataRead(2);
    tracker.recordDataRead(0);

    assertThat(tracker.getHighestDataReadIndex()).isEqualTo(2);
    assertThat(tracker.hasDataRead(0)).isTrue();
    assertThat(tracker.hasDataRead(2)).isTrue();
    assertThat(tracker.hasDataRead(1)).isFalse();
  }
}
