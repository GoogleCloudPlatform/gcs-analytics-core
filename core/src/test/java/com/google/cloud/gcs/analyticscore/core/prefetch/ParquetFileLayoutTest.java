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
import static com.google.cloud.gcs.analyticscore.core.prefetch.ParquetLayoutFixtures.layout;
import static com.google.cloud.gcs.analyticscore.core.prefetch.ParquetLayoutFixtures.rowGroup;
import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

class ParquetFileLayoutTest {

  @Test
  void create_nullRowGroups_throwsNullPointerException() {
    assertThrows(
        NullPointerException.class,
        () ->
            ParquetFileLayout.create(
                /* schemaFingerprint= */ 7L, null, /* footerStartOffset= */ 1000));
  }

  @Test
  void create_rowGroupIndexDifferentFromPosition_throwsIllegalArgumentException() {
    ImmutableList<ParquetRowGroup> rowGroups =
        ImmutableList.of(rowGroup(1, columnChunk("price", 100, 50)));

    assertThrows(
        IllegalArgumentException.class,
        () ->
            ParquetFileLayout.create(
                /* schemaFingerprint= */ 7L, rowGroups, /* footerStartOffset= */ 1000));
  }

  @Test
  void create_overlappingRowGroups_throwsIllegalArgumentException() {
    ImmutableList<ParquetRowGroup> rowGroups =
        ImmutableList.of(
            rowGroup(0, columnChunk("price", 100, 50)), rowGroup(1, columnChunk("price", 149, 50)));

    assertThrows(
        IllegalArgumentException.class,
        () ->
            ParquetFileLayout.create(
                /* schemaFingerprint= */ 7L, rowGroups, /* footerStartOffset= */ 1000));
  }

  @Test
  void create_rowGroupsOutOfByteOrder_throwsIllegalArgumentException() {
    ImmutableList<ParquetRowGroup> rowGroups =
        ImmutableList.of(
            rowGroup(0, columnChunk("price", 200, 50)), rowGroup(1, columnChunk("price", 100, 50)));

    assertThrows(
        IllegalArgumentException.class,
        () ->
            ParquetFileLayout.create(
                /* schemaFingerprint= */ 7L, rowGroups, /* footerStartOffset= */ 1000));
  }

  @Test
  void getRowGroup_knownIndex_returnsThatRowGroup() {
    ParquetRowGroup second = rowGroup(1, columnChunk("price", 200, 50));
    ParquetFileLayout fileLayout = layout(rowGroup(0, columnChunk("price", 100, 50)), second);

    assertThat(fileLayout.getRowGroup(1)).hasValue(second);
  }

  @Test
  void getRowGroup_negativeIndex_returnsEmpty() {
    ParquetFileLayout fileLayout = layout(rowGroup(0, columnChunk("price", 100, 50)));

    assertThat(fileLayout.getRowGroup(-1)).isEmpty();
  }

  @Test
  void getRowGroup_indexPastLastRowGroup_returnsEmpty() {
    ParquetFileLayout fileLayout = layout(rowGroup(0, columnChunk("price", 100, 50)));

    assertThat(fileLayout.getRowGroup(1)).isEmpty();
  }

  @Test
  void findRowGroupAt_positionInsideRowGroup_returnsThatRowGroup() {
    ParquetRowGroup second = rowGroup(1, columnChunk("price", 200, 50));
    ParquetFileLayout fileLayout = layout(rowGroup(0, columnChunk("price", 100, 50)), second);

    assertThat(fileLayout.findRowGroupAt(225)).hasValue(second);
  }

  @Test
  void findRowGroupAt_positionBetweenRowGroups_returnsEmpty() {
    ParquetFileLayout fileLayout =
        layout(
            rowGroup(0, columnChunk("price", 100, 50)), rowGroup(1, columnChunk("price", 200, 50)));

    assertThat(fileLayout.findRowGroupAt(175)).isEmpty();
  }

  @Test
  void findRowGroupAt_positionOutsideAllRowGroups_returnsEmpty() {
    ParquetFileLayout fileLayout = layout(rowGroup(0, columnChunk("price", 100, 50)));

    assertThat(fileLayout.findRowGroupAt(500)).isEmpty();
  }

  @Test
  void findRowGroupAt_positionBeforeFirstRowGroup_returnsEmpty() {
    ParquetFileLayout fileLayout = layout(rowGroup(0, columnChunk("price", 100, 50)));

    assertThat(fileLayout.findRowGroupAt(4)).isEmpty();
  }

  @Test
  void create_lastRowGroupEndsAfterFooterStart_throwsIllegalArgumentException() {
    ImmutableList<ParquetRowGroup> rowGroups =
        ImmutableList.of(rowGroup(0, columnChunk("price", 100, 50)));

    assertThrows(
        IllegalArgumentException.class,
        () ->
            ParquetFileLayout.create(
                /* schemaFingerprint= */ 7L, rowGroups, /* footerStartOffset= */ 149));
  }

  @Test
  void getFooterStartOffset_returnsTheOffsetGivenAtCreation() {
    ParquetFileLayout fileLayout =
        ParquetFileLayout.create(
            /* schemaFingerprint= */ 7L,
            ImmutableList.of(rowGroup(0, columnChunk("price", 100, 50))),
            /* footerStartOffset= */ 180);

    assertThat(fileLayout.getFooterStartOffset()).isEqualTo(180);
  }

  @Test
  void findRowGroupsInRange_rangeInsideOneRowGroup_returnsThatRowGroup() {
    ParquetRowGroup second = rowGroup(1, columnChunk("price", 200, 50));
    ParquetFileLayout fileLayout = layout(rowGroup(0, columnChunk("price", 100, 50)), second);

    assertThat(fileLayout.findRowGroupsInRange(210, 220)).containsExactly(second);
  }

  @Test
  void findRowGroupsInRange_rangeSpanningTwoRowGroups_returnsBothInByteOrder() {
    ParquetRowGroup first = rowGroup(0, columnChunk("price", 100, 50));
    ParquetRowGroup second = rowGroup(1, columnChunk("price", 200, 50));
    ParquetFileLayout fileLayout = layout(first, second);

    assertThat(fileLayout.findRowGroupsInRange(140, 210)).containsExactly(first, second).inOrder();
  }

  @Test
  void findRowGroupsInRange_rangeStartingBeforeRowGroup_returnsThatRowGroup() {
    ParquetRowGroup first = rowGroup(0, columnChunk("price", 100, 50));
    ParquetFileLayout fileLayout = layout(first);

    assertThat(fileLayout.findRowGroupsInRange(0, 101)).containsExactly(first);
  }

  @Test
  void findRowGroupsInRange_rangeEndingWhereRowGroupStarts_returnsEmpty() {
    ParquetFileLayout fileLayout = layout(rowGroup(0, columnChunk("price", 100, 50)));

    assertThat(fileLayout.findRowGroupsInRange(0, 100)).isEmpty();
  }

  @Test
  void findRowGroupsInRange_rangeStartingWhereRowGroupEnds_returnsEmpty() {
    ParquetFileLayout fileLayout = layout(rowGroup(0, columnChunk("price", 100, 50)));

    assertThat(fileLayout.findRowGroupsInRange(150, 160)).isEmpty();
  }

  @Test
  void findRowGroupsInRange_emptyRangeInsideRowGroup_returnsEmpty() {
    ParquetFileLayout fileLayout = layout(rowGroup(0, columnChunk("price", 100, 50)));

    assertThat(fileLayout.findRowGroupsInRange(120, 120)).isEmpty();
  }

  @Test
  void equals_layoutsWithEqualRowGroups_areEqual() {
    ParquetFileLayout first = layout(rowGroup(0, columnChunk("price", 100, 50)));
    ParquetFileLayout second = layout(rowGroup(0, columnChunk("price", 100, 50)));

    assertThat(first).isEqualTo(second);
  }
}
