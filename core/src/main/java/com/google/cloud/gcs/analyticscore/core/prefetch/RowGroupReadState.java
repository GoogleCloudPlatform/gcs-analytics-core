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

import java.util.Collections;
import java.util.HashSet;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;

/**
 * Tracks which dictionary pages and data pages of each row group a single Parquet stream has read.
 */
final class RowGroupReadState {

  private final Set<Integer> dataTouchedIndices = new HashSet<>();
  private final TreeMap<Integer, Set<String>> dictionaryColumnsByRowGroup = new TreeMap<>();
  private int lowestTouchedIndex = -1;
  // Written by the stream thread only. Volatile, because a prefetch callback reads it on another
  // thread.
  private volatile int highestDataReadIndex = -1;

  /**
   * Records that a dictionary page in {@code rowGroupIndex} was read for {@code columnPath}, unless
   * data pages in that row group have already been read.
   */
  void recordDictionaryRead(int rowGroupIndex, String columnPath) {
    checkNotNull(columnPath, "columnPath cannot be null");
    if (dataTouchedIndices.contains(rowGroupIndex)) {
      return;
    }
    recordTouched(rowGroupIndex);
    dictionaryColumnsByRowGroup
        .computeIfAbsent(rowGroupIndex, unused -> new HashSet<>())
        .add(columnPath);
  }

  /** Records that data pages in {@code rowGroupIndex} were read. */
  void recordDataRead(int rowGroupIndex) {
    dataTouchedIndices.add(rowGroupIndex);
    recordTouched(rowGroupIndex);
    if (rowGroupIndex > highestDataReadIndex) {
      highestDataReadIndex = rowGroupIndex;
    }
  }

  private void recordTouched(int rowGroupIndex) {
    if (lowestTouchedIndex == -1 || rowGroupIndex < lowestTouchedIndex) {
      lowestTouchedIndex = rowGroupIndex;
    }
  }

  /** Returns whether data pages in {@code rowGroupIndex} have been read. */
  boolean hasDataRead(int rowGroupIndex) {
    return dataTouchedIndices.contains(rowGroupIndex);
  }

  /** Returns the columns whose dictionary page has been read in {@code rowGroupIndex}. */
  Set<String> getDictionaryColumnsRead(int rowGroupIndex) {
    Set<String> readColumns = dictionaryColumnsByRowGroup.get(rowGroupIndex);
    return readColumns == null ? Collections.emptySet() : Collections.unmodifiableSet(readColumns);
  }

  /** Returns whether any row group has had a dictionary page read before its data pages. */
  boolean hasDictionaryReads() {
    return !dictionaryColumnsByRowGroup.isEmpty();
  }

  /**
   * Returns the first row group after {@code rowGroupIndex} that has had a dictionary page read. A
   * reader checks the dictionaries of only the row groups that can still match its filter.
   */
  OptionalInt findNextRowGroupWithDictionaryRead(int rowGroupIndex) {
    Integer nextIndex = dictionaryColumnsByRowGroup.higherKey(rowGroupIndex);
    return nextIndex == null ? OptionalInt.empty() : OptionalInt.of(nextIndex);
  }

  /**
   * Returns the lowest row group index whose dictionary or data pages have been read, or {@code -1}
   * if none have been read yet.
   */
  int getLowestTouchedIndex() {
    return lowestTouchedIndex;
  }

  /**
   * Returns the highest row group index whose data pages have been read, or {@code -1}. Safe to
   * call from any thread.
   */
  int getHighestDataReadIndex() {
    return highestDataReadIndex;
  }
}
