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

import com.google.common.collect.ImmutableSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.Nullable;

/**
 * Remembers which columns were read from files of each Parquet schema, so that the same columns can
 * be fetched ahead of time for a later file with the same schema.
 *
 * <p>A column is a data column when its data pages were read. It is a dictionary column when its
 * dictionary page was read on its own, as a row-group filter does. A column can be both.
 *
 * <p>The history keeps at most 1,024 schemas, and at most 256 data columns and 256 dictionary
 * columns for each schema. Once a limit is reached, additional entries are ignored.
 *
 * <p>This class is thread-safe.
 */
public final class SchemaAccessHistory {

  static final int MAX_TRACKED_SCHEMAS = 1024;
  static final int MAX_COLUMNS_PER_SCHEMA = 256;

  private final ConcurrentHashMap<Long, SchemaColumns> columnsBySchema = new ConcurrentHashMap<>();

  /** Returns the data columns recorded for the schema, or an empty set for an unknown schema. */
  public ImmutableSet<String> getDataColumns(long schemaFingerprint) {
    SchemaColumns columns = columnsBySchema.get(schemaFingerprint);
    return columns == null ? ImmutableSet.of() : ImmutableSet.copyOf(columns.dataColumns);
  }

  /**
   * Returns the dictionary columns recorded for the schema, or an empty set for an unknown schema.
   */
  public ImmutableSet<String> getDictionaryColumns(long schemaFingerprint) {
    SchemaColumns columns = columnsBySchema.get(schemaFingerprint);
    return columns == null ? ImmutableSet.of() : ImmutableSet.copyOf(columns.dictionaryColumns);
  }

  /** Records that the data pages of {@code columnPath} were read. */
  public void recordDataAccess(long schemaFingerprint, String columnPath) {
    SchemaColumns columns = columnsOf(schemaFingerprint);
    if (columns != null) {
      recordColumn(columns.dataColumns, columnPath);
    }
  }

  /** Records that the dictionary page of {@code columnPath} was read on its own. */
  public void recordDictionaryAccess(long schemaFingerprint, String columnPath) {
    SchemaColumns columns = columnsOf(schemaFingerprint);
    if (columns != null) {
      recordColumn(columns.dictionaryColumns, columnPath);
    }
  }

  @Nullable
  private SchemaColumns columnsOf(long schemaFingerprint) {
    SchemaColumns existing = columnsBySchema.get(schemaFingerprint);
    if (existing != null) {
      return existing;
    }
    synchronized (columnsBySchema) {
      if (columnsBySchema.size() >= MAX_TRACKED_SCHEMAS) {
        return columnsBySchema.get(schemaFingerprint);
      }
      return columnsBySchema.computeIfAbsent(schemaFingerprint, ignored -> new SchemaColumns());
    }
  }

  private static void recordColumn(Set<String> columns, String columnPath) {
    if (columns.contains(columnPath)) {
      return;
    }
    synchronized (columns) {
      if (columns.size() < MAX_COLUMNS_PER_SCHEMA) {
        columns.add(columnPath);
      }
    }
  }

  private static final class SchemaColumns {
    private final Set<String> dataColumns = ConcurrentHashMap.newKeySet();
    private final Set<String> dictionaryColumns = ConcurrentHashMap.newKeySet();
  }
}
