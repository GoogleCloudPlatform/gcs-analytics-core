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

import static com.google.common.base.Preconditions.checkNotNull;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Remembers which columns were read from files of each Parquet schema, so that the same columns can
 * be fetched ahead of time for a later file with the same schema.
 *
 * <p>A column is a data column when its data pages were read. It is a dictionary column when its
 * dictionary page was read on its own, as a row-group filter does. A column can be both.
 *
 * <p>The history currently keeps at most 1,024 schemas, and at most 256 data columns and 256
 * dictionary columns for each schema. Once a limit is reached, additional entries are ignored until
 * {@link #invalidateAll()} is called. Under concurrent writes, whichever entries arrive first are
 * kept.
 *
 * <p>This class is for internal use by the library and can change without notice.
 *
 * <p>This class is thread-safe.
 */
public final class SchemaAccessHistory {

  private static final Logger LOG = LoggerFactory.getLogger(SchemaAccessHistory.class);

  @VisibleForTesting static final int MAX_TRACKED_SCHEMAS = 1024;
  @VisibleForTesting static final int MAX_COLUMNS_PER_SCHEMA = 256;

  private final ConcurrentHashMap<Long, SchemaColumns> columnsBySchema = new ConcurrentHashMap<>();
  private final Object schemaLock = new Object();
  private volatile boolean schemaLimitReached;

  /**
   * Returns an unmodifiable snapshot of the data columns recorded for the schema, or an empty set
   * for an unknown schema.
   */
  public Set<String> getDataColumns(long schemaFingerprint) {
    SchemaColumns columns = columnsBySchema.get(schemaFingerprint);
    return columns == null ? ImmutableSet.of() : columns.dataColumns.get();
  }

  /**
   * Returns an unmodifiable snapshot of the dictionary columns recorded for the schema, or an empty
   * set for an unknown schema.
   */
  public Set<String> getDictionaryColumns(long schemaFingerprint) {
    SchemaColumns columns = columnsBySchema.get(schemaFingerprint);
    return columns == null ? ImmutableSet.of() : columns.dictionaryColumns.get();
  }

  /** Records that the data pages of {@code columnPath} were read. */
  public void recordDataAccess(long schemaFingerprint, String columnPath) {
    checkNotNull(columnPath, "columnPath cannot be null");
    SchemaColumns columns = columnsOf(schemaFingerprint);
    if (columns != null) {
      recordColumn(columns.dataColumns, columnPath);
    }
  }

  /** Records that the dictionary page of {@code columnPath} was read on its own. */
  public void recordDictionaryAccess(long schemaFingerprint, String columnPath) {
    checkNotNull(columnPath, "columnPath cannot be null");
    SchemaColumns columns = columnsOf(schemaFingerprint);
    if (columns != null) {
      recordColumn(columns.dictionaryColumns, columnPath);
    }
  }

  /** Discards all recorded schemas and columns. Writes concurrent with this call may be lost. */
  public void invalidateAll() {
    synchronized (schemaLock) {
      columnsBySchema.clear();
      schemaLimitReached = false;
    }
  }

  @Nullable
  private SchemaColumns columnsOf(long schemaFingerprint) {
    // Read before get so a true flag guarantees all tracked schemas are visible.
    boolean limitReached = schemaLimitReached;
    SchemaColumns existing = columnsBySchema.get(schemaFingerprint);
    if (existing != null || limitReached) {
      return existing;
    }
    synchronized (schemaLock) {
      if (columnsBySchema.size() >= MAX_TRACKED_SCHEMAS) {
        if (!schemaLimitReached) {
          schemaLimitReached = true;
          LOG.warn(
              "Reached maximum of {} tracked schemas; ignoring additional schemas until"
                  + " invalidated.",
              MAX_TRACKED_SCHEMAS);
        }
        return columnsBySchema.get(schemaFingerprint);
      }
      return columnsBySchema.computeIfAbsent(schemaFingerprint, ignored -> new SchemaColumns());
    }
  }

  private static void recordColumn(AtomicReference<Set<String>> columns, String columnPath) {
    while (true) {
      Set<String> current = columns.get();
      if (current.size() >= MAX_COLUMNS_PER_SCHEMA || current.contains(columnPath)) {
        return;
      }
      Set<String> updated =
          ImmutableSet.<String>builderWithExpectedSize(current.size() + 1)
              .addAll(current)
              .add(columnPath)
              .build();
      if (columns.compareAndSet(current, updated)) {
        return;
      }
    }
  }

  private static final class SchemaColumns {
    private final AtomicReference<Set<String>> dataColumns =
        new AtomicReference<>(ImmutableSet.of());
    private final AtomicReference<Set<String>> dictionaryColumns =
        new AtomicReference<>(ImmutableSet.of());
  }
}
