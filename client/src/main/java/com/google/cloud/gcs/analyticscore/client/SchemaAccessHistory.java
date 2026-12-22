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
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Remembers which columns were read and how often files survived filtering for each Parquet schema,
 * so that later files with the same schema can prefetch useful ranges and pause when filters skip
 * most files.
 *
 * <p>A column is a data column when its data pages were read. It is a dictionary column when its
 * dictionary page was read on its own, as a row-group filter does. A column can be both.
 *
 * <p>For each schema, the history also tracks two 8-file sliding windows of {@link
 * FileFilterOutcome}: one measuring how often opened files move past the footer check, and one
 * measuring how often files that moved past the footer read data pages. Each gate stays open while
 * fewer than 2 files have been recorded or at least half passed. A file counts once in a window,
 * however many streams open it, and it counts as passed once any of those streams passed. It keeps
 * that result until 8 newer files push it out of the window. So if a schema has at most 8 files and
 * each of them passed once, the gate stays open until {@link #invalidateAll()}, even if later
 * queries on the same files filter out most of them.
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

  /** Outcome of evaluating row-group filters on an opened Parquet stream. */
  public enum FileFilterOutcome {
    /** Stream closed after footer inspection without reading any dictionary or data page. */
    FOOTER_REJECTED,

    /** Stream read one or more dictionary pages, then closed without reading any data page. */
    DICT_REJECTED,

    /** Stream read at least one data page. */
    SURVIVED
  }

  private static final Logger LOG = LoggerFactory.getLogger(SchemaAccessHistory.class);

  @VisibleForTesting static final int MAX_TRACKED_SCHEMAS = 1024;
  @VisibleForTesting static final int MAX_COLUMNS_PER_SCHEMA = 256;
  @VisibleForTesting static final int OUTCOME_WINDOW_SIZE = 8;
  private static final int MIN_OUTCOMES_FOR_GATE = 2;

  private final ConcurrentHashMap<Long, SchemaState> stateBySchema = new ConcurrentHashMap<>();
  private final Object schemaLock = new Object();
  private volatile boolean schemaLimitReached;

  /**
   * Returns an unmodifiable snapshot of the data columns recorded for the schema, or an empty set
   * for an unknown schema.
   */
  public Set<String> getDataColumns(long schemaFingerprint) {
    SchemaState state = stateBySchema.get(schemaFingerprint);
    return state == null ? ImmutableSet.of() : state.dataColumns.get();
  }

  /**
   * Returns an unmodifiable snapshot of the dictionary columns recorded for the schema, or an empty
   * set for an unknown schema.
   */
  public Set<String> getDictionaryColumns(long schemaFingerprint) {
    SchemaState state = stateBySchema.get(schemaFingerprint);
    return state == null ? ImmutableSet.of() : state.dictionaryColumns.get();
  }

  /** Records that the data pages of {@code columnPath} were read. */
  public void recordDataAccess(long schemaFingerprint, String columnPath) {
    checkNotNull(columnPath, "columnPath cannot be null");
    SchemaState state = stateOf(schemaFingerprint);
    if (state != null) {
      recordColumn(state.dataColumns, columnPath);
    }
  }

  /** Records that the dictionary page of {@code columnPath} was read on its own. */
  public void recordDictionaryAccess(long schemaFingerprint, String columnPath) {
    checkNotNull(columnPath, "columnPath cannot be null");
    SchemaState state = stateOf(schemaFingerprint);
    if (state != null) {
      recordColumn(state.dictionaryColumns, columnPath);
    }
  }

  /**
   * Records how far a stream on the file {@code itemId} got past the filters. While the file is in
   * the window, a later stream that gets further replaces the earlier outcome, and a later stream
   * that stops sooner changes nothing. Recording an outcome for an untracked schema consumes a
   * tracked schema slot up to the schema limit.
   */
  public void recordFileOutcome(
      long schemaFingerprint, GcsItemId itemId, FileFilterOutcome outcome) {
    checkNotNull(itemId, "itemId cannot be null");
    checkNotNull(outcome, "outcome cannot be null");
    SchemaState state = stateOf(schemaFingerprint);
    if (state != null) {
      state.recordOutcome(itemId, outcome);
    }
  }

  /**
   * Returns whether prefetching at the footer is allowed for {@code schemaFingerprint}. Stays open
   * while fewer than 2 files have been recorded or at least half of the last 8 files moved past the
   * footer check.
   */
  public boolean shouldSpeculateAtFooter(long schemaFingerprint) {
    SchemaState state = stateBySchema.get(schemaFingerprint);
    return state == null || state.shouldSpeculateAtFooter();
  }

  /**
   * Returns whether prefetching data pages on dictionary reads is allowed for {@code
   * schemaFingerprint}. Stays open while fewer than 2 post-footer files have been recorded or at
   * least half of the last 8 read data pages.
   */
  public boolean shouldSpeculateOnDictionary(long schemaFingerprint) {
    SchemaState state = stateBySchema.get(schemaFingerprint);
    return state == null || state.shouldSpeculateOnDictionary();
  }

  /** Discards all recorded schemas, columns, and outcomes. Concurrent writes may be lost. */
  public void invalidateAll() {
    synchronized (schemaLock) {
      stateBySchema.clear();
      schemaLimitReached = false;
    }
  }

  @Nullable
  private SchemaState stateOf(long schemaFingerprint) {
    // Read before get so a true flag guarantees all tracked schemas are visible.
    boolean limitReached = schemaLimitReached;
    SchemaState existing = stateBySchema.get(schemaFingerprint);
    if (existing != null || limitReached) {
      return existing;
    }
    synchronized (schemaLock) {
      if (stateBySchema.size() >= MAX_TRACKED_SCHEMAS) {
        if (!schemaLimitReached) {
          schemaLimitReached = true;
          LOG.warn(
              "Reached maximum of {} tracked schemas; ignoring additional schemas until"
                  + " invalidated.",
              MAX_TRACKED_SCHEMAS);
        }
        return stateBySchema.get(schemaFingerprint);
      }
      return stateBySchema.computeIfAbsent(schemaFingerprint, ignored -> new SchemaState());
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

  private static final class SchemaState {
    private final AtomicReference<Set<String>> dataColumns =
        new AtomicReference<>(ImmutableSet.of());
    private final AtomicReference<Set<String>> dictionaryColumns =
        new AtomicReference<>(ImmutableSet.of());
    private final OutcomeWindow footerWindow = new OutcomeWindow();
    private final OutcomeWindow dictionaryWindow = new OutcomeWindow();

    synchronized void recordOutcome(GcsItemId itemId, FileFilterOutcome outcome) {
      boolean passedFooter = outcome != FileFilterOutcome.FOOTER_REJECTED;
      footerWindow.record(itemId, passedFooter);
      if (passedFooter) {
        dictionaryWindow.record(itemId, outcome == FileFilterOutcome.SURVIVED);
      }
    }

    synchronized boolean shouldSpeculateAtFooter() {
      return footerWindow.isOpen();
    }

    synchronized boolean shouldSpeculateOnDictionary() {
      return dictionaryWindow.isOpen();
    }
  }

  /** Whether each of the last files passed, in the order the files were first recorded. */
  private static final class OutcomeWindow {
    private final Map<GcsItemId, Boolean> passedByFile = new LinkedHashMap<>();

    void record(GcsItemId itemId, boolean passed) {
      passedByFile.merge(itemId, passed, Boolean::logicalOr);
      if (passedByFile.size() > OUTCOME_WINDOW_SIZE) {
        removeOldestFile();
      }
    }

    boolean isOpen() {
      int passedCount = 0;
      for (boolean passed : passedByFile.values()) {
        if (passed) {
          passedCount++;
        }
      }
      return passedByFile.size() < MIN_OUTCOMES_FOR_GATE || passedCount * 2 >= passedByFile.size();
    }

    private void removeOldestFile() {
      Iterator<GcsItemId> files = passedByFile.keySet().iterator();
      files.next();
      files.remove();
    }
  }
}
