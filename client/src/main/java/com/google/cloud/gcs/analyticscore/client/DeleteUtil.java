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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;

/**
 * Shared helpers for deleting objects, directories and bucket contents, used by {@link GcsClient},
 * {@link GcsClientImpl}, {@link GcsFileSystemImpl} and both {@link NamespaceStrategy}
 * implementations.
 */
final class DeleteUtil {

  /** Minimal field projection (name + generation) for recursive delete listings. */
  static final GcsListOptions DELETE_LIST_OPTIONS =
      GcsListOptions.LIST_RECURSIVE.toBuilder()
          .setFields(GcsListOptions.ListField.NAME, GcsListOptions.ListField.GENERATION)
          .build();

  private DeleteUtil() {}

  /** Throws {@link InterruptedIOException} (preserving interrupt status) if interrupted. */
  static void checkNotInterrupted(GcsItemId itemId) throws InterruptedIOException {
    if (Thread.currentThread().isInterrupted()) {
      throw new InterruptedIOException(
          "Interrupted while deleting: " + UriUtil.getStringPath(itemId));
    }
  }

  /** Returns {@code true} if no items or prefixes exist under {@code prefixId}. */
  static boolean isPrefixEmpty(GcsClient gcsClient, GcsItemId prefixId, GcsListOptions baseOptions)
      throws IOException {
    GcsListOptions listOptions = baseOptions;
    while (true) {
      checkNotInterrupted(prefixId);
      GcsListPage<GcsItemInfo> page = gcsClient.listObjectsPage(prefixId, listOptions);
      if (!page.getItems().isEmpty() || !page.getPrefixes().isEmpty()) {
        return false;
      }
      if (!page.hasNextPage()) {
        return true;
      }
      listOptions =
          baseOptions.toBuilder().setPageToken(page.getNextPageToken().orElseThrow()).build();
    }
  }

  /** Deduplicates directory IDs by path and groups them from deepest to shallowest. */
  static Collection<List<GcsItemId>> groupByDepthDescending(List<GcsItemId> dirIds) {
    NavigableMap<Integer, List<GcsItemId>> byDepth = new TreeMap<>(Collections.reverseOrder());
    Set<String> seenPaths = new HashSet<>();
    for (GcsItemId dirId : dirIds) {
      String path = dirId.getObjectName().orElse("");
      if (!path.isEmpty() && seenPaths.add(path)) {
        byDepth
            .computeIfAbsent(UriUtil.directoryDepth(dirId), ignored -> new ArrayList<>())
            .add(dirId);
      }
    }
    return byDepth.values();
  }

  /**
   * Queues deletes of {@code objectIds} on {@code batchExecutor}, grouping up to {@code
   * maxRequestsPerBatch} over HTTP (spread across {@code batchThreads}) and 1 per call over gRPC.
   *
   * <p>When {@code gcsClient} is a {@link GcsClientImpl}, each group passes the shared {@code
   * retryBudget} to {@link GcsClientImpl#deleteObjects(List, DeleteRetryBudget)} so that once any
   * slice uses up its HTTP fallback retry budget on a retryable error, remaining slices skip
   * per-object retries while still attempting every delete once in a batch.
   */
  static void queueObjectDeletes(
      GcsClient gcsClient,
      GcsClientOptions clientOptions,
      BatchExecutor batchExecutor,
      GcsItemId contextId,
      List<GcsItemId> objectIds,
      DeleteRetryBudget retryBudget)
      throws InterruptedIOException {
    checkNotNull(retryBudget, "retryBudget must not be null");
    if (objectIds.isEmpty()) {
      return;
    }
    int batchSize = clientOptions.isGrpcEnabled() ? 1 : clientOptions.getMaxRequestsPerBatch();
    int batchThreads = clientOptions.getBatchThreads();
    if (batchThreads > 0) {
      long spreadSize = ((long) objectIds.size() + batchThreads - 1L) / batchThreads;
      batchSize = (int) Math.max(1L, Math.min(batchSize, spreadSize));
    }
    for (int start = 0; start < objectIds.size(); start += batchSize) {
      checkNotInterrupted(contextId);
      List<GcsItemId> batch =
          List.copyOf(objectIds.subList(start, Math.min(start + batchSize, objectIds.size())));
      batchExecutor.queue(
          () -> {
            // TODO(https://github.com/googleapis/google-cloud-java/issues/12629): Remove this
            // GcsClientImpl dispatch and the retryBudget parameter once Storage#batch() applies
            // retry settings upstream and GcsClientImpl's per-item fallback is removed.
            if (gcsClient instanceof GcsClientImpl) {
              ((GcsClientImpl) gcsClient).deleteObjects(batch, retryBudget);
            } else {
              gcsClient.deleteObjects(batch);
            }
            return null;
          },
          null);
    }
  }

  /** Validates that {@code itemId} is a GCS object ID with a positive generation if present. */
  static void validateDeleteObjectId(GcsItemId itemId) {
    checkNotNull(itemId, "itemId must not be null");
    checkArgument(itemId.isGcsObject(), "Expected a GCS object itemId, but got: %s", itemId);
    Optional<Long> generation = itemId.getContentGeneration();
    checkArgument(
        generation.isEmpty() || generation.get() > 0L,
        "Expected positive contentGeneration for deleteObject, but got: %s",
        generation.orElse(null));
  }

  /** Validates that {@code itemIds} is non-null and every element passes object delete checks. */
  static void validateDeleteObjectIds(List<GcsItemId> itemIds) {
    checkNotNull(itemIds, "itemIds must not be null");
    for (GcsItemId itemId : itemIds) {
      validateDeleteObjectId(itemId);
    }
  }

  /**
   * Collects delete failures for a multi-object delete call, rethrowing interrupts immediately with
   * any earlier failure suppressed and capping suppressed follow-up errors at {@link
   * BatchExecutor#MAX_SUPPRESSED}.
   */
  static final class DeleteFailureCollector {
    @Nullable private IOException firstFailure;
    private int suppressedCount;

    /**
     * Throws {@link InterruptedIOException} (with any earlier failure suppressed) if interrupted.
     */
    void checkNotInterrupted() throws InterruptedIOException {
      if (Thread.currentThread().isInterrupted()) {
        InterruptedIOException interrupted =
            new InterruptedIOException("Interrupted while deleting objects");
        if (firstFailure != null) {
          interrupted.addSuppressed(firstFailure);
        }
        throw interrupted;
      }
    }

    /** Records {@code e}, or rethrows it immediately if it is an active interrupt. */
    void record(IOException e) throws IOException {
      if (e instanceof InterruptedIOException && Thread.currentThread().isInterrupted()) {
        if (firstFailure != null && firstFailure != e) {
          e.addSuppressed(firstFailure);
        }
        throw e;
      }
      if (firstFailure == null) {
        firstFailure = e;
      } else if (e != firstFailure && suppressedCount < BatchExecutor.MAX_SUPPRESSED) {
        firstFailure.addSuppressed(e);
        suppressedCount++;
      }
    }

    /** Throws the first recorded failure (with later failures suppressed), if any occurred. */
    void throwIfFailed() throws IOException {
      if (firstFailure != null) {
        throw firstFailure;
      }
    }
  }

  /**
   * Shared stop signal for HTTP batch-delete fallback retries across a recursive delete.
   *
   * <p>Once any retried delete uses up its retry budget on a retryable storage error, {@link
   * #markExhausted()} flips the signal for all remaining slices of the same recursive delete so
   * they still attempt each object once in an HTTP batch without starting new per-object retry
   * loops.
   */
  // TODO(https://github.com/googleapis/google-cloud-java/issues/12629): Remove DeleteRetryBudget
  // and its recursive-delete plumbing once Storage#batch() applies retry settings upstream.
  static final class DeleteRetryBudget {
    private final AtomicBoolean exhausted = new AtomicBoolean();

    /** Returns whether a retried delete has used up its retry budget on a retryable error. */
    boolean isExhausted() {
      return exhausted.get();
    }

    /** Marks the retry budget exhausted for all remaining slices sharing this instance. */
    void markExhausted() {
      exhausted.set(true);
    }
  }

  /** Returns {@code itemInfo}'s ID with a positive content generation if known, or none. */
  static GcsItemId itemIdWithPositiveGeneration(GcsItemInfo itemInfo) {
    GcsItemId itemId = itemInfo.getItemId();
    if (itemId.getContentGeneration().filter(gen -> gen > 0L).isPresent()) {
      return itemId;
    }
    Optional<Long> infoGen = itemInfo.getContentGeneration().filter(gen -> gen > 0L);
    if (infoGen.isPresent()) {
      GcsItemId.Builder builder = GcsItemId.builder().setBucketName(itemId.getBucketName());
      itemId.getObjectName().ifPresent(builder::setObjectName);
      builder.setContentGeneration(infoGen.get());
      return builder.build();
    }
    return UriUtil.withoutContentGeneration(itemId);
  }
}
