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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.util.Collection;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class DeleteUtilTest {

  private static final String TEST_BUCKET = "delete-util-bucket";

  @Test
  void itemIdWithPositiveGeneration_idHasPositiveGeneration_returnsSameId() {
    GcsItemId idWithGeneration = itemId("dir/a.txt", 41L);
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(idWithGeneration)
            .setSize(3L)
            .setContentGeneration(41L)
            .build();

    GcsItemId result = DeleteUtil.itemIdWithPositiveGeneration(itemInfo);

    assertThat(result).isSameInstanceAs(idWithGeneration);
  }

  @Test
  void itemIdWithPositiveGeneration_onlyInfoHasPositiveGeneration_usesInfoGeneration() {
    GcsItemId idWithoutGeneration = itemId("dir/b.txt");
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(idWithoutGeneration)
            .setSize(4L)
            .setContentGeneration(52L)
            .build();

    GcsItemId result = DeleteUtil.itemIdWithPositiveGeneration(itemInfo);

    assertThat(result).isEqualTo(itemId("dir/b.txt", 52L));
  }

  @Test
  void itemIdWithPositiveGeneration_noPositiveGeneration_returnsIdWithoutGeneration() {
    GcsItemId idWithZeroGeneration = itemId("dir/c.txt", 0L);
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(idWithZeroGeneration).setSize(5L).build();

    GcsItemId result = DeleteUtil.itemIdWithPositiveGeneration(itemInfo);

    assertThat(result).isEqualTo(itemId("dir/c.txt"));
    assertThat(result.getContentGeneration()).isEmpty();
  }

  @Test
  @SuppressWarnings("unchecked")
  void queueObjectDeletes_withGcsClientImpl_sharesRetryBudgetAcrossSlices() throws IOException {
    GcsClientImpl mockClient = mock(GcsClientImpl.class);
    GcsClientOptions clientOptions =
        GcsClientOptions.builder().setBatchThreads(0).setMaxRequestsPerBatch(2).build();
    DeleteUtil.DeleteRetryBudget retryBudget = new DeleteUtil.DeleteRetryBudget();
    GcsItemId f1 = itemId("dir/f1.txt", 11L);
    GcsItemId f2 = itemId("dir/f2.txt", 12L);
    GcsItemId f3 = itemId("dir/f3.txt", 13L);
    GcsItemId f4 = itemId("dir/f4.txt", 14L);
    List<GcsItemId> objectIds = List.of(f1, f2, f3, f4);

    try (BatchExecutor batchExecutor = new BatchExecutor(0)) {
      DeleteUtil.queueObjectDeletes(
          mockClient, clientOptions, batchExecutor, itemId("dir/"), objectIds, retryBudget);
      batchExecutor.awaitRequestsCompletion();
    }

    ArgumentCaptor<List<GcsItemId>> batchCaptor = ArgumentCaptor.forClass(List.class);
    ArgumentCaptor<DeleteUtil.DeleteRetryBudget> budgetCaptor =
        ArgumentCaptor.forClass(DeleteUtil.DeleteRetryBudget.class);
    verify(mockClient, times(2)).deleteObjects(batchCaptor.capture(), budgetCaptor.capture());
    verify(mockClient, never()).deleteObjects(any());
    assertThat(batchCaptor.getAllValues()).containsExactly(List.of(f1, f2), List.of(f3, f4));
    assertThat(budgetCaptor.getAllValues()).hasSize(2);
    assertThat(budgetCaptor.getAllValues().get(0)).isSameInstanceAs(retryBudget);
    assertThat(budgetCaptor.getAllValues().get(1)).isSameInstanceAs(retryBudget);
  }

  @Test
  void queueObjectDeletes_nullRetryBudget_throwsNullPointerException() throws IOException {
    GcsClient mockClient = mock(GcsClient.class);
    GcsClientOptions clientOptions = GcsClientOptions.builder().setBatchThreads(0).build();

    try (BatchExecutor batchExecutor = new BatchExecutor(0)) {
      assertThrows(
          NullPointerException.class,
          () ->
              DeleteUtil.queueObjectDeletes(
                  mockClient, clientOptions, batchExecutor, itemId("dir/"), List.of(), null));
    }
  }

  @Test
  void groupByDepthDescending_duplicateAndBucketOnlyIds_skipsThemAndOrdersDeepestFirst() {
    GcsItemId top = itemId("a/");
    GcsItemId nested = itemId("a/b/");
    GcsItemId bucketOnly = GcsItemId.builder().setBucketName(TEST_BUCKET).build();

    Collection<List<GcsItemId>> grouped =
        DeleteUtil.groupByDepthDescending(List.of(top, nested, top, bucketOnly));

    assertThat(grouped).containsExactly(List.of(nested), List.of(top)).inOrder();
  }

  @Test
  void itemIdWithPositiveGeneration_infoHasZeroGeneration_returnsIdWithoutGeneration() {
    GcsItemId id = itemId("dir/d.txt");
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(id).setSize(6L).setContentGeneration(0L).build();

    GcsItemId result = DeleteUtil.itemIdWithPositiveGeneration(itemInfo);

    assertThat(result).isEqualTo(id);
    assertThat(result.getContentGeneration()).isEmpty();
  }

  @Test
  void record_interruptedIOExceptionWhileNotInterrupted_recordsWithoutRethrowing()
      throws IOException {
    DeleteUtil.DeleteFailureCollector collector = new DeleteUtil.DeleteFailureCollector();
    SocketTimeoutException timeout = new SocketTimeoutException("timed out");

    collector.record(timeout);

    IOException thrown = assertThrows(IOException.class, collector::throwIfFailed);
    assertThat(thrown).isSameInstanceAs(timeout);
  }

  @Test
  void record_activeInterruptAsFirstFailure_rethrowsWithoutSuppressed() {
    DeleteUtil.DeleteFailureCollector collector = new DeleteUtil.DeleteFailureCollector();
    InterruptedIOException interrupt = new InterruptedIOException("interrupted");

    Thread.currentThread().interrupt();
    InterruptedIOException thrown;
    boolean wasInterrupted;
    try {
      thrown = assertThrows(InterruptedIOException.class, () -> collector.record(interrupt));
    } finally {
      wasInterrupted = Thread.interrupted();
    }

    assertThat(wasInterrupted).isTrue();
    assertThat(thrown).isSameInstanceAs(interrupt);
    assertThat(thrown.getSuppressed()).isEmpty();
  }

  @Test
  void record_sameInterruptedIOExceptionUnderInterrupt_rethrowsWithoutSelfSuppression()
      throws IOException {
    DeleteUtil.DeleteFailureCollector collector = new DeleteUtil.DeleteFailureCollector();
    SocketTimeoutException same = new SocketTimeoutException("timed out");
    collector.record(same);

    Thread.currentThread().interrupt();
    SocketTimeoutException thrown;
    boolean wasInterrupted;
    try {
      thrown = assertThrows(SocketTimeoutException.class, () -> collector.record(same));
    } finally {
      wasInterrupted = Thread.interrupted();
    }

    assertThat(wasInterrupted).isTrue();
    assertThat(thrown).isSameInstanceAs(same);
    assertThat(thrown.getSuppressed()).isEmpty();
  }

  private static GcsItemId itemId(String objectName) {
    return GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(objectName).build();
  }

  private static GcsItemId itemId(String objectName, long generation) {
    return GcsItemId.builder()
        .setBucketName(TEST_BUCKET)
        .setObjectName(objectName)
        .setContentGeneration(generation)
        .build();
  }
}
