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
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.auth.Credentials;
import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageBatchResult;
import com.google.cloud.storage.StorageException;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;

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
    Storage mockStorage = mock(Storage.class);
    StorageBatch batch = mock(StorageBatch.class);
    StorageBatchResult<Boolean> unsetResult = mock(StorageBatchResult.class);
    when(unsetResult.completed()).thenReturn(false);
    when(mockStorage.batch()).thenReturn(batch);
    when(batch.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenReturn(unsetResult);
    doThrow(new StorageException(503, "Unavailable")).when(batch).submit();
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenThrow(new StorageException(503, "Still unavailable"));

    GcsClientOptions clientOptions =
        GcsClientOptions.builder().setBatchThreads(0).setMaxRequestsPerBatch(2).build();
    GcsClientImpl client =
        new GcsClientImpl(
            clientOptions,
            Executors::newSingleThreadExecutor,
            new Telemetry(Collections.emptyList()),
            new AnalyticsCacheManager(GcsCacheOptions.builder().build())
                .getBucketPropertiesCache()) {
          @Override
          protected Storage createStorage(Optional<Credentials> credentials) {
            return mockStorage;
          }

          @Override
          protected Storage createGrpcStorage(Optional<Credentials> credentials) {
            return mockStorage;
          }
        };
    DeleteUtil.DeleteRetryBudget retryBudget = new DeleteUtil.DeleteRetryBudget();
    List<GcsItemId> objectIds =
        List.of(
            itemId("dir/f1.txt", 11L),
            itemId("dir/f2.txt", 12L),
            itemId("dir/f3.txt", 13L),
            itemId("dir/f4.txt", 14L));

    try (BatchExecutor batchExecutor = new BatchExecutor(0)) {
      DeleteUtil.queueObjectDeletes(
          client, clientOptions, batchExecutor, itemId("dir/"), objectIds, retryBudget);
      assertThrows(IOException.class, batchExecutor::awaitRequestsCompletion);
    } finally {
      client.close();
    }

    assertThat(retryBudget.isExhausted()).isTrue();
    verify(mockStorage, times(2)).batch();
    verify(batch, times(2)).submit();
    verify(mockStorage, times(1)).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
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
