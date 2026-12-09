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
