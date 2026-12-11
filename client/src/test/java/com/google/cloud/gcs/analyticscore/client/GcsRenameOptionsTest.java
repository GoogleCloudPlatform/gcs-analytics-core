/*
 * Copyright 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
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

class GcsRenameOptionsTest {

  @Test
  void defaultOptions_moveIntoExistingDirectoryIsFalse() {
    GcsRenameOptions built = GcsRenameOptions.builder().build();

    assertThat(GcsRenameOptions.DEFAULT.isMoveIntoExistingDirectory()).isFalse();
    assertThat(built).isEqualTo(GcsRenameOptions.DEFAULT);
    assertThat(built.hashCode()).isEqualTo(GcsRenameOptions.DEFAULT.hashCode());
  }

  @Test
  void builderAndToBuilder_setMoveIntoExistingDirectory_roundTrips() {
    GcsRenameOptions moveIntoDir =
        GcsRenameOptions.builder().setMoveIntoExistingDirectory(true).build();

    assertThat(moveIntoDir.isMoveIntoExistingDirectory()).isTrue();
    assertThat(moveIntoDir).isNotEqualTo(GcsRenameOptions.DEFAULT);
    assertThat(moveIntoDir.toBuilder().setMoveIntoExistingDirectory(false).build())
        .isEqualTo(GcsRenameOptions.DEFAULT);
  }

  @Test
  void signatures_doNotExposeGuavaTypes() {
    ApiSignatureTestUtils.assertNoGuavaTypesInSignatures(
        GcsRenameOptions.class,
        GcsRenameOptions.Builder.class,
        GcsRenameOptions.DEFAULT.getClass(),
        GcsRenameOptions.builder().getClass());
  }
}
