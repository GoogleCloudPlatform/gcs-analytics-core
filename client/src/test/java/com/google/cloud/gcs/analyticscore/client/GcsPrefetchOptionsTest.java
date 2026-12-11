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
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class GcsPrefetchOptionsTest {

  private static final long MB = 1024L * 1024;

  @Test
  void build_defaultValues_isDisabledWith256MbCacheAndOneMinuteTtl() {
    GcsPrefetchOptions options = GcsPrefetchOptions.builder().build();

    assertThat(options)
        .isEqualTo(
            GcsPrefetchOptions.builder()
                .setEnabled(false)
                .setBufferCacheMaxSizeBytes(256 * MB)
                .setBufferCacheTtlSeconds(60)
                .build());
  }

  @Test
  void build_disabledWithNonPositiveValues_succeeds() {
    GcsPrefetchOptions options =
        GcsPrefetchOptions.builder()
            .setEnabled(false)
            .setBufferCacheMaxSizeBytes(0)
            .setBufferCacheTtlSeconds(-1)
            .build();

    assertThat(options.isEnabled()).isFalse();
  }

  @Test
  void build_enabledWithZeroCacheSize_throwsIllegalArgumentException() {
    GcsPrefetchOptions.Builder builder =
        GcsPrefetchOptions.builder().setEnabled(true).setBufferCacheMaxSizeBytes(0);

    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, builder::build);

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("bufferCacheMaxSizeBytes must be positive when prefetch is enabled");
  }

  @Test
  void build_enabledWithZeroTtl_throwsIllegalArgumentException() {
    GcsPrefetchOptions.Builder builder =
        GcsPrefetchOptions.builder().setEnabled(true).setBufferCacheTtlSeconds(0);

    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, builder::build);

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("bufferCacheTtlSeconds must be positive when prefetch is enabled");
  }

  @Test
  void createFromOptions_withAllOptions_readsEveryValue() {
    Map<String, String> map = new HashMap<>();
    map.put("gcs." + GcsPrefetchOptions.ENABLED_KEY, " true ");
    map.put("gcs." + GcsPrefetchOptions.BUFFER_CACHE_MAX_SIZE_BYTES_KEY, String.valueOf(64 * MB));
    map.put("gcs." + GcsPrefetchOptions.BUFFER_CACHE_TTL_SECONDS_KEY, "30");

    GcsPrefetchOptions options = GcsPrefetchOptions.createFromOptions(map, "gcs.");

    assertThat(options)
        .isEqualTo(
            GcsPrefetchOptions.builder()
                .setEnabled(true)
                .setBufferCacheMaxSizeBytes(64 * MB)
                .setBufferCacheTtlSeconds(30)
                .build());
  }

  @Test
  void createFromOptions_withEmptyOptions_returnsDefaults() {
    GcsPrefetchOptions options = GcsPrefetchOptions.createFromOptions(new HashMap<>(), "gcs.");

    assertThat(options).isEqualTo(GcsPrefetchOptions.builder().build());
  }

  @Test
  void createFromOptions_malformedTtl_throwsNumberFormatException() {
    Map<String, String> map = new HashMap<>();
    map.put("gcs." + GcsPrefetchOptions.BUFFER_CACHE_TTL_SECONDS_KEY, "not-a-number");

    assertThrows(
        NumberFormatException.class, () -> GcsPrefetchOptions.createFromOptions(map, "gcs."));
  }

  @Test
  void createFromOptions_nullOptions_throwsNullPointerException() {
    NullPointerException exception =
        assertThrows(
            NullPointerException.class, () -> GcsPrefetchOptions.createFromOptions(null, "gcs."));

    assertThat(exception).hasMessageThat().isEqualTo("analyticsCoreOptions cannot be null");
  }

  @Test
  void createFromOptions_nullPrefix_throwsNullPointerException() {
    Map<String, String> options = Map.of(GcsPrefetchOptions.ENABLED_KEY, "true");

    NullPointerException exception =
        assertThrows(
            NullPointerException.class, () -> GcsPrefetchOptions.createFromOptions(options, null));

    assertThat(exception).hasMessageThat().isEqualTo("prefix cannot be null");
  }

  @Test
  void signatures_doNotExposeGuavaTypes() {
    ApiSignatureTestUtils.assertNoGuavaTypesInSignatures(
        GcsPrefetchOptions.class, GcsPrefetchOptions.Builder.class);
  }
}
