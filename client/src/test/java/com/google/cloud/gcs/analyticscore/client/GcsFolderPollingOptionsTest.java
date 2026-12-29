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

import com.google.common.collect.ImmutableMap;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class GcsFolderPollingOptionsTest {
  private static final String PREFIX = "fs.gs.";
  private static final String KEY_PREFIX = PREFIX + "analytics-core.folder-polling.";

  @ParameterizedTest
  @CsvSource({
    "initial-delay-ms, 0",
    "max-delay-ms, -1",
    "total-timeout-ms, 0",
    "total-timeout-ms, 1.5",
    "delay-multiplier, 0.9",
    "delay-multiplier, NaN",
    "delay-multiplier, Infinity",
    "delay-multiplier, invalid"
  })
  void createFromOptions_rejectsInvalidValueWithPrefixedKey(String property, String value) {
    String key = KEY_PREFIX + property;
    IllegalArgumentException error =
        assertThrows(
            IllegalArgumentException.class,
            () -> GcsFolderPollingOptions.createFromOptions(ImmutableMap.of(key, value), PREFIX));

    assertThat(error).hasMessageThat().contains(key);
  }

  @ParameterizedTest
  @CsvSource({"initial-delay-ms, 5001", "max-delay-ms, 99"})
  void createFromOptions_checksOverriddenDelayAgainstOtherDefault(String property, String value) {
    IllegalArgumentException error =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                GcsFolderPollingOptions.createFromOptions(
                    ImmutableMap.of(KEY_PREFIX + property, value), PREFIX));

    assertThat(error).hasMessageThat().contains(KEY_PREFIX + "initial-delay-ms");
    assertThat(error).hasMessageThat().contains(KEY_PREFIX + "max-delay-ms");
  }

  @Test
  void builder_rejectsDelayThatOverflowsWhenScheduledInNanoseconds() {
    GcsFolderPollingOptions.Builder builder =
        GcsFolderPollingOptions.builder().setMaxDelay(Duration.ofMillis(Long.MAX_VALUE));

    IllegalArgumentException error = assertThrows(IllegalArgumentException.class, builder::build);

    assertThat(error).hasMessageThat().contains("max-delay-ms");
  }

  @Test
  void builder_rejectsDelayThatWouldRoundToZero() {
    GcsFolderPollingOptions.Builder builder =
        GcsFolderPollingOptions.builder().setInitialDelay(Duration.ofNanos(1));

    IllegalArgumentException error = assertThrows(IllegalArgumentException.class, builder::build);

    assertThat(error).hasMessageThat().contains("initial-delay-ms");
  }
}
