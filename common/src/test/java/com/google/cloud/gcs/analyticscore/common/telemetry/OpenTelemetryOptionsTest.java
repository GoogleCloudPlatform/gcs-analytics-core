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
package com.google.cloud.gcs.analyticscore.common.telemetry;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class OpenTelemetryOptionsTest {

  @Test
  void openTelemetryOptions_defaultValues_returnsDefaultOptions() {
    OpenTelemetryOptions options = OpenTelemetryOptions.builder().build();
    assertThat(options.isEnabled()).isFalse();
    assertThat(options.getProviderType()).isEqualTo(OpenTelemetryOptions.ProviderType.GLOBAL);
    assertThat(options.getExportIntervalSeconds()).isEqualTo(60);
  }

  @Test
  void openTelemetryOptions_customValues_returnsCustomOptions() {
    OpenTelemetry customTelemetry = GlobalOpenTelemetry.get();
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.PRE_CONFIGURED)
            .setPreconfiguredOpenTelemetryInstance(customTelemetry)
            .build();

    assertThat(options.isEnabled()).isTrue();
    assertThat(options.getProviderType())
        .isEqualTo(OpenTelemetryOptions.ProviderType.PRE_CONFIGURED);
    assertThat(
            options.getPreconfiguredOpenTelemetryInstance().orElseThrow(IllegalStateException::new))
        .isSameInstanceAs(customTelemetry);
  }

  @Test
  void openTelemetryOptions_loggingProvider_returnsLoggingOptions() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.LOGGING)
            .build();

    assertThat(options.isEnabled()).isTrue();
    assertThat(options.getProviderType()).isEqualTo(OpenTelemetryOptions.ProviderType.LOGGING);
  }

  @Test
  void createFromOptions_noOptions_returnsEmpty() {
    Map<String, String> options = new HashMap<>();
    Optional<OpenTelemetryOptions> telemetryOptions =
        OpenTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isEmpty();
  }

  @Test
  void createFromOptions_withAllOptions_returnsPresentOptions() {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.opentelemetry.enabled", "true");
    options.put("prefix.telemetry.opentelemetry.provider-type", "PRE_CONFIGURED");
    options.put("prefix.telemetry.opentelemetry.export-interval-seconds", "120");

    Optional<OpenTelemetryOptions> telemetryOptions =
        OpenTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isPresent();
    assertThat(telemetryOptions.get().isEnabled()).isTrue();
    assertThat(telemetryOptions.get().getProviderType())
        .isEqualTo(OpenTelemetryOptions.ProviderType.PRE_CONFIGURED);
    assertThat(telemetryOptions.get().getExportIntervalSeconds()).isEqualTo(120);
  }

  @Test
  void createFromOptions_withInvalidValues_fallsBackToDefaults() {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.opentelemetry.enabled", "true");
    options.put("prefix.telemetry.opentelemetry.provider-type", "INVALID_PROVIDER");
    options.put("prefix.telemetry.opentelemetry.export-interval-seconds", "not-a-number");

    Optional<OpenTelemetryOptions> telemetryOptions =
        OpenTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isPresent();
    assertThat(telemetryOptions.get().isEnabled()).isTrue();
    assertThat(telemetryOptions.get().getProviderType())
        .isEqualTo(OpenTelemetryOptions.ProviderType.GLOBAL);
    assertThat(telemetryOptions.get().getExportIntervalSeconds()).isEqualTo(60);
  }

  @Test
  void createFromOptions_withCloudMonitoringAndProjectId_createsSuccessfully() {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.opentelemetry.enabled", "true");
    options.put("prefix.telemetry.opentelemetry.provider-type", "CLOUD_MONITORING");
    options.put("prefix.project-id", "test-gcp-project");

    Optional<OpenTelemetryOptions> telemetryOptions =
        OpenTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isPresent();
    assertThat(telemetryOptions.get().isEnabled()).isTrue();
    assertThat(telemetryOptions.get().getProviderType())
        .isEqualTo(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING);
    assertThat(telemetryOptions.get().getProjectId()).hasValue("test-gcp-project");
  }

  @Test
  void createFromOptions_withProviderOnlyWithoutEnabled_defaultsToDisabled() {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.opentelemetry.provider-type", "LOGGING");

    Optional<OpenTelemetryOptions> telemetryOptions =
        OpenTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isPresent();
    assertThat(telemetryOptions.get().isEnabled()).isFalse();
    assertThat(telemetryOptions.get().getProviderType())
        .isEqualTo(OpenTelemetryOptions.ProviderType.LOGGING);
  }

  @Test
  void createFromOptions_withExportIntervalOnlyWithoutEnabled_defaultsToDisabled() {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.opentelemetry.export-interval-seconds", "30");

    Optional<OpenTelemetryOptions> telemetryOptions =
        OpenTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isPresent();
    assertThat(telemetryOptions.get().isEnabled()).isFalse();
    assertThat(telemetryOptions.get().getExportIntervalSeconds()).isEqualTo(30);
  }

  @Test
  void createFromOptions_withEmptyProjectId_leavesProjectIdEmpty() {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.opentelemetry.enabled", "true");
    options.put("prefix.project-id", "");

    Optional<OpenTelemetryOptions> telemetryOptions =
        OpenTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isPresent();
    assertThat(telemetryOptions.get().getProjectId()).isEmpty();
  }

  @Test
  void createFromOptions_withBlankOptions_returnsEmpty() {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.opentelemetry.enabled", "   ");
    options.put("prefix.telemetry.opentelemetry.provider-type", " \t ");
    options.put("prefix.telemetry.opentelemetry.export-interval-seconds", "  ");

    Optional<OpenTelemetryOptions> telemetryOptions =
        OpenTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isEmpty();
  }

  @Test
  void createFromOptions_withProjectIdOnly_returnsEmpty() {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.project-id", "test-gcp-project");

    Optional<OpenTelemetryOptions> telemetryOptions =
        OpenTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isEmpty();
  }

  @Test
  void createFromOptions_withWhitespaceAndKebabCase_normalizesValues() {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.opentelemetry.enabled", " true ");
    options.put("prefix.telemetry.opentelemetry.provider-type", " cloud-monitoring ");
    options.put("prefix.telemetry.opentelemetry.export-interval-seconds", " 120 ");
    options.put("prefix.project-id", " test-gcp-project ");

    Optional<OpenTelemetryOptions> telemetryOptions =
        OpenTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isPresent();
    assertThat(telemetryOptions.get().isEnabled()).isTrue();
    assertThat(telemetryOptions.get().getProviderType())
        .isEqualTo(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING);
    assertThat(telemetryOptions.get().getExportIntervalSeconds()).isEqualTo(120);
    assertThat(telemetryOptions.get().getProjectId()).hasValue("test-gcp-project");
  }

  @Test
  void createFromOptions_withBlankOptionalFields_retainsDefaults() {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.opentelemetry.enabled", "true");
    options.put("prefix.telemetry.opentelemetry.provider-type", "   ");
    options.put("prefix.telemetry.opentelemetry.export-interval-seconds", "   ");
    options.put("prefix.project-id", "   ");

    Optional<OpenTelemetryOptions> telemetryOptions =
        OpenTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isPresent();
    assertThat(telemetryOptions.get().isEnabled()).isTrue();
    assertThat(telemetryOptions.get().getProviderType())
        .isEqualTo(OpenTelemetryOptions.ProviderType.GLOBAL);
    assertThat(telemetryOptions.get().getExportIntervalSeconds()).isEqualTo(60);
    assertThat(telemetryOptions.get().getProjectId()).isEmpty();
  }

  @Test
  void createFromOptions_withOverflowExportInterval_fallsBackToDefault() {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.opentelemetry.enabled", "true");
    options.put("prefix.telemetry.opentelemetry.export-interval-seconds", "3000000000");

    Optional<OpenTelemetryOptions> telemetryOptions =
        OpenTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isPresent();
    assertThat(telemetryOptions.get().getExportIntervalSeconds()).isEqualTo(60);
  }

  @Test
  @ResourceLock(Resources.LOCALE)
  void createFromOptions_underTurkishLocale_parsesProviderTypeCorrectly() {
    Locale previousLocale = Locale.getDefault();
    try {
      Locale.setDefault(new Locale("tr", "TR"));
      Map<String, String> options = new HashMap<>();
      options.put("prefix.telemetry.opentelemetry.provider-type", "logging");

      Optional<OpenTelemetryOptions> telemetryOptions =
          OpenTelemetryOptions.createFromOptions(options, "prefix.");

      assertThat(telemetryOptions).isPresent();
      assertThat(telemetryOptions.get().getProviderType())
          .isEqualTo(OpenTelemetryOptions.ProviderType.LOGGING);
    } finally {
      Locale.setDefault(previousLocale);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, -1, Integer.MIN_VALUE})
  void build_nonPositiveExportIntervalSeconds_throws(int interval) {
    OpenTelemetryOptions.Builder builder =
        OpenTelemetryOptions.builder().setExportIntervalSeconds(interval);

    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, builder::build);

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("exportIntervalSeconds must be positive, but was " + interval);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, Integer.MAX_VALUE})
  void build_positiveBoundaryExportIntervalSeconds_succeeds(int interval) {
    OpenTelemetryOptions.Builder builder =
        OpenTelemetryOptions.builder().setExportIntervalSeconds(interval);

    OpenTelemetryOptions options = builder.build();

    assertThat(options.getExportIntervalSeconds()).isEqualTo(interval);
  }

  @ParameterizedTest
  @ValueSource(strings = {"0", "-0", "-1", "-2147483648"})
  void createFromOptions_nonPositiveExportInterval_fallsBackToDefault(String interval) {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.opentelemetry.enabled", "true");
    options.put("prefix.telemetry.opentelemetry.export-interval-seconds", interval);

    Optional<OpenTelemetryOptions> telemetryOptions =
        OpenTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isPresent();
    assertThat(telemetryOptions.get().getExportIntervalSeconds()).isEqualTo(60);
  }

  @ParameterizedTest
  @ValueSource(strings = {"1", "2147483647"})
  void createFromOptions_positiveBoundaryExportInterval_parsesValue(String interval) {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.opentelemetry.export-interval-seconds", interval);

    Optional<OpenTelemetryOptions> telemetryOptions =
        OpenTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isPresent();
    assertThat(telemetryOptions.get().getExportIntervalSeconds())
        .isEqualTo(Integer.parseInt(interval));
  }

  @Test
  void createFromOptions_nullOptions_throwsNullPointerException() {
    NullPointerException exception =
        assertThrows(
            NullPointerException.class,
            () -> OpenTelemetryOptions.createFromOptions(null, "prefix."));

    assertThat(exception).hasMessageThat().isEqualTo("analyticsCoreOptions cannot be null");
  }

  @Test
  void createFromOptions_nullPrefix_throwsNullPointerException() {
    Map<String, String> options = new HashMap<>();
    options.put("nulltelemetry.opentelemetry.enabled", "true");

    NullPointerException exception =
        assertThrows(
            NullPointerException.class,
            () -> OpenTelemetryOptions.createFromOptions(options, null));

    assertThat(exception).hasMessageThat().isEqualTo("prefix cannot be null");
  }

  @Test
  void createFromOptions_emptyPrefix_returnsPresentOptions() {
    Map<String, String> options = new HashMap<>();
    options.put("telemetry.opentelemetry.enabled", "true");

    Optional<OpenTelemetryOptions> telemetryOptions =
        OpenTelemetryOptions.createFromOptions(options, "");

    assertThat(telemetryOptions).isPresent();
    assertThat(telemetryOptions.get().isEnabled()).isTrue();
  }
}
