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

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

class LoggingTelemetryOptionsTest {

  @Test
  void loggingTelemetryOptions_defaultValues_returnsDefaultOptions() {
    LoggingTelemetryOptions options = LoggingTelemetryOptions.builder().build();

    assertThat(options.isEnabled()).isFalse();
    assertThat(options.getLogLevel()).isEqualTo(LoggingTelemetryOptions.LogLevel.DEBUG);
  }

  @Test
  void createFromOptions_noOptions_returnsEmpty() {
    Map<String, String> options = new HashMap<>();
    Optional<LoggingTelemetryOptions> telemetryOptions =
        LoggingTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isEmpty();
  }

  @Test
  void createFromOptions_withAllOptions_returnsPresentOptions() {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.logging.enabled", "true");
    options.put("prefix.telemetry.logging.level", "ERROR");

    Optional<LoggingTelemetryOptions> telemetryOptions =
        LoggingTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isPresent();
    assertThat(telemetryOptions.get().isEnabled()).isTrue();
    assertThat(telemetryOptions.get().getLogLevel())
        .isEqualTo(LoggingTelemetryOptions.LogLevel.ERROR);
  }

  @Test
  void createFromOptions_withInvalidLevel_fallsBackToDefaults() {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.logging.enabled", "true");
    options.put("prefix.telemetry.logging.level", "INVALID_LEVEL");

    Optional<LoggingTelemetryOptions> telemetryOptions =
        LoggingTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isPresent();
    assertThat(telemetryOptions.get().isEnabled()).isTrue();
    assertThat(telemetryOptions.get().getLogLevel())
        .isEqualTo(LoggingTelemetryOptions.LogLevel.DEBUG);
  }

  @Test
  void createFromOptions_withLevelOnlyWithoutEnabled_defaultsToDisabled() {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.logging.level", "INFO");

    Optional<LoggingTelemetryOptions> telemetryOptions =
        LoggingTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isPresent();
    assertThat(telemetryOptions.get().isEnabled()).isFalse();
    assertThat(telemetryOptions.get().getLogLevel())
        .isEqualTo(LoggingTelemetryOptions.LogLevel.INFO);
  }

  @Test
  void createFromOptions_withBlankOptions_returnsEmpty() {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.logging.enabled", "   ");
    options.put("prefix.telemetry.logging.level", " \t ");

    Optional<LoggingTelemetryOptions> telemetryOptions =
        LoggingTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isEmpty();
  }

  @Test
  void createFromOptions_withWhitespaceAndLowercaseOptions_normalizesValues() {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.logging.enabled", " true ");
    options.put("prefix.telemetry.logging.level", " warning ");

    Optional<LoggingTelemetryOptions> telemetryOptions =
        LoggingTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isPresent();
    assertThat(telemetryOptions.get().isEnabled()).isTrue();
    assertThat(telemetryOptions.get().getLogLevel())
        .isEqualTo(LoggingTelemetryOptions.LogLevel.WARNING);
  }

  @Test
  void createFromOptions_withBlankLevel_retainsDefault() {
    Map<String, String> options = new HashMap<>();
    options.put("prefix.telemetry.logging.enabled", "true");
    options.put("prefix.telemetry.logging.level", "   ");

    Optional<LoggingTelemetryOptions> telemetryOptions =
        LoggingTelemetryOptions.createFromOptions(options, "prefix.");

    assertThat(telemetryOptions).isPresent();
    assertThat(telemetryOptions.get().isEnabled()).isTrue();
    assertThat(telemetryOptions.get().getLogLevel())
        .isEqualTo(LoggingTelemetryOptions.LogLevel.DEBUG);
  }

  @Test
  @ResourceLock(Resources.LOCALE)
  void createFromOptions_underTurkishLocale_parsesLogLevelCorrectly() {
    Locale previousLocale = Locale.getDefault();
    try {
      Locale.setDefault(new Locale("tr", "TR"));
      Map<String, String> options = new HashMap<>();
      options.put("prefix.telemetry.logging.level", "info");

      Optional<LoggingTelemetryOptions> telemetryOptions =
          LoggingTelemetryOptions.createFromOptions(options, "prefix.");

      assertThat(telemetryOptions).isPresent();
      assertThat(telemetryOptions.get().getLogLevel())
          .isEqualTo(LoggingTelemetryOptions.LogLevel.INFO);
    } finally {
      Locale.setDefault(previousLocale);
    }
  }

  @Test
  void createFromOptions_nullOptions_throwsNullPointerException() {
    NullPointerException exception =
        assertThrows(
            NullPointerException.class,
            () -> LoggingTelemetryOptions.createFromOptions(null, "prefix."));

    assertThat(exception).hasMessageThat().isEqualTo("analyticsCoreOptions cannot be null");
  }

  @Test
  void createFromOptions_nullPrefix_throwsNullPointerException() {
    Map<String, String> options = new HashMap<>();
    options.put("nulltelemetry.logging.enabled", "true");

    NullPointerException exception =
        assertThrows(
            NullPointerException.class,
            () -> LoggingTelemetryOptions.createFromOptions(options, null));

    assertThat(exception).hasMessageThat().isEqualTo("prefix cannot be null");
  }
}
