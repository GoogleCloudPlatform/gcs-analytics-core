/*
 * Copyright 2025 Google LLC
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
package com.google.cloud.gcs.analyticscore.common.telemetry;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import com.google.auto.value.AutoValue;
import com.google.cloud.gcs.analyticscore.common.ConfigurationUtil;
import io.opentelemetry.api.OpenTelemetry;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Options for OpenTelemetry integration. */
@AutoValue
public abstract class OpenTelemetryOptions {
  private static final Logger LOG = LoggerFactory.getLogger(OpenTelemetryOptions.class);

  /** Types of OpenTelemetry Metric Providers that can be specified by the user. */
  public enum ProviderType {
    /** Uses the global static OpenTelemetry instance via GlobalOpenTelemetry.get(). */
    GLOBAL,

    /** Uses a pre-configured OpenTelemetry instance explicitly provided to the builder. */
    PRE_CONFIGURED,

    /** Creates a periodic metric reader logging to standard output. */
    LOGGING,

    /** Exports metrics to Google Cloud Monitoring via GoogleCloudMetricExporter. */
    CLOUD_MONITORING
  }

  public abstract boolean isEnabled();

  public abstract ProviderType getProviderType();

  public abstract Optional<OpenTelemetry> getPreconfiguredOpenTelemetryInstance();

  public abstract int getExportIntervalSeconds();

  public abstract Optional<String> getProjectId();

  private static final String OPENTELEMETRY_ENABLED_KEY = "telemetry.opentelemetry.enabled";
  private static final String OPENTELEMETRY_PROVIDER_TYPE_KEY =
      "telemetry.opentelemetry.provider-type";
  private static final String OPENTELEMETRY_EXPORT_INTERVAL_SECONDS_KEY =
      "telemetry.opentelemetry.export-interval-seconds";
  private static final String PROJECT_ID_KEY = "project-id";

  public static Builder builder() {
    return new AutoValue_OpenTelemetryOptions.Builder()
        .setEnabled(false)
        .setExportIntervalSeconds(60)
        .setProviderType(ProviderType.GLOBAL);
  }

  /**
   * Creates {@link OpenTelemetryOptions} from the given configuration options map.
   *
   * @param analyticsCoreOptions map of configuration properties.
   * @param prefix key prefix used to look up OpenTelemetry properties.
   * @return an {@link Optional} containing the parsed options if any OpenTelemetry property is
   *     present and non-blank, or {@link Optional#empty()} otherwise.
   * @throws NullPointerException if {@code analyticsCoreOptions} or {@code prefix} is {@code null}.
   */
  public static Optional<OpenTelemetryOptions> createFromOptions(
      Map<String, String> analyticsCoreOptions, String prefix) {
    checkNotNull(analyticsCoreOptions, "analyticsCoreOptions cannot be null");
    checkNotNull(prefix, "prefix cannot be null");
    Optional<String> enabled =
        ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, prefix + OPENTELEMETRY_ENABLED_KEY);
    Optional<String> provider =
        ConfigurationUtil.getTrimmedValue(
            analyticsCoreOptions, prefix + OPENTELEMETRY_PROVIDER_TYPE_KEY);
    Optional<String> exportIntervalSeconds =
        ConfigurationUtil.getTrimmedValue(
            analyticsCoreOptions, prefix + OPENTELEMETRY_EXPORT_INTERVAL_SECONDS_KEY);

    if (enabled.isEmpty() && provider.isEmpty() && exportIntervalSeconds.isEmpty()) {
      return Optional.empty();
    }

    Builder builder = builder();
    if (enabled.isPresent()) {
      builder.setEnabled(Boolean.parseBoolean(enabled.get()));
    }
    if (provider.isPresent()) {
      String providerValue = provider.get();
      try {
        builder.setProviderType(
            ProviderType.valueOf(providerValue.replace('-', '_').toUpperCase(Locale.ROOT)));
      } catch (IllegalArgumentException e) {
        LOG.warn("Invalid provider type provided: {}. Using default.", providerValue);
      }
    }
    if (exportIntervalSeconds.isPresent()) {
      String intervalValue = exportIntervalSeconds.get();
      try {
        int parsedInterval = Integer.parseInt(intervalValue);
        if (parsedInterval > 0) {
          builder.setExportIntervalSeconds(parsedInterval);
        } else {
          LOG.warn(
              "Invalid export interval provided: '{}'. Must be positive. Using default.",
              intervalValue);
        }
      } catch (NumberFormatException e) {
        LOG.warn("Invalid export interval provided: '{}'. Using default.", intervalValue);
      }
    }
    Optional<String> projectId =
        ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, prefix + PROJECT_ID_KEY);
    if (projectId.isPresent()) {
      builder.setProjectId(projectId.get());
    }
    return Optional.of(builder.build());
  }

  @AutoValue.Builder
  public abstract static class Builder {

    public abstract Builder setEnabled(boolean enabled);

    public abstract Builder setProviderType(ProviderType providerType);

    public abstract Builder setPreconfiguredOpenTelemetryInstance(OpenTelemetry openTelemetry);

    public abstract Builder setExportIntervalSeconds(int exportIntervalSeconds);

    public abstract Builder setProjectId(String projectId);

    abstract OpenTelemetryOptions autoBuild();

    /**
     * Builds the {@link OpenTelemetryOptions} instance.
     *
     * @throws IllegalArgumentException if {@code exportIntervalSeconds} is not positive.
     */
    public OpenTelemetryOptions build() {
      OpenTelemetryOptions options = autoBuild();
      checkArgument(
          options.getExportIntervalSeconds() > 0,
          "exportIntervalSeconds must be positive, but was %s",
          options.getExportIntervalSeconds());
      return options;
    }
  }
}
