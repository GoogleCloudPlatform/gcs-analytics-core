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
package com.google.cloud.gcs.analyticscore.common.telemetry;

import com.google.auth.Credentials;
import com.google.common.annotations.VisibleForTesting;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.LongHistogram;
import io.opentelemetry.api.metrics.Meter;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/** A telemetry reporter that records operations and their metrics using OpenTelemetry. */
public class OpenTelemetryReporter implements OperationListener {

  private static final String INSTRUMENTATION_SCOPE_NAME = "com.google.cloud.gcs.analyticscore";

  private final Meter meter;
  private final Map<String, LongHistogram> histograms = new ConcurrentHashMap<>();
  private final Map<String, LongCounter> counters = new ConcurrentHashMap<>();

  /**
   * Caches the {@link AttributeKey} for each attribute name.
   *
   * <p>{@code AttributeKey.stringKey} allocates and computes a hash on every call, and the same
   * handful of names recur on every single operation. The set of names is closed — they come from
   * constants in the instrumentation, not from user data — so this cannot grow without bound.
   */
  private final Map<String, AttributeKey<String>> attributeKeys = new ConcurrentHashMap<>();

  private final OpenTelemetryProvider openTelemetryProvider;

  /**
   * Creates an {@link OpenTelemetryReporter} configured by {@code options}. For {@link
   * OpenTelemetryOptions.ProviderType#CLOUD_MONITORING}, this uses the environment's default
   * credentials; callers with explicit credentials should prefer {@link
   * #OpenTelemetryReporter(OpenTelemetryOptions, Credentials)}.
   *
   * @param options OpenTelemetry configuration options.
   * @throws NullPointerException if {@code options} is null.
   */
  public OpenTelemetryReporter(OpenTelemetryOptions options) {
    this(createProvider(options, /* credentials= */ null));
  }

  /**
   * Creates an {@link OpenTelemetryReporter} configured by {@code options} and explicit {@code
   * credentials}. The supplied credentials are passed to {@link
   * CloudMonitoringOpenTelemetryProvider} when {@link OpenTelemetryOptions#getProviderType()} is
   * {@link OpenTelemetryOptions.ProviderType#CLOUD_MONITORING}, and are ignored for {@code GLOBAL},
   * {@code LOGGING}, and {@code PRE_CONFIGURED}.
   *
   * @param options OpenTelemetry configuration options.
   * @param credentials Explicit non-null credentials for Cloud Monitoring exports.
   * @throws NullPointerException if {@code options} or {@code credentials} is null.
   */
  public OpenTelemetryReporter(OpenTelemetryOptions options, Credentials credentials) {
    this(
        createProvider(
            options, Objects.requireNonNull(credentials, "credentials should not be null")));
  }

  private OpenTelemetryReporter(OpenTelemetryProvider openTelemetryProvider) {
    this.openTelemetryProvider = openTelemetryProvider;
    try {
      this.meter = openTelemetryProvider.getOpenTelemetry().getMeter(INSTRUMENTATION_SCOPE_NAME);
    } catch (Throwable t) {
      try {
        openTelemetryProvider.close();
      } catch (Throwable closeThrowable) {
        if (closeThrowable != t) {
          t.addSuppressed(closeThrowable);
        }
      }
      throw t;
    }
  }

  private static OpenTelemetryProvider createProvider(
      OpenTelemetryOptions options, Credentials credentials) {
    Objects.requireNonNull(options, "options should not be null");
    switch (options.getProviderType()) {
      case GLOBAL:
        return GlobalOpenTelemetry::get;
      case LOGGING:
        return new LoggingOpenTelemetryProvider(options);
      case CLOUD_MONITORING:
        return credentials != null
            ? new CloudMonitoringOpenTelemetryProvider(options, credentials)
            : new CloudMonitoringOpenTelemetryProvider(options);
      case PRE_CONFIGURED:
        OpenTelemetry otel =
            options
                .getPreconfiguredOpenTelemetryInstance()
                .orElseThrow(() -> new IllegalStateException("Missing OpenTelemetry instance"));
        return () -> otel;
      default:
        throw new IllegalArgumentException("Unknown ProviderType: " + options.getProviderType());
    }
  }

  @VisibleForTesting
  OpenTelemetryProvider getOpenTelemetryProvider() {
    return openTelemetryProvider;
  }

  @Override
  public void close() {
    try {
      openTelemetryProvider.close();
    } catch (Exception e) {
      throw new RuntimeException("Failed to close OpenTelemetryProvider", e);
    }
  }

  @Override
  public void onOperationStart(Operation operation) {}

  @Override
  public void onOperationEnd(Operation operation, Map<MetricKey, Long> metrics) {
    if (metrics == null || metrics.isEmpty()) {
      return;
    }
    Attributes operationAttributes = toOpenTelemetryAttributes(operation.getAttributes());
    for (Map.Entry<MetricKey, Long> entry : metrics.entrySet()) {
      MetricKey metricKey = entry.getKey();
      long metricValue = entry.getValue();
      Attributes mergedAttributes = mergeAttributes(operationAttributes, metricKey.getAttributes());
      if (metricKey.getMetric().getType() == Metric.MetricType.DURATION) {
        LongHistogram histogram =
            histograms.computeIfAbsent(
                metricKey.getMetric().getName(),
                name -> meter.histogramBuilder(name).ofLongs().build());
        histogram.record(metricValue, mergedAttributes);
      } else {
        LongCounter counter =
            counters.computeIfAbsent(
                metricKey.getMetric().getName(), name -> meter.counterBuilder(name).build());
        counter.add(metricValue, mergedAttributes);
      }
    }
  }

  /**
   * Combines the operation-level attributes with the attributes of a single metric.
   *
   * <p>Most metrics carry no attributes of their own, in which case the already-built operation
   * attributes are returned as-is rather than copied through a new builder.
   */
  private Attributes mergeAttributes(
      Attributes operationAttributes, Map<String, String> metricAttributes) {
    if (metricAttributes.isEmpty()) {
      return operationAttributes;
    }
    AttributesBuilder builder = Attributes.builder().putAll(operationAttributes);
    for (Map.Entry<String, String> entry : metricAttributes.entrySet()) {
      builder.put(attributeKey(entry.getKey()), entry.getValue());
    }
    return builder.build();
  }

  private Attributes toOpenTelemetryAttributes(Map<String, String> attributes) {
    if (attributes.isEmpty()) {
      return Attributes.empty();
    }
    AttributesBuilder builder = Attributes.builder();
    for (Map.Entry<String, String> entry : attributes.entrySet()) {
      builder.put(attributeKey(entry.getKey()), entry.getValue());
    }
    return builder.build();
  }

  private AttributeKey<String> attributeKey(String name) {
    return attributeKeys.computeIfAbsent(name, AttributeKey::stringKey);
  }
}
