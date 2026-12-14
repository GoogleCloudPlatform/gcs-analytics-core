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

import com.google.cloud.opentelemetry.metric.GoogleCloudMetricExporter;
import com.google.cloud.opentelemetry.metric.MetricConfiguration;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.contrib.gcp.resource.GCPResourceProvider;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.metrics.Aggregation;
import io.opentelemetry.sdk.metrics.InstrumentSelector;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.SdkMeterProviderBuilder;
import io.opentelemetry.sdk.metrics.View;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.resources.Resource;
import java.io.Closeable;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A provider that builds and shares an {@link OpenTelemetrySdk} configured with a {@link
 * GoogleCloudMetricExporter} per {@code (projectId, exportInterval)} configuration.
 *
 * <p>Active providers sharing the same configuration reuse a single SDK instance via reference
 * counting; when the last provider for a configuration closes, the shared SDK is flushed and shut
 * down. The registry entry is removed under {@code REGISTRY_LOCK} before the out-of-lock {@code
 * forceFlush} and SDK shutdown (up to 10s + 10s), so shutdown I/O never blocks new or unrelated
 * providers; as an accepted trade-off, a provider reopened for the same {@code (projectId,
 * exportInterval)} while shutdown is still in flight may briefly export under the same
 * deterministic {@code service.instance.id}. A deterministic {@code service.instance.id} is derived
 * per {@code (JVM, configuration)} so concurrent configurations targeting the same project stay
 * distinct while reopened configurations within the same JVM retain time-series continuity.
 */
public class CloudMonitoringOpenTelemetryProvider implements OpenTelemetryProvider {
  private static final Logger LOG =
      LoggerFactory.getLogger(CloudMonitoringOpenTelemetryProvider.class);

  private static final String JVM_INSTANCE_ID = UUID.randomUUID().toString();
  private static final Object REGISTRY_LOCK = new Object();
  private static final Map<SdkKey, SharedSdk> REGISTRY = new HashMap<>();

  private final SdkKey sdkKey;
  private final SharedSdk sharedSdk;
  private volatile boolean closed = false;

  public CloudMonitoringOpenTelemetryProvider(OpenTelemetryOptions openTelemetryOptions) {
    int exportIntervalSeconds = openTelemetryOptions.getExportIntervalSeconds();
    Preconditions.checkArgument(
        exportIntervalSeconds > 0,
        "Export interval must be positive, but was %s seconds",
        exportIntervalSeconds);
    Duration exportInterval = Duration.ofSeconds(exportIntervalSeconds);
    Optional<String> projectId = openTelemetryOptions.getProjectId();
    this.sdkKey = new SdkKey(projectId, exportInterval);
    synchronized (REGISTRY_LOCK) {
      this.sharedSdk = REGISTRY.computeIfAbsent(sdkKey, ignored -> new SharedSdk());
      this.sharedSdk.activeCount++;
    }
  }

  /**
   * Returns the shared {@link OpenTelemetry} instance for this provider's configuration, lazily
   * initializing it on first access.
   *
   * @throws IllegalStateException if this provider has already been closed or is closed while
   *     initializing
   */
  @Override
  public OpenTelemetry getOpenTelemetry() {
    if (closed) {
      throw new IllegalStateException("CloudMonitoringOpenTelemetryProvider is closed");
    }
    OpenTelemetrySdk existing = sharedSdk.sdk;
    if (existing != null) {
      return existing;
    }

    OpenTelemetrySdk discardedSdk = null;
    IllegalStateException closedFailure = null;
    synchronized (sharedSdk.initLock) {
      if (closed) {
        throw new IllegalStateException("CloudMonitoringOpenTelemetryProvider is closed");
      }
      existing = sharedSdk.sdk;
      if (existing != null) {
        return existing;
      }

      OpenTelemetrySdk created = buildOpenTelemetrySdk(sdkKey);
      synchronized (REGISTRY_LOCK) {
        if (closed) {
          discardedSdk = created;
          closedFailure =
              new IllegalStateException("CloudMonitoringOpenTelemetryProvider is closed");
        } else {
          sharedSdk.sdk = created;
          return created;
        }
      }
    }

    // Close any discarded SDK outside both REGISTRY_LOCK and sharedSdk.initLock so shutdown never
    // blocks another provider sharing the same key.
    closeQuietly(discardedSdk, closedFailure);
    throw closedFailure;
  }

  @Override
  public void close() {
    OpenTelemetrySdk sdkToFlush;
    boolean closeSdk;
    synchronized (REGISTRY_LOCK) {
      if (closed) {
        return;
      }
      closed = true;
      sharedSdk.activeCount--;
      closeSdk = sharedSdk.activeCount == 0;
      sdkToFlush = sharedSdk.sdk;
      if (closeSdk) {
        sharedSdk.sdk = null;
        REGISTRY.remove(sdkKey, sharedSdk);
      }
    }

    if (sdkToFlush != null) {
      Throwable primaryFailure = null;
      try {
        flushSdk(sdkToFlush, closeSdk);
      } catch (Throwable t) {
        primaryFailure = t;
        throw t;
      } finally {
        if (closeSdk) {
          if (primaryFailure != null) {
            closeQuietly(sdkToFlush, primaryFailure);
          } else {
            sdkToFlush.close();
          }
        }
      }
    }
  }

  private static void flushSdk(OpenTelemetrySdk sdk, boolean waitForCompletion) {
    try {
      CompletableResultCode flushResult = sdk.getSdkMeterProvider().forceFlush();
      if (!waitForCompletion) {
        return;
      }
      if (!flushResult.join(10, TimeUnit.SECONDS).isSuccess()) {
        LOG.warn("OpenTelemetry SDK forceFlush timed out or failed before completion");
      }
    } catch (Exception e) {
      LOG.warn("Exception encountered during OpenTelemetry SDK forceFlush", e);
    }
  }

  private OpenTelemetrySdk buildOpenTelemetrySdk(SdkKey key) {
    SdkMeterProvider meterProvider = getMeterProviderWithCloudMonitoringExporter(key);
    try {
      return OpenTelemetrySdk.builder().setMeterProvider(meterProvider).build();
    } catch (Throwable t) {
      closeQuietly(meterProvider, t);
      throw t;
    }
  }

  private SdkMeterProvider getMeterProviderWithCloudMonitoringExporter(SdkKey key) {
    Resource resource =
        Resource.getDefault().merge(getGcpResource()).merge(getInstanceResource(key));
    SdkMeterProviderBuilder meterProviderBuilder = SdkMeterProvider.builder().setResource(resource);
    MetricExporter cloudExporter =
        GoogleCloudMetricExporter.createWithConfiguration(getMetricConfiguration(key.projectId));
    PeriodicMetricReader metricReader = null;
    try {
      metricReader =
          PeriodicMetricReader.builder(cloudExporter).setInterval(key.exportInterval).build();

      // Dropping OTEL internal metrics to avoid high cardinality data points.
      meterProviderBuilder.registerView(
          InstrumentSelector.builder().setName("otel.sdk.*").build(),
          View.builder().setAggregation(Aggregation.drop()).build());

      return meterProviderBuilder.registerMetricReader(metricReader).build();
    } catch (Throwable t) {
      closeQuietly(metricReader != null ? metricReader : cloudExporter, t);
      throw t;
    }
  }

  private static void closeQuietly(Closeable closeable, Throwable primary) {
    try {
      closeable.close();
    } catch (Throwable closeThrowable) {
      if (closeThrowable != primary) {
        primary.addSuppressed(closeThrowable);
      }
    }
  }

  private Resource getInstanceResource(SdkKey key) {
    return Resource.builder()
        .put(AttributeKey.stringKey("service.instance.id"), serviceInstanceIdFor(key))
        .build();
  }

  static String serviceInstanceIdFor(SdkKey key) {
    String projectPart = key.projectId.map(id -> "p:" + id).orElse("none");
    String seed = JVM_INSTANCE_ID + "|" + projectPart + "|" + key.exportInterval.toMillis();
    return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8)).toString();
  }

  private Resource getGcpResource() {
    Resource gcpResource = Resource.empty();
    try {
      gcpResource = new GCPResourceProvider().createResource(null);
    } catch (Exception e) {
      LOG.warn("Failed to detect GCP platform attributes via GCPResourceProvider", e);
    }
    return gcpResource;
  }

  private MetricConfiguration getMetricConfiguration(Optional<String> projectId) {
    MetricConfiguration.Builder configBuilder = MetricConfiguration.builder();
    projectId.ifPresent(configBuilder::setProjectId);
    return configBuilder.build();
  }

  @VisibleForTesting
  static int getRegistrySize() {
    synchronized (REGISTRY_LOCK) {
      return REGISTRY.size();
    }
  }

  static final class SdkKey {
    private final Optional<String> projectId;
    private final Duration exportInterval;

    SdkKey(Optional<String> projectId, Duration exportInterval) {
      this.projectId = projectId;
      this.exportInterval = exportInterval;
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof SdkKey)) {
        return false;
      }
      SdkKey that = (SdkKey) other;
      return Objects.equals(projectId, that.projectId)
          && Objects.equals(exportInterval, that.exportInterval);
    }

    @Override
    public int hashCode() {
      return Objects.hash(projectId, exportInterval);
    }
  }

  private static final class SharedSdk {
    private final Object initLock = new Object();
    private int activeCount = 0;
    private volatile OpenTelemetrySdk sdk = null;
  }
}
