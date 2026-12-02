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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

import com.google.cloud.opentelemetry.metric.GoogleCloudMetricExporter;
import com.google.cloud.opentelemetry.metric.MetricConfiguration;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.metrics.InstrumentType;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

class CloudMonitoringOpenTelemetryProviderTest {

  private static final AttributeKey<String> SERVICE_INSTANCE_ID_KEY =
      AttributeKey.stringKey("service.instance.id");

  @Test
  void getOpenTelemetry_returnsNonNullInstance() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .build();

    try (CloudMonitoringOpenTelemetryProvider provider =
        new CloudMonitoringOpenTelemetryProvider(options)) {
      OpenTelemetry openTelemetry = provider.getOpenTelemetry();

      assertThat(openTelemetry).isNotNull();
    }
  }

  @Test
  void getOpenTelemetry_returnsSameInstanceOnMultipleCalls() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .build();

    try (CloudMonitoringOpenTelemetryProvider provider =
        new CloudMonitoringOpenTelemetryProvider(options)) {
      OpenTelemetry firstCall = provider.getOpenTelemetry();
      OpenTelemetry secondCall = provider.getOpenTelemetry();

      assertThat(firstCall).isSameInstanceAs(secondCall);
    }
  }

  @Test
  void getOpenTelemetry_withProjectId_returnsNonNullInstance() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setExportIntervalSeconds(30)
            .setProjectId("test-project-123")
            .build();

    try (CloudMonitoringOpenTelemetryProvider provider =
        new CloudMonitoringOpenTelemetryProvider(options)) {
      OpenTelemetry openTelemetry = provider.getOpenTelemetry();

      assertThat(openTelemetry).isNotNull();
    }
  }

  @Test
  void close_multipleTimes_returnsSafely() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .build();
    CloudMonitoringOpenTelemetryProvider provider =
        new CloudMonitoringOpenTelemetryProvider(options);

    provider.close();

    assertDoesNotThrow(provider::close);
  }

  @Test
  void close_withOtherActiveProvider_keepsSharedSdkOpenUntilLastProviderCloses() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .setExportIntervalSeconds(30)
            .build();

    OpenTelemetry otel1;
    try (CloudMonitoringOpenTelemetryProvider provider1 =
            new CloudMonitoringOpenTelemetryProvider(options);
        CloudMonitoringOpenTelemetryProvider provider2 =
            new CloudMonitoringOpenTelemetryProvider(options)) {
      otel1 = provider1.getOpenTelemetry();
      OpenTelemetry otel2 = provider2.getOpenTelemetry();
      assertThat(otel1).isSameInstanceAs(otel2);

      // Explicit close to drop the refcount to 1; implicit close at block exit is an idempotent
      // no-op.
      provider1.close();
      assertThat(provider2.getOpenTelemetry()).isSameInstanceAs(otel1);
    }

    try (CloudMonitoringOpenTelemetryProvider provider3 =
        new CloudMonitoringOpenTelemetryProvider(options)) {
      assertThat(provider3.getOpenTelemetry()).isNotSameInstanceAs(otel1);
    }
  }

  @Test
  void getOpenTelemetry_withDistinctOptions_returnsDistinctSdkInstances() {
    OpenTelemetryOptions projectA30s =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("project-a")
            .setExportIntervalSeconds(30)
            .build();
    OpenTelemetryOptions projectA60s =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("project-a")
            .setExportIntervalSeconds(60)
            .build();
    OpenTelemetryOptions projectB30s =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("project-b")
            .setExportIntervalSeconds(30)
            .build();

    List<CapturingMetricExporter> createdExporters = new ArrayList<>();
    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
        mockStatic(GoogleCloudMetricExporter.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenAnswer(
              invocation -> {
                CapturingMetricExporter exporter = new CapturingMetricExporter();
                createdExporters.add(exporter);
                return exporter;
              });

      OpenTelemetry otelA30s;
      try (CloudMonitoringOpenTelemetryProvider providerA30s =
              new CloudMonitoringOpenTelemetryProvider(projectA30s);
          CloudMonitoringOpenTelemetryProvider providerA60s =
              new CloudMonitoringOpenTelemetryProvider(projectA60s)) {
        otelA30s = providerA30s.getOpenTelemetry();
        OpenTelemetry otelA60s = providerA60s.getOpenTelemetry();
        OpenTelemetry otelB30s;
        String instanceIdB30s;
        CapturingMetricExporter exporterB30s;
        try (CloudMonitoringOpenTelemetryProvider providerB30s =
            new CloudMonitoringOpenTelemetryProvider(projectB30s)) {
          otelB30s = providerB30s.getOpenTelemetry();

          assertThat(otelB30s).isNotSameInstanceAs(otelA30s);
          assertThat(otelA60s).isNotSameInstanceAs(otelA30s);
          assertThat(otelB30s).isNotSameInstanceAs(otelA60s);
          assertThat(createdExporters).hasSize(3);

          String instanceIdA30s = captureServiceInstanceId(otelA30s, createdExporters.get(0));
          String instanceIdA60s = captureServiceInstanceId(otelA60s, createdExporters.get(1));
          exporterB30s = createdExporters.get(2);
          instanceIdB30s = captureServiceInstanceId(otelB30s, exporterB30s);

          assertThat(instanceIdA30s).isNotEmpty();
          assertThat(instanceIdA60s).isNotEqualTo(instanceIdA30s);
          assertThat(instanceIdB30s).isNotEqualTo(instanceIdA30s);
          assertThat(instanceIdB30s).isNotEqualTo(instanceIdA60s);
        }

        assertThat(exporterB30s.shutdownCount.get()).isEqualTo(1);
        // Closing providerB30s must not close or displace active entries for other keys.
        assertThat(providerA30s.getOpenTelemetry()).isSameInstanceAs(otelA30s);
        assertThat(providerA60s.getOpenTelemetry()).isSameInstanceAs(otelA60s);
        try (CloudMonitoringOpenTelemetryProvider secondProviderA30s =
                new CloudMonitoringOpenTelemetryProvider(projectA30s);
            CloudMonitoringOpenTelemetryProvider secondProviderB30s =
                new CloudMonitoringOpenTelemetryProvider(projectB30s)) {
          assertThat(secondProviderA30s.getOpenTelemetry()).isSameInstanceAs(otelA30s);
          OpenTelemetry reopenedOtelB30s = secondProviderB30s.getOpenTelemetry();
          assertThat(reopenedOtelB30s).isNotSameInstanceAs(otelB30s);
          assertThat(createdExporters).hasSize(4);

          String reopenedInstanceIdB30s =
              captureServiceInstanceId(reopenedOtelB30s, createdExporters.get(3));
          assertThat(reopenedInstanceIdB30s).isEqualTo(instanceIdB30s);
        }
      }
    }
  }

  @Test
  void getOpenTelemetry_afterInitializationFailureAndClose_allowsSubsequentProviderToSucceed() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-init-failure")
            .setExportIntervalSeconds(30)
            .build();
    AtomicInteger exporterCreations = new AtomicInteger();

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
        mockStatic(GoogleCloudMetricExporter.class, CALLS_REAL_METHODS)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenAnswer(
              invocation -> {
                if (exporterCreations.incrementAndGet() == 1) {
                  throw new IllegalStateException("Simulated exporter initialization failure");
                }
                return invocation.callRealMethod();
              });

      try (CloudMonitoringOpenTelemetryProvider failedProvider =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        assertThrows(IllegalStateException.class, failedProvider::getOpenTelemetry);
      }

      try (CloudMonitoringOpenTelemetryProvider recoveryProvider =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        OpenTelemetry openTelemetry = recoveryProvider.getOpenTelemetry();
        assertThat(openTelemetry).isNotNull();
        assertThat(exporterCreations.get()).isEqualTo(2);
      }
    }
  }

  @Test
  void getOpenTelemetry_withNonPositiveExportInterval_throwsAndClosesCleanly() {
    OpenTelemetryOptions invalidOptions =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-invalid-interval")
            .setExportIntervalSeconds(0)
            .build();

    CloudMonitoringOpenTelemetryProvider provider =
        new CloudMonitoringOpenTelemetryProvider(invalidOptions);
    assertThrows(IllegalArgumentException.class, provider::getOpenTelemetry);
    assertDoesNotThrow(provider::close);
    assertThrows(IllegalStateException.class, provider::getOpenTelemetry);
  }

  @Test
  void getOpenTelemetry_afterClose_throwsIllegalStateException() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-closed")
            .setExportIntervalSeconds(30)
            .build();

    try (CloudMonitoringOpenTelemetryProvider activeProvider =
        new CloudMonitoringOpenTelemetryProvider(options)) {
      activeProvider.getOpenTelemetry();
      CloudMonitoringOpenTelemetryProvider closedProvider =
          new CloudMonitoringOpenTelemetryProvider(options);
      closedProvider.close();

      assertThrows(IllegalStateException.class, closedProvider::getOpenTelemetry);
    }
  }

  @Test
  void getOpenTelemetry_whenBlockedBuildingKeyA_doesNotBlockOtherKeyOrSameKeyLifecycle()
      throws Exception {
    OpenTelemetryOptions optionsA =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-blocked-a")
            .setExportIntervalSeconds(30)
            .build();
    OpenTelemetryOptions optionsB =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-unblocked-b")
            .setExportIntervalSeconds(30)
            .build();

    CountDownLatch buildingStarted = new CountDownLatch(1);
    CountDownLatch releaseBuild = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try (CloudMonitoringOpenTelemetryProvider providerA =
        new CloudMonitoringOpenTelemetryProvider(optionsA)) {
      Future<OpenTelemetry> buildKeyAFuture =
          executor.submit(
              () -> {
                try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
                    mockStatic(GoogleCloudMetricExporter.class)) {
                  exporterMock
                      .when(
                          () ->
                              GoogleCloudMetricExporter.createWithConfiguration(
                                  any(MetricConfiguration.class)))
                      .thenAnswer(
                          invocation -> {
                            buildingStarted.countDown();
                            assertThat(releaseBuild.await(10, TimeUnit.SECONDS)).isTrue();
                            return new CapturingMetricExporter();
                          });
                  return providerA.getOpenTelemetry();
                }
              });

      assertThat(buildingStarted.await(5, TimeUnit.SECONDS)).isTrue();

      Future<?> unrelatedOpsFuture =
          executor.submit(
              () -> {
                try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
                    mockStatic(GoogleCloudMetricExporter.class)) {
                  exporterMock
                      .when(
                          () ->
                              GoogleCloudMetricExporter.createWithConfiguration(
                                  any(MetricConfiguration.class)))
                      .thenAnswer(invocation -> new CapturingMetricExporter());
                  try (CloudMonitoringOpenTelemetryProvider providerB =
                      new CloudMonitoringOpenTelemetryProvider(optionsB)) {
                    assertThat(providerB.getOpenTelemetry()).isNotNull();
                  }
                  // Constructing and closing another provider for key A must not block on key A's
                  // in-flight initLock either.
                  CloudMonitoringOpenTelemetryProvider secondProviderA =
                      new CloudMonitoringOpenTelemetryProvider(optionsA);
                  secondProviderA.close();
                }
              });

      unrelatedOpsFuture.get(5, TimeUnit.SECONDS);
      releaseBuild.countDown();
      assertThat(buildKeyAFuture.get(5, TimeUnit.SECONDS)).isNotNull();
    } finally {
      releaseBuild.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void getOpenTelemetry_whenClosedDuringBuild_closesDiscardedSdkAndThrowsIllegalStateException()
      throws Exception {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-close-during-build")
            .setExportIntervalSeconds(30)
            .build();

    CountDownLatch buildingStarted = new CountDownLatch(1);
    CountDownLatch releaseBuild = new CountDownLatch(1);
    CapturingMetricExporter discardedExporter = new CapturingMetricExporter();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options);
      Future<IllegalStateException> getFuture =
          executor.submit(
              () -> {
                try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
                    mockStatic(GoogleCloudMetricExporter.class)) {
                  exporterMock
                      .when(
                          () ->
                              GoogleCloudMetricExporter.createWithConfiguration(
                                  any(MetricConfiguration.class)))
                      .thenAnswer(
                          invocation -> {
                            buildingStarted.countDown();
                            assertThat(releaseBuild.await(10, TimeUnit.SECONDS)).isTrue();
                            return discardedExporter;
                          });
                  return assertThrows(IllegalStateException.class, provider::getOpenTelemetry);
                }
              });

      assertThat(buildingStarted.await(5, TimeUnit.SECONDS)).isTrue();
      provider.close();
      releaseBuild.countDown();

      IllegalStateException thrown = getFuture.get(5, TimeUnit.SECONDS);
      assertThat(thrown).hasMessageThat().contains("closed");
      assertThat(discardedExporter.shutdownCount.get()).isEqualTo(1);

      try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
          mockStatic(GoogleCloudMetricExporter.class)) {
        exporterMock
            .when(
                () ->
                    GoogleCloudMetricExporter.createWithConfiguration(
                        any(MetricConfiguration.class)))
            .thenAnswer(invocation -> new CapturingMetricExporter());
        try (CloudMonitoringOpenTelemetryProvider freshProvider =
            new CloudMonitoringOpenTelemetryProvider(options)) {
          assertThat(freshProvider.getOpenTelemetry()).isNotNull();
        }
      }
    } finally {
      releaseBuild.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void close_whenExportThrowsErrorDuringFlush_stillShutsDownSdk() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-flush-error")
            .setExportIntervalSeconds(30)
            .build();
    CapturingMetricExporter failingExporter =
        new CapturingMetricExporter(/* throwErrorOnExport= */ true);

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
        mockStatic(GoogleCloudMetricExporter.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenReturn(failingExporter);

      CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options);
      OpenTelemetry openTelemetry = provider.getOpenTelemetry();
      openTelemetry.getMeter("test").counterBuilder("test.metric").build().add(1);

      assertDoesNotThrow(provider::close);
      assertThat(failingExporter.shutdownCount.get()).isEqualTo(1);
    }
  }

  private static String captureServiceInstanceId(
      OpenTelemetry openTelemetry, CapturingMetricExporter exporter) {
    assertThat(openTelemetry).isInstanceOf(OpenTelemetrySdk.class);
    openTelemetry.getMeter("test").counterBuilder("test.metric").build().add(1);
    CompletableResultCode flush =
        ((OpenTelemetrySdk) openTelemetry).getSdkMeterProvider().forceFlush();
    assertThat(flush.join(5, TimeUnit.SECONDS).isSuccess()).isTrue();
    assertThat(exporter.exportedMetrics).isNotEmpty();
    return exporter.exportedMetrics.get(0).getResource().getAttribute(SERVICE_INSTANCE_ID_KEY);
  }

  private static final class CapturingMetricExporter implements MetricExporter {
    private final List<MetricData> exportedMetrics = new CopyOnWriteArrayList<>();
    private final AtomicInteger shutdownCount = new AtomicInteger();
    private final boolean throwErrorOnExport;

    CapturingMetricExporter() {
      this(false);
    }

    CapturingMetricExporter(boolean throwErrorOnExport) {
      this.throwErrorOnExport = throwErrorOnExport;
    }

    @Override
    public AggregationTemporality getAggregationTemporality(InstrumentType instrumentType) {
      return AggregationTemporality.CUMULATIVE;
    }

    @Override
    public CompletableResultCode export(Collection<MetricData> metrics) {
      if (throwErrorOnExport) {
        throw new AssertionError("Simulated export error");
      }
      exportedMetrics.addAll(metrics);
      return CompletableResultCode.ofSuccess();
    }

    @Override
    public CompletableResultCode flush() {
      return CompletableResultCode.ofSuccess();
    }

    @Override
    public CompletableResultCode shutdown() {
      shutdownCount.incrementAndGet();
      return CompletableResultCode.ofSuccess();
    }
  }
}
