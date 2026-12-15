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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.gcs.analyticscore.common.telemetry.CloudMonitoringOpenTelemetryProvider.SdkKey;
import com.google.cloud.opentelemetry.metric.GoogleCloudMetricExporter;
import com.google.cloud.opentelemetry.metric.MetricConfiguration;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.contrib.gcp.resource.GCPResourceProvider;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.metrics.InstrumentSelector;
import io.opentelemetry.sdk.metrics.InstrumentType;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.SdkMeterProviderBuilder;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReaderBuilder;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.Answers;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

class CloudMonitoringOpenTelemetryProviderTest {

  private static final AttributeKey<String> SERVICE_INSTANCE_ID_KEY =
      AttributeKey.stringKey("service.instance.id");

  @AfterEach
  void assertRegistryEmpty() {
    assertThat(CloudMonitoringOpenTelemetryProvider.getRegistrySize()).isEqualTo(0);
  }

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
    OpenTelemetryOptions projectA30s = options("project-a", 30);
    OpenTelemetryOptions projectA60s = options("project-a", 60);
    OpenTelemetryOptions projectB30s = options("project-b", 30);

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
        mockStatic(GoogleCloudMetricExporter.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenAnswer(invocation -> new CapturingMetricExporter());

      try (CloudMonitoringOpenTelemetryProvider providerA30s =
              new CloudMonitoringOpenTelemetryProvider(projectA30s);
          CloudMonitoringOpenTelemetryProvider providerA60s =
              new CloudMonitoringOpenTelemetryProvider(projectA60s);
          CloudMonitoringOpenTelemetryProvider providerB30s =
              new CloudMonitoringOpenTelemetryProvider(projectB30s)) {
        OpenTelemetry otelA30s = providerA30s.getOpenTelemetry();
        OpenTelemetry otelA60s = providerA60s.getOpenTelemetry();
        OpenTelemetry otelB30s = providerB30s.getOpenTelemetry();

        assertThat(otelA60s).isNotSameInstanceAs(otelA30s);
        assertThat(otelB30s).isNotSameInstanceAs(otelA30s);
        assertThat(otelB30s).isNotSameInstanceAs(otelA60s);
      }
    }
  }

  @Test
  void getOpenTelemetry_withDistinctOptions_assignsDistinctServiceInstanceIds() {
    OpenTelemetryOptions projectA30s = options("project-a-id", 30);
    OpenTelemetryOptions projectA60s = options("project-a-id", 60);
    OpenTelemetryOptions projectB30s = options("project-b-id", 30);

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

      try (CloudMonitoringOpenTelemetryProvider providerA30s =
              new CloudMonitoringOpenTelemetryProvider(projectA30s);
          CloudMonitoringOpenTelemetryProvider providerA60s =
              new CloudMonitoringOpenTelemetryProvider(projectA60s);
          CloudMonitoringOpenTelemetryProvider providerB30s =
              new CloudMonitoringOpenTelemetryProvider(projectB30s)) {
        String instanceIdA30s =
            captureServiceInstanceId(providerA30s.getOpenTelemetry(), createdExporters.get(0));
        String instanceIdA60s =
            captureServiceInstanceId(providerA60s.getOpenTelemetry(), createdExporters.get(1));
        String instanceIdB30s =
            captureServiceInstanceId(providerB30s.getOpenTelemetry(), createdExporters.get(2));

        assertThat(instanceIdA30s).isNotEmpty();
        assertThat(instanceIdA60s).isNotEqualTo(instanceIdA30s);
        assertThat(instanceIdB30s).isNotEqualTo(instanceIdA30s);
        assertThat(instanceIdB30s).isNotEqualTo(instanceIdA60s);
      }
    }
  }

  @Test
  void close_withDistinctOptions_doesNotShutDownOtherConfigurations() {
    OpenTelemetryOptions projectA30s = options("project-a-iso", 30);
    OpenTelemetryOptions projectA60s = options("project-a-iso", 60);
    OpenTelemetryOptions projectB30s = options("project-b-iso", 30);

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

      try (CloudMonitoringOpenTelemetryProvider providerA30s =
              new CloudMonitoringOpenTelemetryProvider(projectA30s);
          CloudMonitoringOpenTelemetryProvider providerA60s =
              new CloudMonitoringOpenTelemetryProvider(projectA60s)) {
        OpenTelemetry otelA30s = providerA30s.getOpenTelemetry();
        OpenTelemetry otelA60s = providerA60s.getOpenTelemetry();
        CapturingMetricExporter exporterB30s;
        try (CloudMonitoringOpenTelemetryProvider providerB30s =
            new CloudMonitoringOpenTelemetryProvider(projectB30s)) {
          providerB30s.getOpenTelemetry();
          exporterB30s = createdExporters.get(2);
        }

        assertThat(exporterB30s.shutdownCount.get()).isEqualTo(1);
        assertThat(providerA30s.getOpenTelemetry()).isSameInstanceAs(otelA30s);
        assertThat(providerA60s.getOpenTelemetry()).isSameInstanceAs(otelA60s);
        try (CloudMonitoringOpenTelemetryProvider secondProviderA30s =
            new CloudMonitoringOpenTelemetryProvider(projectA30s)) {
          assertThat(secondProviderA30s.getOpenTelemetry()).isSameInstanceAs(otelA30s);
        }
      }
    }
  }

  @Test
  void getOpenTelemetry_afterClosingAndReopeningSameConfiguration_preservesServiceInstanceId() {
    OpenTelemetryOptions options = options("project-reopen-id", 30);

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

      OpenTelemetry initialOtel;
      String initialInstanceId;
      try (CloudMonitoringOpenTelemetryProvider initialProvider =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        initialOtel = initialProvider.getOpenTelemetry();
        initialInstanceId = captureServiceInstanceId(initialOtel, createdExporters.get(0));
      }

      try (CloudMonitoringOpenTelemetryProvider reopenedProvider =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        OpenTelemetry reopenedOtel = reopenedProvider.getOpenTelemetry();
        assertThat(reopenedOtel).isNotSameInstanceAs(initialOtel);
        String reopenedInstanceId = captureServiceInstanceId(reopenedOtel, createdExporters.get(1));
        assertThat(reopenedInstanceId).isEqualTo(initialInstanceId);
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
        mockStatic(GoogleCloudMetricExporter.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenAnswer(
              invocation -> {
                if (exporterCreations.incrementAndGet() == 1) {
                  throw new IllegalStateException("Simulated exporter initialization failure");
                }
                return new CapturingMetricExporter();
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
  void constructor_withNonPositiveExportInterval_throwsWithoutMutatingRegistry() {
    for (int invalidIntervalSeconds : new int[] {0, -1}) {
      OpenTelemetryOptions invalidOptions =
          OpenTelemetryOptions.builder()
              .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
              .setProjectId("test-project-invalid-interval-" + invalidIntervalSeconds)
              .setExportIntervalSeconds(invalidIntervalSeconds)
              .autoBuild();

      try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
              mockStatic(GoogleCloudMetricExporter.class);
          MockedConstruction<GCPResourceProvider> gcpResourceProviderMock =
              mockConstruction(GCPResourceProvider.class)) {
        assertThrows(
            IllegalArgumentException.class,
            () -> new CloudMonitoringOpenTelemetryProvider(invalidOptions));
        exporterMock.verifyNoInteractions();
        assertThat(gcpResourceProviderMock.constructed()).isEmpty();
        assertThat(CloudMonitoringOpenTelemetryProvider.getRegistrySize()).isEqualTo(0);
      }
    }
  }

  @Test
  void getOpenTelemetry_afterClose_throwsIllegalStateException() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-closed")
            .setExportIntervalSeconds(30)
            .build();

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
        mockStatic(GoogleCloudMetricExporter.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenReturn(new CapturingMetricExporter());

      try (CloudMonitoringOpenTelemetryProvider activeProvider =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        activeProvider.getOpenTelemetry();
        CloudMonitoringOpenTelemetryProvider closedProvider =
            new CloudMonitoringOpenTelemetryProvider(options);
        closedProvider.close();

        assertThrows(IllegalStateException.class, closedProvider::getOpenTelemetry);
      }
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
    try (CloudMonitoringOpenTelemetryProvider provider =
        new CloudMonitoringOpenTelemetryProvider(options)) {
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
  void close_whenFlushResultFails_stillShutsDownSdk() {
    OpenTelemetryOptions options = options("test-project-flush-result-failure", 30);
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
      boolean closeAttempted = false;
      try {
        OpenTelemetry openTelemetry = provider.getOpenTelemetry();
        openTelemetry.getMeter("test").counterBuilder("test.metric").build().add(1);

        closeAttempted = true;
        assertDoesNotThrow(provider::close);
        assertThat(failingExporter.shutdownCount.get()).isEqualTo(1);
      } finally {
        if (!closeAttempted) {
          provider.close();
        }
      }
    }
  }

  @Test
  void getOpenTelemetry_whenContendedOnInitLock_returnsSharedSdkBuiltByFirstThread()
      throws Exception {
    OpenTelemetryOptions options = options("test-project-init-lock-shared", 30);
    CountDownLatch buildingStarted = new CountDownLatch(1);
    CountDownLatch releaseBuild = new CountDownLatch(1);
    CountDownLatch waiterStarted = new CountDownLatch(1);
    AtomicInteger exporterCreations = new AtomicInteger();
    AtomicReference<Thread> builderThread = new AtomicReference<>();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (CloudMonitoringOpenTelemetryProvider provider1 =
            new CloudMonitoringOpenTelemetryProvider(options);
        CloudMonitoringOpenTelemetryProvider provider2 =
            new CloudMonitoringOpenTelemetryProvider(options)) {
      Future<OpenTelemetry> firstGet =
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
                            exporterCreations.incrementAndGet();
                            builderThread.set(Thread.currentThread());
                            buildingStarted.countDown();
                            assertThat(releaseBuild.await(10, TimeUnit.SECONDS)).isTrue();
                            return new CapturingMetricExporter();
                          });
                  return provider1.getOpenTelemetry();
                }
              });

      assertThat(buildingStarted.await(5, TimeUnit.SECONDS)).isTrue();

      AtomicReference<OpenTelemetry> waiterResult = new AtomicReference<>();
      Thread waiterThread =
          new Thread(
              () -> {
                waiterStarted.countDown();
                waiterResult.set(provider2.getOpenTelemetry());
              });
      waiterThread.start();
      assertThat(waiterStarted.await(5, TimeUnit.SECONDS)).isTrue();
      waitUntilBlocked(waiterThread, builderThread.get());

      releaseBuild.countDown();
      OpenTelemetry otel1 = firstGet.get(5, TimeUnit.SECONDS);
      waiterThread.join(5000);
      assertThat(waiterThread.isAlive()).isFalse();
      assertThat(waiterResult.get()).isSameInstanceAs(otel1);
      assertThat(exporterCreations.get()).isEqualTo(1);
    } finally {
      releaseBuild.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void getOpenTelemetry_whenClosedWhileWaitingOnInitLock_throwsIllegalStateException()
      throws Exception {
    OpenTelemetryOptions options = options("test-project-init-lock-closed", 30);
    CountDownLatch buildingStarted = new CountDownLatch(1);
    CountDownLatch releaseBuild = new CountDownLatch(1);
    CountDownLatch waiterStarted = new CountDownLatch(1);
    AtomicReference<Thread> builderThread = new AtomicReference<>();
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (CloudMonitoringOpenTelemetryProvider provider1 =
            new CloudMonitoringOpenTelemetryProvider(options);
        CloudMonitoringOpenTelemetryProvider provider2 =
            new CloudMonitoringOpenTelemetryProvider(options)) {
      Future<OpenTelemetry> firstGet =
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
                            builderThread.set(Thread.currentThread());
                            buildingStarted.countDown();
                            assertThat(releaseBuild.await(10, TimeUnit.SECONDS)).isTrue();
                            return new CapturingMetricExporter();
                          });
                  return provider1.getOpenTelemetry();
                }
              });

      assertThat(buildingStarted.await(5, TimeUnit.SECONDS)).isTrue();

      AtomicReference<Throwable> waiterFailure = new AtomicReference<>();
      Thread waiterThread =
          new Thread(
              () -> {
                waiterStarted.countDown();
                try {
                  provider2.getOpenTelemetry();
                } catch (Throwable t) {
                  waiterFailure.set(t);
                }
              });
      waiterThread.start();
      assertThat(waiterStarted.await(5, TimeUnit.SECONDS)).isTrue();
      waitUntilBlocked(waiterThread, builderThread.get());

      provider2.close();
      releaseBuild.countDown();

      assertThat(firstGet.get(5, TimeUnit.SECONDS)).isNotNull();
      waiterThread.join(5000);
      assertThat(waiterThread.isAlive()).isFalse();
      assertThat(waiterFailure.get()).isInstanceOf(IllegalStateException.class);
      assertThat(waiterFailure.get()).hasMessageThat().contains("closed");
    } finally {
      releaseBuild.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void getOpenTelemetry_whenGcpResourceProviderThrows_fallsBackToEmptyResource() {
    OpenTelemetryOptions options = options("test-project-gcp-resource-fail", 30);

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedConstruction<GCPResourceProvider> ignored =
            mockConstruction(
                GCPResourceProvider.class,
                (mock, context) ->
                    when(mock.createResource(null))
                        .thenThrow(new RuntimeException("Simulated metadata failure")))) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenReturn(new CapturingMetricExporter());

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        assertThat(provider.getOpenTelemetry()).isNotNull();
      }
    }
  }

  @Test
  void sdkKey_equalsAndHashCode_followValueEqualityContract() {
    SdkKey key = new SdkKey(Optional.of("project-a"), Duration.ofSeconds(30));
    SdkKey equalKey = new SdkKey(Optional.of("project-a"), Duration.ofSeconds(30));
    SdkKey differentProject = new SdkKey(Optional.of("project-b"), Duration.ofSeconds(30));
    SdkKey differentInterval = new SdkKey(Optional.of("project-a"), Duration.ofSeconds(60));

    assertThat(key.equals(key)).isTrue();
    assertThat(key.equals(equalKey)).isTrue();
    assertThat(key.hashCode()).isEqualTo(equalKey.hashCode());
    assertThat(key.equals(differentProject)).isFalse();
    assertThat(key.equals(differentInterval)).isFalse();
    Object notAKey = "not-a-key";
    assertThat(key).isNotEqualTo(notAKey);
    assertThat(key.equals(null)).isFalse();
  }

  @Test
  void getOpenTelemetry_whenMetricReaderBuildFails_closesExporter() {
    OpenTelemetryOptions options = options("test-project-reader-build-fail", 30);
    CapturingMetricExporter exporter = new CapturingMetricExporter();
    IllegalStateException primaryFailure = new IllegalStateException("reader build failed");

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<PeriodicMetricReader> readerMock = mockStatic(PeriodicMetricReader.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenReturn(exporter);
      readerMock.when(() -> PeriodicMetricReader.builder(any())).thenThrow(primaryFailure);

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        IllegalStateException thrown =
            assertThrows(IllegalStateException.class, provider::getOpenTelemetry);

        assertThat(thrown).isSameInstanceAs(primaryFailure);
        assertThat(exporter.shutdownCount.get()).isEqualTo(1);
      }
    }
  }

  @Test
  void getOpenTelemetry_failsAfterReaderBuilt_closesReader() throws IOException {
    OpenTelemetryOptions options = options("test-project-after-reader-fail", 30);
    PeriodicMetricReaderBuilder mockReaderBuilder =
        mock(PeriodicMetricReaderBuilder.class, Answers.RETURNS_SELF);
    PeriodicMetricReader mockReader = mock(PeriodicMetricReader.class);
    when(mockReaderBuilder.build()).thenReturn(mockReader);
    IllegalStateException failure = new IllegalStateException("view registration failed");

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<PeriodicMetricReader> readerMock = mockStatic(PeriodicMetricReader.class);
        MockedStatic<InstrumentSelector> selectorMock = mockStatic(InstrumentSelector.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenReturn(new CapturingMetricExporter());
      readerMock.when(() -> PeriodicMetricReader.builder(any())).thenReturn(mockReaderBuilder);
      selectorMock.when(InstrumentSelector::builder).thenThrow(failure);

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        IllegalStateException thrown =
            assertThrows(IllegalStateException.class, provider::getOpenTelemetry);

        assertThat(thrown).isSameInstanceAs(failure);
        verify(mockReader).close();
      }
    }
  }

  @Test
  void getOpenTelemetry_sdkBuildFails_closesMeterProvider() {
    OpenTelemetryOptions options = options("test-project-sdk-build-fail", 30);
    CapturingMetricExporter exporter = new CapturingMetricExporter();
    LinkageError failure = new LinkageError("sdk build failed");

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<OpenTelemetrySdk> sdkMock = mockStatic(OpenTelemetrySdk.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenReturn(exporter);
      sdkMock.when(OpenTelemetrySdk::builder).thenThrow(failure);

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        LinkageError thrown = assertThrows(LinkageError.class, provider::getOpenTelemetry);

        assertThat(thrown).isSameInstanceAs(failure);
        assertThat(exporter.shutdownCount.get()).isEqualTo(1);
      }
    }
  }

  @Test
  void getOpenTelemetry_cleanupFails_addsSuppressed() throws IOException {
    OpenTelemetryOptions options = options("test-project-cleanup-suppressed", 30);
    MetricExporter failingExporter = mock(MetricExporter.class);
    IOException closeFailure = new IOException("close failed");
    doThrow(closeFailure).when(failingExporter).close();
    IllegalStateException primaryFailure = new IllegalStateException("reader build failed");

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<PeriodicMetricReader> readerMock = mockStatic(PeriodicMetricReader.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenReturn(failingExporter);
      readerMock.when(() -> PeriodicMetricReader.builder(any())).thenThrow(primaryFailure);

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        IllegalStateException thrown =
            assertThrows(IllegalStateException.class, provider::getOpenTelemetry);

        assertThat(thrown).isSameInstanceAs(primaryFailure);
        assertThat(thrown.getSuppressed()).asList().containsExactly(closeFailure);
      }
    }
  }

  @Test
  void getOpenTelemetry_cleanupThrowsPrimary_skipsSelfSuppression() throws IOException {
    OpenTelemetryOptions options = options("test-project-cleanup-self-suppression", 30);
    MetricExporter failingExporter = mock(MetricExporter.class);
    IllegalStateException primaryFailure = new IllegalStateException("shared failure");
    doThrow(primaryFailure).when(failingExporter).close();

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<PeriodicMetricReader> readerMock = mockStatic(PeriodicMetricReader.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenReturn(failingExporter);
      readerMock.when(() -> PeriodicMetricReader.builder(any())).thenThrow(primaryFailure);

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        IllegalStateException thrown =
            assertThrows(IllegalStateException.class, provider::getOpenTelemetry);

        assertThat(thrown).isSameInstanceAs(primaryFailure);
        assertThat(thrown.getSuppressed()).isEmpty();
      }
    }
  }

  @Test
  void close_flushThrowsError_closesSdk() {
    OpenTelemetryOptions options = options("test-project-close-flush-error", 30);
    CapturingMetricExporter exporter = new CapturingMetricExporter();
    LinkageError primary = new LinkageError("flush error");
    SdkMeterProviderBuilder failingBuilder = meterProviderBuilderFailingFlush(primary);

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<SdkMeterProvider> meterProviderMock = mockStatic(SdkMeterProvider.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenReturn(exporter);
      meterProviderMock.when(SdkMeterProvider::builder).thenReturn(failingBuilder);

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        provider.getOpenTelemetry();

        LinkageError thrown = assertThrows(LinkageError.class, provider::close);

        assertThat(thrown).isSameInstanceAs(primary);
        assertThat(thrown.getSuppressed()).isEmpty();
        assertThat(exporter.shutdownCount.get()).isEqualTo(1);
      }
    }
  }

  @Test
  void close_flushThrowsException_closesSdk() {
    OpenTelemetryOptions options = options("test-project-close-flush-exception", 30);
    CapturingMetricExporter exporter = new CapturingMetricExporter();
    SdkMeterProviderBuilder failingBuilder =
        meterProviderBuilderFailingFlush(new IllegalStateException("flush exception"));

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<SdkMeterProvider> meterProviderMock = mockStatic(SdkMeterProvider.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenReturn(exporter);
      meterProviderMock.when(SdkMeterProvider::builder).thenReturn(failingBuilder);

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        provider.getOpenTelemetry();

        provider.close();

        assertThat(exporter.shutdownCount.get()).isEqualTo(1);
      }
    }
  }

  private static SdkMeterProviderBuilder meterProviderBuilderFailingFlush(Throwable failure) {
    SdkMeterProviderBuilder builder = spy(SdkMeterProvider.builder());
    doAnswer(
            invocation -> {
              SdkMeterProvider meterProvider = spy((SdkMeterProvider) invocation.callRealMethod());
              doThrow(failure).when(meterProvider).forceFlush();
              return meterProvider;
            })
        .when(builder)
        .build();
    return builder;
  }

  private static void waitUntilBlocked(Thread thread, Thread lockOwner) {
    ThreadMXBean threadMxBean = ManagementFactory.getThreadMXBean();
    long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (true) {
      ThreadInfo threadInfo = threadMxBean.getThreadInfo(thread.getId(), 4);
      if (threadInfo == null || threadInfo.getThreadState() == Thread.State.TERMINATED) {
        throw new AssertionError("Expected thread to block on initLock, but it terminated");
      }
      StackTraceElement[] stackTrace = threadInfo.getStackTrace();
      if (threadInfo.getThreadState() == Thread.State.BLOCKED
          && threadInfo.getLockOwnerId() == lockOwner.getId()
          && stackTrace.length > 0
          && CloudMonitoringOpenTelemetryProvider.class
              .getName()
              .equals(stackTrace[0].getClassName())
          && "getOpenTelemetry".equals(stackTrace[0].getMethodName())) {
        return;
      }
      assertThat(System.nanoTime()).isLessThan(deadlineNanos);
      LockSupport.parkNanos(1_000_000L);
    }
  }

  private static OpenTelemetryOptions options(String projectId, int exportIntervalSeconds) {
    return OpenTelemetryOptions.builder()
        .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
        .setProjectId(projectId)
        .setExportIntervalSeconds(exportIntervalSeconds)
        .build();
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
