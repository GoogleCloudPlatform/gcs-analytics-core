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
import io.opentelemetry.sdk.metrics.InstrumentType;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.SdkMeterProviderBuilder;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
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
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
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
  void getOpenTelemetry_withNonPositiveExportInterval_throwsAndClosesCleanly() {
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
        CloudMonitoringOpenTelemetryProvider provider =
            new CloudMonitoringOpenTelemetryProvider(invalidOptions);
        boolean closeAttempted = false;
        try {
          assertThrows(IllegalArgumentException.class, provider::getOpenTelemetry);
          exporterMock.verifyNoInteractions();
          assertThat(gcpResourceProviderMock.constructed()).isEmpty();
          closeAttempted = true;
          assertDoesNotThrow(provider::close);
          assertThrows(IllegalStateException.class, provider::getOpenTelemetry);
        } finally {
          if (!closeAttempted) {
            provider.close();
          }
        }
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
  void close_whenExportThrowsErrorDuringFlush_stillShutsDownSdk() {
    OpenTelemetryOptions options = options("test-project-flush-error", 30);
    CapturingMetricExporter exporter = new CapturingMetricExporter();
    SdkMeterProviderBuilder realMpBuilder = SdkMeterProvider.builder();

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<SdkMeterProvider> mpMock = mockStatic(SdkMeterProvider.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenReturn(exporter);
      SdkMeterProviderBuilder mockMpBuilder = spyMeterProviderBuilder(realMpBuilder);
      mpMock.when(SdkMeterProvider::builder).thenReturn(mockMpBuilder);
      when(mockMpBuilder.build())
          .thenAnswer(
              invocation -> {
                SdkMeterProvider spyMp = spy(realMpBuilder.build());
                doThrow(new AssertionError("Simulated forceFlush error")).when(spyMp).forceFlush();
                return spyMp;
              });

      CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options);
      boolean closeAttempted = false;
      try {
        provider.getOpenTelemetry();

        closeAttempted = true;
        AssertionError thrown = assertThrows(AssertionError.class, provider::close);

        assertThat(thrown).hasMessageThat().isEqualTo("Simulated forceFlush error");
        assertThat(thrown.getSuppressed()).isEmpty();
        assertThat(exporter.shutdownCount.get()).isEqualTo(1);
      } finally {
        if (!closeAttempted) {
          provider.close();
        }
      }
    }
  }

  @Test
  void close_whenFlushThrowsErrorAndSdkCloseThrows_attachesCloseFailureAsSuppressed() {
    OpenTelemetryOptions options = options("test-project-flush-error-and-close-throws", 30);
    CapturingMetricExporter exporter = new CapturingMetricExporter();
    SdkMeterProviderBuilder realMpBuilder = SdkMeterProvider.builder();
    IllegalStateException closeFailure = new IllegalStateException("Simulated sdk close failure");
    AtomicReference<SdkMeterProvider> realMpRef = new AtomicReference<>();

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<SdkMeterProvider> mpMock = mockStatic(SdkMeterProvider.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenReturn(exporter);
      SdkMeterProviderBuilder mockMpBuilder = spyMeterProviderBuilder(realMpBuilder);
      mpMock.when(SdkMeterProvider::builder).thenReturn(mockMpBuilder);
      when(mockMpBuilder.build())
          .thenAnswer(
              invocation -> {
                SdkMeterProvider realMp = realMpBuilder.build();
                realMpRef.set(realMp);
                SdkMeterProvider spyMp = spy(realMp);
                doThrow(new AssertionError("Simulated forceFlush error")).when(spyMp).forceFlush();
                doThrow(closeFailure).when(spyMp).shutdown();
                return spyMp;
              });

      CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options);
      boolean closeAttempted = false;
      try {
        provider.getOpenTelemetry();

        closeAttempted = true;
        AssertionError thrown = assertThrows(AssertionError.class, provider::close);

        assertThat(thrown).hasMessageThat().isEqualTo("Simulated forceFlush error");
        assertThat(thrown.getSuppressed()).asList().containsExactly(closeFailure);
      } finally {
        if (!closeAttempted) {
          provider.close();
        }
      }
    } finally {
      SdkMeterProvider realMp = realMpRef.get();
      if (realMp != null) {
        realMp.close();
      }
    }
  }

  @Test
  void close_whenFlushThrowsRuntimeException_logsAndStillShutsDownSdk() {
    OpenTelemetryOptions options = options("test-project-flush-runtime-error", 30);
    CapturingMetricExporter exporter = new CapturingMetricExporter();
    SdkMeterProviderBuilder realMpBuilder = SdkMeterProvider.builder();

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<SdkMeterProvider> mpMock = mockStatic(SdkMeterProvider.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenReturn(exporter);
      SdkMeterProviderBuilder mockMpBuilder = spyMeterProviderBuilder(realMpBuilder);
      mpMock.when(SdkMeterProvider::builder).thenReturn(mockMpBuilder);
      when(mockMpBuilder.build())
          .thenAnswer(
              invocation -> {
                SdkMeterProvider spyMp = spy(realMpBuilder.build());
                doThrow(new RuntimeException("Simulated forceFlush runtime error"))
                    .when(spyMp)
                    .forceFlush();
                return spyMp;
              });

      CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options);
      boolean closeAttempted = false;
      try {
        provider.getOpenTelemetry();

        closeAttempted = true;
        assertDoesNotThrow(provider::close);
        assertThat(exporter.shutdownCount.get()).isEqualTo(1);
      } finally {
        if (!closeAttempted) {
          provider.close();
        }
      }
    }
  }

  private static SdkMeterProviderBuilder spyMeterProviderBuilder(
      SdkMeterProviderBuilder realMpBuilder) {
    SdkMeterProviderBuilder mockMpBuilder = mock(SdkMeterProviderBuilder.class);
    when(mockMpBuilder.setResource(any()))
        .thenAnswer(
            invocation -> {
              realMpBuilder.setResource(invocation.getArgument(0));
              return mockMpBuilder;
            });
    when(mockMpBuilder.registerView(any(), any()))
        .thenAnswer(
            invocation -> {
              realMpBuilder.registerView(invocation.getArgument(0), invocation.getArgument(1));
              return mockMpBuilder;
            });
    when(mockMpBuilder.registerMetricReader(any()))
        .thenAnswer(
            invocation -> {
              realMpBuilder.registerMetricReader(invocation.getArgument(0));
              return mockMpBuilder;
            });
    return mockMpBuilder;
  }

  @Test
  void close_whenFlushResultFails_stillShutsDownSdk() {
    OpenTelemetryOptions options = options("test-project-flush-result-failure", 30);
    CapturingMetricExporter failingExporter =
        new CapturingMetricExporter(/* throwErrorOnExport= */ true, /* throwOnShutdown= */ false);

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
      waitUntilBlocked(waiterThread);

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
      waitUntilBlocked(waiterThread);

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
  void getOpenTelemetry_whenSdkBuilderThrows_closesMeterProviderAndRethrows() {
    OpenTelemetryOptions options = options("test-project-sdk-builder-fail", 30);
    CapturingMetricExporter exporter = new CapturingMetricExporter();

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<OpenTelemetrySdk> sdkMock = mockStatic(OpenTelemetrySdk.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenReturn(exporter);
      sdkMock
          .when(OpenTelemetrySdk::builder)
          .thenThrow(new IllegalStateException("Simulated SDK builder failure"));

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        IllegalStateException thrown =
            assertThrows(IllegalStateException.class, provider::getOpenTelemetry);

        assertThat(thrown).hasMessageThat().isEqualTo("Simulated SDK builder failure");
        assertThat(exporter.shutdownCount.get()).isEqualTo(1);
      }
    }
  }

  @Test
  void getOpenTelemetry_whenMeterProviderBuildThrowsAfterMetricReaderCreation_closesMetricReader() {
    OpenTelemetryOptions options = options("test-project-mp-builder-fail", 30);
    CapturingMetricExporter exporter = new CapturingMetricExporter();

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<SdkMeterProvider> mpMock = mockStatic(SdkMeterProvider.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenReturn(exporter);
      SdkMeterProviderBuilder mockBuilder = mock(SdkMeterProviderBuilder.class);
      mpMock.when(SdkMeterProvider::builder).thenReturn(mockBuilder);
      when(mockBuilder.setResource(any())).thenReturn(mockBuilder);
      when(mockBuilder.registerView(any(), any())).thenReturn(mockBuilder);
      when(mockBuilder.registerMetricReader(any())).thenReturn(mockBuilder);
      when(mockBuilder.build())
          .thenThrow(new IllegalStateException("Simulated meter provider build failure"));

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        IllegalStateException thrown =
            assertThrows(IllegalStateException.class, provider::getOpenTelemetry);

        assertThat(thrown).hasMessageThat().isEqualTo("Simulated meter provider build failure");
        assertThat(exporter.shutdownCount.get()).isEqualTo(1);
      }
    }
  }

  @Test
  void getOpenTelemetry_whenCleanupCloseThrows_attachesSuppressedException() {
    OpenTelemetryOptions options = options("test-project-close-quietly-suppressed", 30);
    CapturingMetricExporter exporter =
        new CapturingMetricExporter(/* throwErrorOnExport= */ false, /* throwOnShutdown= */ true);

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<PeriodicMetricReader> readerMock = mockStatic(PeriodicMetricReader.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenReturn(exporter);
      readerMock
          .when(() -> PeriodicMetricReader.builder(any()))
          .thenThrow(new IllegalStateException("Simulated metric reader build failure"));

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        IllegalStateException thrown =
            assertThrows(IllegalStateException.class, provider::getOpenTelemetry);

        assertThat(thrown).hasMessageThat().isEqualTo("Simulated metric reader build failure");
        assertThat(exporter.shutdownCount.get()).isEqualTo(1);
        assertThat(thrown.getSuppressed()).hasLength(1);
        assertThat(thrown.getSuppressed()[0])
            .hasMessageThat()
            .isEqualTo("Simulated shutdown error");
      }
    }
  }

  @Test
  void getOpenTelemetry_whenCleanupCloseThrowsSameExceptionInstance_avoidsSelfSuppression() {
    OpenTelemetryOptions options = options("test-project-close-quietly-self-suppressed", 30);
    IllegalStateException sharedFailure = new IllegalStateException("Shared failure");
    MetricExporter failingExporter = mock(MetricExporter.class);
    when(failingExporter.getAggregationTemporality(any()))
        .thenReturn(AggregationTemporality.CUMULATIVE);
    when(failingExporter.shutdown()).thenThrow(sharedFailure);

    try (MockedStatic<GoogleCloudMetricExporter> exporterMock =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<SdkMeterProvider> mpMock = mockStatic(SdkMeterProvider.class)) {
      exporterMock
          .when(
              () ->
                  GoogleCloudMetricExporter.createWithConfiguration(any(MetricConfiguration.class)))
          .thenReturn(failingExporter);
      SdkMeterProviderBuilder mockBuilder = mock(SdkMeterProviderBuilder.class);
      mpMock.when(SdkMeterProvider::builder).thenReturn(mockBuilder);
      when(mockBuilder.setResource(any())).thenReturn(mockBuilder);
      when(mockBuilder.registerView(any(), any())).thenReturn(mockBuilder);
      when(mockBuilder.registerMetricReader(any())).thenReturn(mockBuilder);
      when(mockBuilder.build()).thenThrow(sharedFailure);

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        IllegalStateException thrown =
            assertThrows(IllegalStateException.class, provider::getOpenTelemetry);

        assertThat(thrown).isSameInstanceAs(sharedFailure);
        assertThat(thrown.getSuppressed()).isEmpty();
        verify(failingExporter).shutdown();
      }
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

  private static void waitUntilBlocked(Thread thread) {
    long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (thread.getState() != Thread.State.BLOCKED) {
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
    private final boolean throwOnShutdown;

    CapturingMetricExporter() {
      this(false, false);
    }

    CapturingMetricExporter(boolean throwErrorOnExport, boolean throwOnShutdown) {
      this.throwErrorOnExport = throwErrorOnExport;
      this.throwOnShutdown = throwOnShutdown;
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
      if (throwOnShutdown) {
        throw new IllegalStateException("Simulated shutdown error");
      }
      return CompletableResultCode.ofSuccess();
    }
  }
}
