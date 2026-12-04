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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.auth.oauth2.UserCredentials;
import com.google.cloud.opentelemetry.metric.GoogleCloudMetricExporter;
import com.google.cloud.opentelemetry.metric.MetricConfiguration;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.DoubleHistogramBuilder;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.LongCounterBuilder;
import io.opentelemetry.api.metrics.LongHistogram;
import io.opentelemetry.api.metrics.LongHistogramBuilder;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

class OpenTelemetryReporterTest {

  private OpenTelemetry mockOpenTelemetry;
  private Meter mockMeter;

  private DoubleHistogramBuilder mockDoubleHistogramBuilder;
  private LongHistogramBuilder mockHistogramBuilder;
  private LongHistogram mockHistogram;

  private LongCounterBuilder mockCounterBuilder;
  private LongCounter mockCounter;

  @BeforeEach
  void setUp() {
    mockOpenTelemetry = mock(OpenTelemetry.class);
    mockMeter = mock(Meter.class);
    when(mockOpenTelemetry.getMeter(any(String.class))).thenReturn(mockMeter);
    mockDoubleHistogramBuilder = mock(DoubleHistogramBuilder.class);
    mockHistogramBuilder = mock(LongHistogramBuilder.class);
    mockHistogram = mock(LongHistogram.class);
    when(mockMeter.histogramBuilder(any(String.class))).thenReturn(mockDoubleHistogramBuilder);
    when(mockDoubleHistogramBuilder.ofLongs()).thenReturn(mockHistogramBuilder);
    when(mockHistogramBuilder.build()).thenReturn(mockHistogram);
    mockCounterBuilder = mock(LongCounterBuilder.class);
    mockCounter = mock(LongCounter.class);
    when(mockMeter.counterBuilder(any(String.class))).thenReturn(mockCounterBuilder);
    when(mockCounterBuilder.build()).thenReturn(mockCounter);
  }

  @Test
  void operationEnd_recordsMetrics() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.PRE_CONFIGURED)
            .setPreconfiguredOpenTelemetryInstance(mockOpenTelemetry)
            .build();
    try (OpenTelemetryReporter reporter = new OpenTelemetryReporter(options)) {
      Map<String, String> opAttrs = new HashMap<>();
      opAttrs.put("opId", "123");
      Operation operation =
          Operation.builder()
              .setName("testOp")
              .setDurationMetric(TestMetric.of("testOp.duration", Metric.MetricType.DURATION))
              .setAttributes(opAttrs)
              .build();
      Map<MetricKey, Long> metrics = new HashMap<>();
      metrics.put(
          MetricKey.builder()
              .setMetric(TestMetric.of("testOp.duration", Metric.MetricType.DURATION))
              .build(),
          1500L);
      Map<String, String> metricAttrs = new HashMap<>();
      metricAttrs.put("status", "OK");
      metrics.put(
          MetricKey.builder()
              .setMetric(TestMetric.of("testOp.bytes", Metric.MetricType.COUNTER))
              .setAttributes(metricAttrs)
              .build(),
          1024L);

      reporter.onOperationEnd(operation, metrics);

      ArgumentCaptor<Attributes> histogramAttrsCaptor = ArgumentCaptor.forClass(Attributes.class);
      verify(mockHistogram).record(eq(1500L), histogramAttrsCaptor.capture());
      assertThat(histogramAttrsCaptor.getValue().get(AttributeKey.stringKey("opId")))
          .isEqualTo("123");
      ArgumentCaptor<Attributes> counterAttrsCaptor = ArgumentCaptor.forClass(Attributes.class);
      verify(mockCounter).add(eq(1024L), counterAttrsCaptor.capture());
      Attributes counterAttributes = counterAttrsCaptor.getValue();
      assertThat(counterAttributes.get(AttributeKey.stringKey("opId"))).isEqualTo("123");
      assertThat(counterAttributes.get(AttributeKey.stringKey("status"))).isEqualTo("OK");
    }
  }

  @Test
  void operationEnd_repeatedOperations_appliesEachOperationsOwnAttributeValues() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.PRE_CONFIGURED)
            .setPreconfiguredOpenTelemetryInstance(mockOpenTelemetry)
            .build();
    try (OpenTelemetryReporter reporter = new OpenTelemetryReporter(options)) {
      Map<MetricKey, Long> metrics =
          Map.of(
              MetricKey.builder()
                  .setMetric(TestMetric.of("testOp.bytes", Metric.MetricType.COUNTER))
                  .build(),
              1L);

      reporter.onOperationEnd(operationWithOpId("first"), metrics);
      reporter.onOperationEnd(operationWithOpId("second"), metrics);

      // AttributeKey instances are cached by name; the values behind them must not be.
      ArgumentCaptor<Attributes> attrsCaptor = ArgumentCaptor.forClass(Attributes.class);
      verify(mockCounter, times(2)).add(anyLong(), attrsCaptor.capture());
      assertThat(attrsCaptor.getAllValues().get(0).get(AttributeKey.stringKey("opId")))
          .isEqualTo("first");
      assertThat(attrsCaptor.getAllValues().get(1).get(AttributeKey.stringKey("opId")))
          .isEqualTo("second");
    }
  }

  @Test
  void operationEnd_emptyMetrics_recordsNothing() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.PRE_CONFIGURED)
            .setPreconfiguredOpenTelemetryInstance(mockOpenTelemetry)
            .build();
    try (OpenTelemetryReporter reporter = new OpenTelemetryReporter(options)) {

      reporter.onOperationEnd(operationWithOpId("first"), Map.of());

      verify(mockCounter, never()).add(anyLong(), any(Attributes.class));
    }
  }

  @Test
  void constructor_loggingProvider_recordsAndClosesCleanly() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.LOGGING)
            .setExportIntervalSeconds(60)
            .build();
    try (OpenTelemetryReporter reporter = new OpenTelemetryReporter(options)) {
      assertThat(reporter).isNotNull();
      Operation operation =
          Operation.builder()
              .setName("testOp")
              .setDurationMetric(TestMetric.of("testOp.duration", Metric.MetricType.DURATION))
              .build();
      Map<MetricKey, Long> metrics =
          Map.of(
              MetricKey.builder()
                  .setMetric(TestMetric.of("testOp.bytes", Metric.MetricType.COUNTER))
                  .build(),
              100L);
      reporter.onOperationEnd(operation, metrics);
    }
  }

  @Test
  void constructor_cloudMonitoringProvider_createsAndClosesCleanly() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .setExportIntervalSeconds(60)
            .build();
    try (OpenTelemetryReporter reporter = new OpenTelemetryReporter(options)) {
      assertThat(reporter).isNotNull();
    }
  }

  @Test
  void constructor_globalProvider_recordsAndClosesCleanly() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.GLOBAL)
            .build();
    try (OpenTelemetryReporter reporter = new OpenTelemetryReporter(options)) {
      assertThat(reporter).isNotNull();
      Operation operation =
          Operation.builder()
              .setName("testOp")
              .setDurationMetric(TestMetric.of("testOp.duration", Metric.MetricType.DURATION))
              .build();
      Map<MetricKey, Long> metrics =
          Map.of(
              MetricKey.builder()
                  .setMetric(TestMetric.of("testOp.bytes", Metric.MetricType.COUNTER))
                  .build(),
              50L);
      reporter.onOperationEnd(operation, metrics);
    }
  }

  @Test
  void constructor_preConfiguredWithoutInstance_throwsIllegalStateException() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.PRE_CONFIGURED)
            .build();

    IllegalStateException exception =
        assertThrows(IllegalStateException.class, () -> new OpenTelemetryReporter(options));

    assertThat(exception).hasMessageThat().contains("Missing OpenTelemetry instance");
  }

  @Test
  void constructor_withNullCredentials_throwsNullPointerException() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .build();

    NullPointerException exception =
        assertThrows(NullPointerException.class, () -> new OpenTelemetryReporter(options, null));

    assertThat(exception).hasMessageThat().contains("credentials");
  }

  @Test
  void constructor_cloudMonitoringWithCredentials_propagatesCredentialsToProvider() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .setExportIntervalSeconds(60)
            .build();
    UserCredentials credentials =
        UserCredentials.newBuilder()
            .setClientId("test-client-id")
            .setClientSecret("test-client-secret")
            .setRefreshToken("test-refresh-token")
            .build();
    MetricExporter mockExporter = mock(MetricExporter.class);
    when(mockExporter.getDefaultAggregation(any())).thenCallRealMethod();
    when(mockExporter.getMemoryMode()).thenCallRealMethod();
    when(mockExporter.getAggregationTemporality(any()))
        .thenReturn(AggregationTemporality.CUMULATIVE);
    when(mockExporter.flush()).thenReturn(CompletableResultCode.ofSuccess());
    when(mockExporter.shutdown()).thenReturn(CompletableResultCode.ofSuccess());

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenReturn(mockExporter);

      try (OpenTelemetryReporter reporter = new OpenTelemetryReporter(options, credentials)) {
        assertThat(reporter.getOpenTelemetryProvider())
            .isInstanceOf(CloudMonitoringOpenTelemetryProvider.class);
        CloudMonitoringOpenTelemetryProvider provider =
            (CloudMonitoringOpenTelemetryProvider) reporter.getOpenTelemetryProvider();
        assertThat(provider.getMetricConfiguration().getCredentials())
            .isSameInstanceAs(credentials);

        ArgumentCaptor<MetricConfiguration> configCaptor =
            ArgumentCaptor.forClass(MetricConfiguration.class);
        mockedExporter.verify(
            () -> GoogleCloudMetricExporter.createWithConfiguration(configCaptor.capture()));
        assertThat(configCaptor.getValue().getCredentials()).isSameInstanceAs(credentials);
      }
      verify(mockExporter).shutdown();
    }
  }

  @Test
  void constructor_whenCloudMonitoringProviderInitThrows_cleansUpAndAllowsRetry() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .setExportIntervalSeconds(60)
            .build();
    UserCredentials credentials =
        UserCredentials.newBuilder()
            .setClientId("test-client-id")
            .setClientSecret("test-client-secret")
            .setRefreshToken("test-refresh-token-retry")
            .build();
    MetricExporter mockExporter = mock(MetricExporter.class);
    when(mockExporter.getDefaultAggregation(any())).thenCallRealMethod();
    when(mockExporter.getMemoryMode()).thenCallRealMethod();
    when(mockExporter.getAggregationTemporality(any()))
        .thenReturn(AggregationTemporality.CUMULATIVE);
    when(mockExporter.flush()).thenReturn(CompletableResultCode.ofSuccess());
    when(mockExporter.shutdown()).thenReturn(CompletableResultCode.ofSuccess());
    AtomicInteger attempts = new AtomicInteger();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(
              invocation -> {
                if (attempts.getAndIncrement() == 0) {
                  throw new IllegalStateException("exporter setup failed");
                }
                return mockExporter;
              });

      IllegalStateException thrown =
          assertThrows(
              IllegalStateException.class, () -> new OpenTelemetryReporter(options, credentials));
      assertThat(thrown).hasMessageThat().contains("exporter setup failed");

      try (OpenTelemetryReporter retryReporter = new OpenTelemetryReporter(options, credentials)) {
        assertThat(retryReporter).isNotNull();
      }
      verify(mockExporter).shutdown();
    }
  }

  @Test
  void onOperationStart_validOperation_completesWithoutRecordingMetrics() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.PRE_CONFIGURED)
            .setPreconfiguredOpenTelemetryInstance(mockOpenTelemetry)
            .build();
    try (OpenTelemetryReporter reporter = new OpenTelemetryReporter(options)) {
      reporter.onOperationStart(operationWithOpId("test"));

      verify(mockCounter, never()).add(anyLong(), any(Attributes.class));
      verify(mockHistogram, never()).record(anyLong(), any(Attributes.class));
    }
  }

  @Test
  void operationEnd_nullMetrics_recordsNothing() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.PRE_CONFIGURED)
            .setPreconfiguredOpenTelemetryInstance(mockOpenTelemetry)
            .build();
    try (OpenTelemetryReporter reporter = new OpenTelemetryReporter(options)) {
      reporter.onOperationEnd(operationWithOpId("first"), null);

      verify(mockCounter, never()).add(anyLong(), any(Attributes.class));
      verify(mockHistogram, never()).record(anyLong(), any(Attributes.class));
    }
  }

  @Test
  void operationEnd_emptyOperationAttributes_recordsMetricWithOnlyMetricAttributes() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.PRE_CONFIGURED)
            .setPreconfiguredOpenTelemetryInstance(mockOpenTelemetry)
            .build();
    try (OpenTelemetryReporter reporter = new OpenTelemetryReporter(options)) {
      Operation operation = Operation.builder().setName("testOp").build();
      Map<MetricKey, Long> metrics =
          Map.of(
              MetricKey.builder()
                  .setMetric(TestMetric.of("testOp.duration", Metric.MetricType.DURATION))
                  .setAttributes(Map.of("status", "SUCCESS"))
                  .build(),
              200L,
              MetricKey.builder()
                  .setMetric(TestMetric.of("testOp.bytes", Metric.MetricType.COUNTER))
                  .setAttributes(Map.of("status", "SUCCESS"))
                  .build(),
              512L);

      reporter.onOperationEnd(operation, metrics);
      reporter.onOperationEnd(operation, metrics);

      verify(mockMeter, times(1)).histogramBuilder("testOp.duration");
      verify(mockMeter, times(1)).counterBuilder("testOp.bytes");

      ArgumentCaptor<Attributes> histogramCaptor = ArgumentCaptor.forClass(Attributes.class);
      verify(mockHistogram, times(2)).record(eq(200L), histogramCaptor.capture());
      assertThat(histogramCaptor.getValue().get(AttributeKey.stringKey("status")))
          .isEqualTo("SUCCESS");
      assertThat(histogramCaptor.getValue().size()).isEqualTo(1);

      ArgumentCaptor<Attributes> counterCaptor = ArgumentCaptor.forClass(Attributes.class);
      verify(mockCounter, times(2)).add(eq(512L), counterCaptor.capture());
      assertThat(counterCaptor.getValue().get(AttributeKey.stringKey("status")))
          .isEqualTo("SUCCESS");
      assertThat(counterCaptor.getValue().size()).isEqualTo(1);
    }
  }

  @Test
  void constructor_whenProviderInitAndCloseBothThrow_addsSuppressedException() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .build();
    UserCredentials credentials =
        UserCredentials.newBuilder()
            .setClientId("test-client-id")
            .setClientSecret("test-client-secret")
            .setRefreshToken("test-refresh-token")
            .build();
    IllegalStateException initFailure = new IllegalStateException("init failed");
    IllegalStateException closeFailure = new IllegalStateException("close failed");

    try (MockedConstruction<CloudMonitoringOpenTelemetryProvider> mockedProvider =
        mockConstruction(
            CloudMonitoringOpenTelemetryProvider.class,
            (mock, context) -> {
              when(mock.getOpenTelemetry()).thenThrow(initFailure);
              doThrow(closeFailure).when(mock).close();
            })) {
      IllegalStateException thrown =
          assertThrows(
              IllegalStateException.class, () -> new OpenTelemetryReporter(options, credentials));

      assertThat(thrown).isSameInstanceAs(initFailure);
      assertThat(thrown.getSuppressed()).asList().containsExactly(closeFailure);
      assertThat(mockedProvider.constructed()).hasSize(1);
      verify(mockedProvider.constructed().get(0)).close();
    }
  }

  @Test
  void close_whenProviderCloseThrows_wrapsInRuntimeException() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .build();
    UserCredentials credentials =
        UserCredentials.newBuilder()
            .setClientId("test-client-id")
            .setClientSecret("test-client-secret")
            .setRefreshToken("test-refresh-token")
            .build();
    IllegalStateException closeFailure = new IllegalStateException("provider close failed");

    try (MockedConstruction<CloudMonitoringOpenTelemetryProvider> mockedProvider =
        mockConstruction(
            CloudMonitoringOpenTelemetryProvider.class,
            (mock, context) -> {
              when(mock.getOpenTelemetry()).thenReturn(mockOpenTelemetry);
              doThrow(closeFailure).when(mock).close();
            })) {
      OpenTelemetryReporter reporter = new OpenTelemetryReporter(options, credentials);

      RuntimeException thrown = assertThrows(RuntimeException.class, reporter::close);

      assertThat(thrown).hasMessageThat().isEqualTo("Failed to close OpenTelemetryProvider");
      assertThat(thrown).hasCauseThat().isSameInstanceAs(closeFailure);
      assertThat(mockedProvider.constructed()).hasSize(1);
      verify(mockedProvider.constructed().get(0)).close();
    }
  }

  @Test
  void constructor_whenProviderInitAndCloseThrowSameException_doesNotSelfSuppress() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .build();
    UserCredentials credentials =
        UserCredentials.newBuilder()
            .setClientId("test-client-id")
            .setClientSecret("test-client-secret")
            .setRefreshToken("test-refresh-token")
            .build();
    IllegalStateException sharedFailure = new IllegalStateException("shared failure");

    try (MockedConstruction<CloudMonitoringOpenTelemetryProvider> mockedProvider =
        mockConstruction(
            CloudMonitoringOpenTelemetryProvider.class,
            (mock, context) -> {
              when(mock.getOpenTelemetry()).thenThrow(sharedFailure);
              doThrow(sharedFailure).when(mock).close();
            })) {
      IllegalStateException thrown =
          assertThrows(
              IllegalStateException.class, () -> new OpenTelemetryReporter(options, credentials));

      assertThat(thrown).isSameInstanceAs(sharedFailure);
      assertThat(thrown.getSuppressed()).isEmpty();
      assertThat(mockedProvider.constructed()).hasSize(1);
      verify(mockedProvider.constructed().get(0)).close();
    }
  }

  @Test
  void telemetryClose_whenEarlierListenerThrows_stillClosesReporterAndIsIdempotent() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-telemetry-close")
            .setExportIntervalSeconds(60)
            .build();
    UserCredentials credentials =
        UserCredentials.newBuilder()
            .setClientId("test-client-id")
            .setClientSecret("test-client-secret")
            .setRefreshToken("test-refresh-token-telemetry-close")
            .build();
    MetricExporter mockExporter = mock(MetricExporter.class);
    when(mockExporter.getDefaultAggregation(any())).thenCallRealMethod();
    when(mockExporter.getMemoryMode()).thenCallRealMethod();
    when(mockExporter.getAggregationTemporality(any()))
        .thenReturn(AggregationTemporality.CUMULATIVE);
    when(mockExporter.flush()).thenReturn(CompletableResultCode.ofSuccess());
    when(mockExporter.shutdown()).thenReturn(CompletableResultCode.ofSuccess());

    OperationListener failingListener1 = mock(OperationListener.class);
    IllegalStateException firstFailure = new IllegalStateException("first listener failed");
    doThrow(firstFailure).when(failingListener1).close();
    OperationListener failingListener2 = mock(OperationListener.class);
    IllegalStateException secondFailure = new IllegalStateException("second listener failed");
    doThrow(secondFailure).when(failingListener2).close();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenReturn(mockExporter);

      OpenTelemetryReporter reporter = new OpenTelemetryReporter(options, credentials);
      Telemetry telemetry = new Telemetry(List.of(failingListener1, reporter, failingListener2));

      IllegalStateException thrown = assertThrows(IllegalStateException.class, telemetry::close);
      assertThat(thrown).isSameInstanceAs(firstFailure);
      assertThat(thrown.getSuppressed()).asList().containsExactly(secondFailure);
      verify(mockExporter, times(1)).shutdown();
      assertThat(CloudMonitoringOpenTelemetryProvider.activeEntryCount()).isEqualTo(0);

      // Listeners were cleared before closing and second close() is an idempotent no-op.
      telemetry.recordMetric(
          TestMetric.of("testOp.bytes", Metric.MetricType.COUNTER), 1L, Map.of());
      telemetry.close();
      verify(failingListener1, times(1)).close();
      verify(failingListener2, times(1)).close();
      verify(mockExporter, times(1)).shutdown();
    }
  }

  @Test
  void telemetryClose_whenTwoListenersThrowSameException_doesNotSelfSuppress() {
    OperationListener failingListener1 = mock(OperationListener.class);
    OperationListener failingListener2 = mock(OperationListener.class);
    IllegalStateException sharedFailure = new IllegalStateException("shared listener failure");
    doThrow(sharedFailure).when(failingListener1).close();
    doThrow(sharedFailure).when(failingListener2).close();
    Telemetry telemetry = new Telemetry(List.of(failingListener1, failingListener2));

    IllegalStateException thrown = assertThrows(IllegalStateException.class, telemetry::close);

    assertThat(thrown).isSameInstanceAs(sharedFailure);
    assertThat(thrown.getSuppressed()).isEmpty();
    verify(failingListener1, times(1)).close();
    verify(failingListener2, times(1)).close();
  }

  private static Operation operationWithOpId(String opId) {
    return Operation.builder()
        .setName("testOp")
        .setDurationMetric(TestMetric.of("testOp.duration", Metric.MetricType.DURATION))
        .setAttributes(Map.of("opId", opId))
        .build();
  }
}
