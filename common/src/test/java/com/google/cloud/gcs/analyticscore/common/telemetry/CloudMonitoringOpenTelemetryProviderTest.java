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
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.ComputeEngineCredentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.IdentityPoolCredentialSource;
import com.google.auth.oauth2.IdentityPoolCredentials;
import com.google.auth.oauth2.ImpersonatedCredentials;
import com.google.auth.oauth2.OAuth2Credentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.auth.oauth2.UserCredentials;
import com.google.cloud.opentelemetry.metric.GoogleCloudMetricExporter;
import com.google.cloud.opentelemetry.metric.MetricConfiguration;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.contrib.gcp.resource.GCPResourceProvider;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.SdkMeterProviderBuilder;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReaderBuilder;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.URI;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

class CloudMonitoringOpenTelemetryProviderTest {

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
  void constructor_withNullCredentials_throwsNullPointerException() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .build();

    NullPointerException exception =
        assertThrows(
            NullPointerException.class,
            () -> new CloudMonitoringOpenTelemetryProvider(options, null));

    assertThat(exception).hasMessageThat().contains("credentials");
  }

  @Test
  void getMetricConfiguration_withCredentials_setsProjectIdAndCredentials() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .build();
    UserCredentials credentials = createTestUserCredentials("refresh-token-1");

    try (CloudMonitoringOpenTelemetryProvider provider =
        new CloudMonitoringOpenTelemetryProvider(options, credentials)) {
      MetricConfiguration config = provider.getMetricConfiguration();

      assertThat(config.getProjectId()).isEqualTo("test-project-123");
      assertThat(config.getCredentials()).isSameInstanceAs(credentials);
    }
  }

  @Test
  void getMetricConfiguration_withoutCredentials_leavesCredentialsNull() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .build();

    try (CloudMonitoringOpenTelemetryProvider provider =
        new CloudMonitoringOpenTelemetryProvider(options)) {
      MetricConfiguration config = provider.getMetricConfiguration();

      assertThat(config.getProjectId()).isEqualTo("test-project-123");
      assertThat(config.getCredentials()).isNull();
    }
  }

  @Test
  void getOpenTelemetry_withDistinctCredentials_isolatesSdkInstancesAndLifecycle() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .setExportIntervalSeconds(30)
            .build();
    UserCredentials credentials1 = createTestUserCredentials("refresh-token-1");
    UserCredentials credentials2 = createTestUserCredentials("refresh-token-2");
    MetricExporter exporter1 = mockExporter();
    MetricExporter exporter2 = mockExporter();
    List<MetricConfiguration> capturedConfigs = new ArrayList<>();
    AtomicInteger exporterIndex = new AtomicInteger();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(
              invocation -> {
                capturedConfigs.add(invocation.getArgument(0));
                return exporterIndex.getAndIncrement() == 0 ? exporter1 : exporter2;
              });

      try (CloudMonitoringOpenTelemetryProvider provider1 =
              new CloudMonitoringOpenTelemetryProvider(options, credentials1);
          CloudMonitoringOpenTelemetryProvider provider2 =
              new CloudMonitoringOpenTelemetryProvider(options, credentials2)) {
        OpenTelemetry otel1 = provider1.getOpenTelemetry();
        OpenTelemetry otel2 = provider2.getOpenTelemetry();

        assertThat(otel1).isNotSameInstanceAs(otel2);
        assertThat(capturedConfigs).hasSize(2);
        assertThat(capturedConfigs.get(0).getCredentials()).isSameInstanceAs(credentials1);
        assertThat(capturedConfigs.get(1).getCredentials()).isSameInstanceAs(credentials2);

        provider1.close();
        verify(exporter1).shutdown();
        verify(exporter2, never()).shutdown();
        assertThat(provider2.getOpenTelemetry()).isSameInstanceAs(otel2);
      }
      verify(exporter2).shutdown();
    }
  }

  @Test
  void getOpenTelemetry_withEquivalentUserCredentialsAcrossAccessTokens_sharesSdk() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-123");
    UserCredentials creds1 =
        UserCredentials.newBuilder()
            .setClientId("client-a")
            .setClientSecret("secret-a")
            .setRefreshToken("refresh-token-1")
            .setAccessToken(AccessToken.newBuilder().setTokenValue("access-token-1").build())
            .build();
    UserCredentials creds2 =
        UserCredentials.newBuilder()
            .setClientId("client-a")
            .setClientSecret("secret-a")
            .setRefreshToken("refresh-token-1")
            .setAccessToken(AccessToken.newBuilder().setTokenValue("access-token-2").build())
            .build();
    MetricExporter sharedExporter = mockExporter();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenReturn(sharedExporter);

      try (CloudMonitoringOpenTelemetryProvider provider1 =
              new CloudMonitoringOpenTelemetryProvider(options, creds1);
          CloudMonitoringOpenTelemetryProvider provider2 =
              new CloudMonitoringOpenTelemetryProvider(options, creds2)) {
        OpenTelemetry otel1 = provider1.getOpenTelemetry();
        assertThat(provider2.getOpenTelemetry()).isSameInstanceAs(otel1);
        mockedExporter.verify(
            () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(1));

        provider1.close();
        verify(sharedExporter, never()).shutdown();
        assertThat(provider2.getOpenTelemetry()).isSameInstanceAs(otel1);
      }
      verify(sharedExporter).shutdown();
    }
  }

  @Test
  void getOpenTelemetry_withDifferentUserRefreshTokens_isolatesSdk() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-123");
    UserCredentials creds1 = createTestUserCredentials("refresh-token-1");
    UserCredentials creds2 = createTestUserCredentials("refresh-token-2");

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider provider1 =
              new CloudMonitoringOpenTelemetryProvider(options, creds1);
          CloudMonitoringOpenTelemetryProvider provider2 =
              new CloudMonitoringOpenTelemetryProvider(options, creds2)) {
        assertThat(provider1.getOpenTelemetry()).isNotSameInstanceAs(provider2.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(2));
    }
  }

  @Test
  void getOpenTelemetry_withDifferentUserClientIds_isolatesSdk() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-123");
    UserCredentials creds1 =
        UserCredentials.newBuilder()
            .setClientId("client-a")
            .setClientSecret("secret-a")
            .setRefreshToken("refresh-token-1")
            .build();
    UserCredentials creds2 =
        UserCredentials.newBuilder()
            .setClientId("client-b")
            .setClientSecret("secret-a")
            .setRefreshToken("refresh-token-1")
            .build();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider provider1 =
              new CloudMonitoringOpenTelemetryProvider(options, creds1);
          CloudMonitoringOpenTelemetryProvider provider2 =
              new CloudMonitoringOpenTelemetryProvider(options, creds2)) {
        assertThat(provider1.getOpenTelemetry()).isNotSameInstanceAs(provider2.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(2));
    }
  }

  @Test
  void getOpenTelemetry_withEquivalentComputeEngineCredentials_sharesSdk() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-123");
    ComputeEngineCredentials ce1 = ComputeEngineCredentials.create();
    ComputeEngineCredentials ce2 = ComputeEngineCredentials.create();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider ceProvider1 =
              new CloudMonitoringOpenTelemetryProvider(options, ce1);
          CloudMonitoringOpenTelemetryProvider ceProvider2 =
              new CloudMonitoringOpenTelemetryProvider(options, ce2)) {
        assertThat(ceProvider1.getOpenTelemetry()).isSameInstanceAs(ceProvider2.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(1));
    }
  }

  @Test
  void
      getOpenTelemetry_withComputeEngineCredentialsDifferentTransportsAndBindingEnforcement_isolatesSdk() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-ce-fields");
    ComputeEngineCredentials altsOn =
        mockComputeEngineCredentials(
            ComputeEngineCredentials.GoogleAuthTransport.ALTS,
            ComputeEngineCredentials.BindingEnforcement.ON);
    ComputeEngineCredentials mtlsOn =
        mockComputeEngineCredentials(
            ComputeEngineCredentials.GoogleAuthTransport.MTLS,
            ComputeEngineCredentials.BindingEnforcement.ON);
    ComputeEngineCredentials altsIamPolicy =
        mockComputeEngineCredentials(
            ComputeEngineCredentials.GoogleAuthTransport.ALTS,
            ComputeEngineCredentials.BindingEnforcement.IAM_POLICY);

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider p1 =
              new CloudMonitoringOpenTelemetryProvider(options, altsOn);
          CloudMonitoringOpenTelemetryProvider p2 =
              new CloudMonitoringOpenTelemetryProvider(options, mtlsOn);
          CloudMonitoringOpenTelemetryProvider p3 =
              new CloudMonitoringOpenTelemetryProvider(options, altsIamPolicy)) {
        OpenTelemetry otel1 = p1.getOpenTelemetry();
        OpenTelemetry otel2 = p2.getOpenTelemetry();
        OpenTelemetry otel3 = p3.getOpenTelemetry();
        assertThat(otel1).isNotSameInstanceAs(otel2);
        assertThat(otel1).isNotSameInstanceAs(otel3);
        assertThat(otel2).isNotSameInstanceAs(otel3);
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(3));
    }
  }

  @Test
  void getOpenTelemetry_withEquivalentImpersonatedCredentials_sharesSdk() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-123");
    UserCredentials source1 =
        UserCredentials.newBuilder()
            .setClientId("client-a")
            .setClientSecret("secret-a")
            .setRefreshToken("source-refresh-1")
            .setAccessToken(AccessToken.newBuilder().setTokenValue("token-a").build())
            .build();
    UserCredentials source2 =
        UserCredentials.newBuilder()
            .setClientId("client-a")
            .setClientSecret("secret-a")
            .setRefreshToken("source-refresh-1")
            .setAccessToken(AccessToken.newBuilder().setTokenValue("token-b").build())
            .build();
    ImpersonatedCredentials imp1 =
        ImpersonatedCredentials.create(
            source1,
            "target@example.iam.gserviceaccount.com",
            List.of(),
            List.of("https://www.googleapis.com/auth/cloud-platform"),
            3600);
    ImpersonatedCredentials imp2 =
        ImpersonatedCredentials.create(
            source2,
            "target@example.iam.gserviceaccount.com",
            List.of(),
            List.of("https://www.googleapis.com/auth/cloud-platform"),
            3600);

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider impProvider1 =
              new CloudMonitoringOpenTelemetryProvider(options, imp1);
          CloudMonitoringOpenTelemetryProvider impProvider2 =
              new CloudMonitoringOpenTelemetryProvider(options, imp2)) {
        assertThat(impProvider1.getOpenTelemetry())
            .isSameInstanceAs(impProvider2.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(1));
    }
  }

  @Test
  void getOpenTelemetry_withImpersonatedCredentialsDifferentLifetimes_isolatesSdk() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-imp-lifetime");
    UserCredentials source = createTestUserCredentials("source-refresh-1");
    ImpersonatedCredentials imp1 =
        ImpersonatedCredentials.create(
            source,
            "target@example.iam.gserviceaccount.com",
            List.of(),
            List.of("https://www.googleapis.com/auth/cloud-platform"),
            3600);
    ImpersonatedCredentials imp2 =
        ImpersonatedCredentials.create(
            source,
            "target@example.iam.gserviceaccount.com",
            List.of(),
            List.of("https://www.googleapis.com/auth/cloud-platform"),
            7200);

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider p1 =
              new CloudMonitoringOpenTelemetryProvider(options, imp1);
          CloudMonitoringOpenTelemetryProvider p2 =
              new CloudMonitoringOpenTelemetryProvider(options, imp2)) {
        assertThat(p1.getOpenTelemetry()).isNotSameInstanceAs(p2.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(2));
    }
  }

  @Test
  void getOpenTelemetry_withDistinctOAuth2Credentials_isolatesSdk() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-123");
    OAuth2Credentials custom1 =
        OAuth2Credentials.create(AccessToken.newBuilder().setTokenValue("token-1").build());
    OAuth2Credentials custom2 =
        OAuth2Credentials.create(AccessToken.newBuilder().setTokenValue("token-1").build());

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider customProvider1 =
              new CloudMonitoringOpenTelemetryProvider(options, custom1);
          CloudMonitoringOpenTelemetryProvider customProvider2 =
              new CloudMonitoringOpenTelemetryProvider(options, custom2)) {
        assertThat(customProvider1.getOpenTelemetry())
            .isNotSameInstanceAs(customProvider2.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(2));
    }
  }

  @Test
  void getOpenTelemetry_withExternalAccountCredentials_alwaysIsolatesByCredentialInstance() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .setExportIntervalSeconds(30)
            .build();
    String audience =
        "//iam.googleapis.com/projects/123456/locations/global/workloadIdentityPools/pool/providers/provider";
    IdentityPoolCredentials ext1 =
        IdentityPoolCredentials.newBuilder()
            .setAudience(audience)
            .setSubjectTokenType("urn:ietf:params:oauth:token-type:jwt")
            .setTokenUrl("https://sts.googleapis.com/v1/token")
            .setCredentialSource(new IdentityPoolCredentialSource(Map.of("file", "/tmp/token-a")))
            .build();
    IdentityPoolCredentials ext2 =
        IdentityPoolCredentials.newBuilder()
            .setAudience(audience)
            .setSubjectTokenType("urn:ietf:params:oauth:token-type:jwt")
            .setTokenUrl("https://sts.googleapis.com/v1/token")
            .setCredentialSource(new IdentityPoolCredentialSource(Map.of("file", "/tmp/token-b")))
            .build();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider provider1 =
              new CloudMonitoringOpenTelemetryProvider(options, ext1);
          CloudMonitoringOpenTelemetryProvider provider2 =
              new CloudMonitoringOpenTelemetryProvider(options, ext2)) {
        assertThat(provider1.getOpenTelemetry()).isNotSameInstanceAs(provider2.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(2));
    }
  }

  @Test
  void getOpenTelemetry_withEquivalentServiceAccountCredentials_sharesSdk() throws Exception {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-123");
    KeyPair keyPair = generateRsaKeyPair();
    ServiceAccountCredentials sa1 =
        ServiceAccountCredentials.newBuilder()
            .setClientEmail("sa@example.iam.gserviceaccount.com")
            .setPrivateKey(keyPair.getPrivate())
            .setPrivateKeyId("key-1")
            .setServiceAccountUser("alice@example.com")
            .setTokenServerUri(URI.create("https://oauth2.googleapis.com/token"))
            .build();
    ServiceAccountCredentials sa1Equivalent =
        ServiceAccountCredentials.newBuilder()
            .setClientEmail("sa@example.iam.gserviceaccount.com")
            .setPrivateKey(keyPair.getPrivate())
            .setPrivateKeyId("key-1")
            .setServiceAccountUser("alice@example.com")
            .setTokenServerUri(URI.create("https://oauth2.googleapis.com/token"))
            .build();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider provider1 =
              new CloudMonitoringOpenTelemetryProvider(options, sa1);
          CloudMonitoringOpenTelemetryProvider provider1Equivalent =
              new CloudMonitoringOpenTelemetryProvider(options, sa1Equivalent)) {
        assertThat(provider1Equivalent.getOpenTelemetry())
            .isSameInstanceAs(provider1.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(1));
    }
  }

  @Test
  void getOpenTelemetry_withDifferentServiceAccountDelegatedUser_isolatesSdk() throws Exception {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-123");
    KeyPair keyPair = generateRsaKeyPair();
    ServiceAccountCredentials sa1 =
        ServiceAccountCredentials.newBuilder()
            .setClientEmail("sa@example.iam.gserviceaccount.com")
            .setPrivateKey(keyPair.getPrivate())
            .setPrivateKeyId("key-1")
            .setServiceAccountUser("alice@example.com")
            .setTokenServerUri(URI.create("https://oauth2.googleapis.com/token"))
            .build();
    ServiceAccountCredentials saDifferentDelegatedUser =
        ServiceAccountCredentials.newBuilder()
            .setClientEmail("sa@example.iam.gserviceaccount.com")
            .setPrivateKey(keyPair.getPrivate())
            .setPrivateKeyId("key-1")
            .setServiceAccountUser("bob@example.com")
            .setTokenServerUri(URI.create("https://oauth2.googleapis.com/token"))
            .build();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider provider1 =
              new CloudMonitoringOpenTelemetryProvider(options, sa1);
          CloudMonitoringOpenTelemetryProvider providerDelegated =
              new CloudMonitoringOpenTelemetryProvider(options, saDifferentDelegatedUser)) {
        assertThat(providerDelegated.getOpenTelemetry())
            .isNotSameInstanceAs(provider1.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(2));
    }
  }

  @Test
  void getOpenTelemetry_withServiceAccountNullPrivateKeyId_isolatesByInstance() throws Exception {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-123");
    KeyPair keyPair = generateRsaKeyPair();
    ServiceAccountCredentials saNullKeyId1 =
        ServiceAccountCredentials.newBuilder()
            .setClientEmail("sa@example.iam.gserviceaccount.com")
            .setPrivateKey(keyPair.getPrivate())
            .build();
    ServiceAccountCredentials saNullKeyId2 =
        ServiceAccountCredentials.newBuilder()
            .setClientEmail("sa@example.iam.gserviceaccount.com")
            .setPrivateKey(keyPair.getPrivate())
            .build();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider providerNullKeyId1 =
              new CloudMonitoringOpenTelemetryProvider(options, saNullKeyId1);
          CloudMonitoringOpenTelemetryProvider providerNullKeyId2 =
              new CloudMonitoringOpenTelemetryProvider(options, saNullKeyId2)) {
        assertThat(providerNullKeyId2.getOpenTelemetry())
            .isNotSameInstanceAs(providerNullKeyId1.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(2));
    }
  }

  @Test
  void getOpenTelemetry_withSameCredentialsAcrossTokenRefresh_sharesSdkUntilLastCloses()
      throws IOException {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .setExportIntervalSeconds(30)
            .build();
    OAuth2Credentials mutableCredentials =
        new OAuth2Credentials(AccessToken.newBuilder().setTokenValue("token-1").build()) {
          private int refreshCount = 0;

          @Override
          public AccessToken refreshAccessToken() {
            refreshCount++;
            return AccessToken.newBuilder().setTokenValue("token-" + (refreshCount + 1)).build();
          }
        };
    MetricExporter exporter1 = mockExporter();
    MetricExporter exporter2 = mockExporter();
    AtomicInteger exporterIndex = new AtomicInteger();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> exporterIndex.getAndIncrement() == 0 ? exporter1 : exporter2);

      OpenTelemetry otel1;
      try (CloudMonitoringOpenTelemetryProvider provider1 =
          new CloudMonitoringOpenTelemetryProvider(options, mutableCredentials)) {
        otel1 = provider1.getOpenTelemetry();

        // Mutating the underlying access token changes equals/hashCode on OAuth2Credentials.
        mutableCredentials.refresh();

        try (CloudMonitoringOpenTelemetryProvider provider2 =
            new CloudMonitoringOpenTelemetryProvider(options, mutableCredentials)) {
          assertThat(provider2.getOpenTelemetry()).isSameInstanceAs(otel1);
          provider1.close();
          verify(exporter1, never()).shutdown();
          assertThat(provider2.getOpenTelemetry()).isSameInstanceAs(otel1);
        }
        verify(exporter1).shutdown();
      }

      try (CloudMonitoringOpenTelemetryProvider provider3 =
          new CloudMonitoringOpenTelemetryProvider(options, mutableCredentials)) {
        assertThat(provider3.getOpenTelemetry()).isNotSameInstanceAs(otel1);
      }
      verify(exporter2).shutdown();
    }
  }

  @Test
  void getOpenTelemetry_withDistinctProjectIdOrExportInterval_isolatesSdkInstances() {
    UserCredentials credentials = createTestUserCredentials("refresh-token-1");
    OpenTelemetryOptions optionsA =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("project-a")
            .setExportIntervalSeconds(30)
            .build();
    OpenTelemetryOptions optionsB =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("project-b")
            .setExportIntervalSeconds(30)
            .build();
    OpenTelemetryOptions optionsC =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("project-a")
            .setExportIntervalSeconds(60)
            .build();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider providerA =
              new CloudMonitoringOpenTelemetryProvider(optionsA, credentials);
          CloudMonitoringOpenTelemetryProvider providerB =
              new CloudMonitoringOpenTelemetryProvider(optionsB, credentials);
          CloudMonitoringOpenTelemetryProvider providerC =
              new CloudMonitoringOpenTelemetryProvider(optionsC, credentials)) {
        OpenTelemetry otelA = providerA.getOpenTelemetry();
        OpenTelemetry otelB = providerB.getOpenTelemetry();
        OpenTelemetry otelC = providerC.getOpenTelemetry();

        assertThat(otelA).isNotSameInstanceAs(otelB);
        assertThat(otelA).isNotSameInstanceAs(otelC);
        assertThat(otelB).isNotSameInstanceAs(otelC);
      }
    }
  }

  @Test
  void getOpenTelemetry_whenSdkConstructionThrows_keepsProviderOpenAndAllowsRetry() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .setExportIntervalSeconds(30)
            .build();
    UserCredentials credentials = createTestUserCredentials("refresh-token-1");
    MetricExporter exporter = mockExporter();
    AtomicInteger attempts = new AtomicInteger();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(
              invocation -> {
                if (attempts.getAndIncrement() == 0) {
                  throw new IllegalStateException("exporter initialization failed");
                }
                return exporter;
              });

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options, credentials)) {
        IllegalStateException thrown =
            assertThrows(IllegalStateException.class, provider::getOpenTelemetry);
        assertThat(thrown).hasMessageThat().contains("exporter initialization failed");
        assertThat(CloudMonitoringOpenTelemetryProvider.activeEntryCount()).isEqualTo(1);

        // Retrying on the same provider succeeds because failed init does not close it.
        assertThat(provider.getOpenTelemetry()).isNotNull();
      }
      assertThat(CloudMonitoringOpenTelemetryProvider.activeEntryCount()).isEqualTo(0);
      verify(exporter, times(1)).shutdown();
    }
  }

  @Test
  void concurrentOpenGetAndClose_neverLeaksEntriesAndShutsDownEveryExporterOnce() throws Exception {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-concurrent")
            .setExportIntervalSeconds(30)
            .build();
    UserCredentials credentials = createTestUserCredentials("refresh-token-concurrent");
    List<MetricExporter> createdExporters = Collections.synchronizedList(new ArrayList<>());
    int threadCount = 8;
    int rounds = 15;
    ExecutorService executor = Executors.newFixedThreadPool(threadCount);

    try {
      for (int round = 0; round < rounds; round++) {
        CountDownLatch readyLatch = new CountDownLatch(threadCount);
        CountDownLatch startLatch = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>(threadCount);
        for (int t = 0; t < threadCount; t++) {
          futures.add(
              executor.submit(
                  () -> {
                    readyLatch.countDown();
                    startLatch.await();
                    try (CloudMonitoringOpenTelemetryProvider provider =
                        new CloudMonitoringOpenTelemetryProvider(options, credentials) {
                          @Override
                          MetricExporter createMetricExporter(MetricConfiguration configuration) {
                            MetricExporter exporter = mockExporter();
                            createdExporters.add(exporter);
                            return exporter;
                          }
                        }) {
                      assertThat(provider.getOpenTelemetry()).isNotNull();
                    }
                    return null;
                  }));
        }
        assertThat(readyLatch.await(10, TimeUnit.SECONDS)).isTrue();
        startLatch.countDown();
        for (Future<?> future : futures) {
          future.get(10, TimeUnit.SECONDS);
        }
        assertThat(CloudMonitoringOpenTelemetryProvider.activeEntryCount()).isEqualTo(0);
      }

      assertThat(createdExporters).isNotEmpty();
      for (MetricExporter exporter : createdExporters) {
        verify(exporter, times(1)).shutdown();
      }

      try (CloudMonitoringOpenTelemetryProvider afterProvider =
          new CloudMonitoringOpenTelemetryProvider(options, credentials) {
            @Override
            MetricExporter createMetricExporter(MetricConfiguration configuration) {
              MetricExporter exporter = mockExporter();
              createdExporters.add(exporter);
              return exporter;
            }
          }) {
        assertThat(afterProvider.getOpenTelemetry()).isNotNull();
      }
      assertThat(CloudMonitoringOpenTelemetryProvider.activeEntryCount()).isEqualTo(0);
      verify(createdExporters.get(createdExporters.size() - 1), times(1)).shutdown();
    } finally {
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  void getOpenTelemetry_assignsUniqueServiceInstanceIdPerSdkEntry() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .setExportIntervalSeconds(300)
            .build();
    UserCredentials credentials1 = createTestUserCredentials("refresh-token-1");
    UserCredentials credentials2 = createTestUserCredentials("refresh-token-2");
    MetricExporter exporter1 = mockExporter();
    MetricExporter exporter2 = mockExporter();
    AtomicInteger exporterIndex = new AtomicInteger();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> exporterIndex.getAndIncrement() == 0 ? exporter1 : exporter2);

      try (CloudMonitoringOpenTelemetryProvider provider1 =
              new CloudMonitoringOpenTelemetryProvider(options, credentials1);
          CloudMonitoringOpenTelemetryProvider provider2 =
              new CloudMonitoringOpenTelemetryProvider(options, credentials2)) {
        LongCounter counter1 =
            provider1.getOpenTelemetry().getMeter("test").counterBuilder("c1").build();
        counter1.add(1L);
        LongCounter counter2 =
            provider2.getOpenTelemetry().getMeter("test").counterBuilder("c2").build();
        counter2.add(1L);
      }

      @SuppressWarnings("unchecked")
      ArgumentCaptor<Collection<MetricData>> metrics1Captor =
          ArgumentCaptor.forClass(Collection.class);
      @SuppressWarnings("unchecked")
      ArgumentCaptor<Collection<MetricData>> metrics2Captor =
          ArgumentCaptor.forClass(Collection.class);
      verify(exporter1, atLeastOnce()).export(metrics1Captor.capture());
      verify(exporter2, atLeastOnce()).export(metrics2Captor.capture());

      String instanceId1 =
          metrics1Captor
              .getValue()
              .iterator()
              .next()
              .getResource()
              .getAttribute(AttributeKey.stringKey("service.instance.id"));
      String instanceId2 =
          metrics2Captor
              .getValue()
              .iterator()
              .next()
              .getResource()
              .getAttribute(AttributeKey.stringKey("service.instance.id"));
      assertThat(instanceId1).isNotNull();
      assertThat(instanceId2).isNotNull();
      assertThat(instanceId1).isNotEqualTo(instanceId2);
    }
  }

  @Test
  void flushAndCloseSdk_whenFlushThrowsError_closesSdkAndPreservesErrorWithSuppressedException() {
    AssertionError flushError = new AssertionError("flush error");
    IllegalStateException closeException = new IllegalStateException("close failure");
    AtomicBoolean closeCalled = new AtomicBoolean(false);

    AssertionError thrown =
        assertThrows(
            AssertionError.class,
            () ->
                CloudMonitoringOpenTelemetryProvider.flushAndCloseSdk(
                    () -> {
                      throw flushError;
                    },
                    () -> {
                      closeCalled.set(true);
                      throw closeException;
                    }));

    assertThat(closeCalled.get()).isTrue();
    assertThat(thrown).isSameInstanceAs(flushError);
    assertThat(thrown.getSuppressed()).asList().containsExactly(closeException);
  }

  @Test
  void flushAndCloseSdk_whenFlushSucceedsAndCloseThrowsRuntimeException_rethrowsRuntimeException() {
    IllegalStateException closeException = new IllegalStateException("close failure");

    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () ->
                CloudMonitoringOpenTelemetryProvider.flushAndCloseSdk(
                    () -> {},
                    () -> {
                      throw closeException;
                    }));

    assertThat(thrown).isSameInstanceAs(closeException);
  }

  @Test
  void getOpenTelemetry_withValueCredentials_reusesServiceInstanceIdAcrossCloseAndReopen() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-deterministic-value")
            .setExportIntervalSeconds(300)
            .build();
    UserCredentials credentials = createTestUserCredentials("refresh-token-deterministic");
    MetricExporter exporter1 = mockExporter();
    MetricExporter exporter2 = mockExporter();
    AtomicInteger exporterIndex = new AtomicInteger();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> exporterIndex.getAndIncrement() == 0 ? exporter1 : exporter2);

      try (CloudMonitoringOpenTelemetryProvider provider1 =
          new CloudMonitoringOpenTelemetryProvider(options, credentials)) {
        provider1.getOpenTelemetry().getMeter("test").counterBuilder("c1").build().add(1L);
      }
      try (CloudMonitoringOpenTelemetryProvider provider2 =
          new CloudMonitoringOpenTelemetryProvider(options, credentials)) {
        provider2.getOpenTelemetry().getMeter("test").counterBuilder("c2").build().add(1L);
      }

      String instanceId1 = captureServiceInstanceId(exporter1);
      String instanceId2 = captureServiceInstanceId(exporter2);
      assertThat(instanceId1).isNotNull();
      assertThat(instanceId1).isEqualTo(instanceId2);
    }
  }

  @Test
  void getOpenTelemetry_withNullCredentials_reusesServiceInstanceIdAcrossCloseAndReopen() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-deterministic-null")
            .setExportIntervalSeconds(300)
            .build();
    MetricExporter exporter1 = mockExporter();
    MetricExporter exporter2 = mockExporter();
    AtomicInteger exporterIndex = new AtomicInteger();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> exporterIndex.getAndIncrement() == 0 ? exporter1 : exporter2);

      try (CloudMonitoringOpenTelemetryProvider provider1 =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        provider1.getOpenTelemetry().getMeter("test").counterBuilder("c1").build().add(1L);
      }
      try (CloudMonitoringOpenTelemetryProvider provider2 =
          new CloudMonitoringOpenTelemetryProvider(options)) {
        provider2.getOpenTelemetry().getMeter("test").counterBuilder("c2").build().add(1L);
      }

      String instanceId1 = captureServiceInstanceId(exporter1);
      String instanceId2 = captureServiceInstanceId(exporter2);
      assertThat(instanceId1).isNotNull();
      assertThat(instanceId1).isEqualTo(instanceId2);
    }
  }

  @Test
  void
      getOpenTelemetry_withImpersonatedWrappingUserCredentials_reusesServiceInstanceIdAcrossCloseAndReopen() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-deterministic-imp")
            .setExportIntervalSeconds(300)
            .build();
    UserCredentials source = createTestUserCredentials("imp-deterministic-source");
    ImpersonatedCredentials imp1 =
        ImpersonatedCredentials.create(
            source,
            "target@example.iam.gserviceaccount.com",
            List.of("delegate@example.iam.gserviceaccount.com"),
            List.of("https://www.googleapis.com/auth/cloud-platform"),
            3600);
    ImpersonatedCredentials imp2 =
        ImpersonatedCredentials.create(
            source,
            "target@example.iam.gserviceaccount.com",
            List.of("delegate@example.iam.gserviceaccount.com"),
            List.of("https://www.googleapis.com/auth/cloud-platform"),
            3600);
    MetricExporter exporter1 = mockExporter();
    MetricExporter exporter2 = mockExporter();
    AtomicInteger exporterIndex = new AtomicInteger();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> exporterIndex.getAndIncrement() == 0 ? exporter1 : exporter2);

      try (CloudMonitoringOpenTelemetryProvider provider1 =
          new CloudMonitoringOpenTelemetryProvider(options, imp1)) {
        provider1.getOpenTelemetry().getMeter("test").counterBuilder("c1").build().add(1L);
      }
      try (CloudMonitoringOpenTelemetryProvider provider2 =
          new CloudMonitoringOpenTelemetryProvider(options, imp2)) {
        provider2.getOpenTelemetry().getMeter("test").counterBuilder("c2").build().add(1L);
      }

      assertThat(captureServiceInstanceId(exporter1))
          .isEqualTo(captureServiceInstanceId(exporter2));
    }
  }

  @Test
  void
      getOpenTelemetry_withIdentityCredentials_generatesDistinctServiceInstanceIdAcrossCloseAndReopen() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-identity-uuid")
            .setExportIntervalSeconds(300)
            .build();
    OAuth2Credentials credentials =
        OAuth2Credentials.create(AccessToken.newBuilder().setTokenValue("token-1").build());
    MetricExporter exporter1 = mockExporter();
    MetricExporter exporter2 = mockExporter();
    AtomicInteger exporterIndex = new AtomicInteger();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> exporterIndex.getAndIncrement() == 0 ? exporter1 : exporter2);

      try (CloudMonitoringOpenTelemetryProvider provider1 =
          new CloudMonitoringOpenTelemetryProvider(options, credentials)) {
        provider1.getOpenTelemetry().getMeter("test").counterBuilder("c1").build().add(1L);
      }
      try (CloudMonitoringOpenTelemetryProvider provider2 =
          new CloudMonitoringOpenTelemetryProvider(options, credentials)) {
        provider2.getOpenTelemetry().getMeter("test").counterBuilder("c2").build().add(1L);
      }

      String instanceId1 = captureServiceInstanceId(exporter1);
      String instanceId2 = captureServiceInstanceId(exporter2);
      assertThat(instanceId1).isNotNull();
      assertThat(instanceId2).isNotNull();
      assertThat(instanceId1).isNotEqualTo(instanceId2);
    }
  }

  @Test
  void
      getOpenTelemetry_withImpersonatedWrappingIdentityCredentials_generatesDistinctServiceInstanceIdAcrossCloseAndReopen() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-imp-identity-uuid")
            .setExportIntervalSeconds(300)
            .build();
    GoogleCredentials source =
        GoogleCredentials.create(AccessToken.newBuilder().setTokenValue("token-1").build());
    ImpersonatedCredentials imp =
        ImpersonatedCredentials.create(
            source,
            "target@example.iam.gserviceaccount.com",
            List.of(),
            List.of("https://www.googleapis.com/auth/cloud-platform"),
            3600);
    MetricExporter exporter1 = mockExporter();
    MetricExporter exporter2 = mockExporter();
    AtomicInteger exporterIndex = new AtomicInteger();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> exporterIndex.getAndIncrement() == 0 ? exporter1 : exporter2);

      try (CloudMonitoringOpenTelemetryProvider provider1 =
          new CloudMonitoringOpenTelemetryProvider(options, imp)) {
        provider1.getOpenTelemetry().getMeter("test").counterBuilder("c1").build().add(1L);
      }
      try (CloudMonitoringOpenTelemetryProvider provider2 =
          new CloudMonitoringOpenTelemetryProvider(options, imp)) {
        provider2.getOpenTelemetry().getMeter("test").counterBuilder("c2").build().add(1L);
      }

      String instanceId1 = captureServiceInstanceId(exporter1);
      String instanceId2 = captureServiceInstanceId(exporter2);
      assertThat(instanceId1).isNotNull();
      assertThat(instanceId2).isNotNull();
      assertThat(instanceId1).isNotEqualTo(instanceId2);
    }
  }

  @Test
  void getOpenTelemetry_whenPeriodicMetricReaderBuildThrows_closesMetricExporter() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-reader-build-fail");
    UserCredentials credentials = createTestUserCredentials("refresh-token-reader-fail");
    MetricExporter exporter = mockExporter();
    IllegalStateException readerFailure = new IllegalStateException("reader build failed");

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<PeriodicMetricReader> mockedReader = mockStatic(PeriodicMetricReader.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenReturn(exporter);
      PeriodicMetricReaderBuilder readerBuilder = mock(PeriodicMetricReaderBuilder.class);
      when(readerBuilder.setInterval(any())).thenReturn(readerBuilder);
      when(readerBuilder.build()).thenThrow(readerFailure);
      mockedReader.when(() -> PeriodicMetricReader.builder(exporter)).thenReturn(readerBuilder);

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options, credentials)) {
        IllegalStateException thrown =
            assertThrows(IllegalStateException.class, provider::getOpenTelemetry);

        assertThat(thrown).isSameInstanceAs(readerFailure);
        verify(exporter).close();
      }
    }
  }

  @Test
  void
      getOpenTelemetry_whenPeriodicMetricReaderBuildAndExporterCloseThrowSameException_doesNotSelfSuppress() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-reader-same-exc");
    UserCredentials credentials = createTestUserCredentials("refresh-token-reader-same-exc");
    MetricExporter exporter = mockExporter();
    IllegalStateException sharedFailure = new IllegalStateException("shared reader failure");
    doThrow(sharedFailure).when(exporter).close();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<PeriodicMetricReader> mockedReader = mockStatic(PeriodicMetricReader.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenReturn(exporter);
      PeriodicMetricReaderBuilder readerBuilder = mock(PeriodicMetricReaderBuilder.class);
      when(readerBuilder.setInterval(any())).thenReturn(readerBuilder);
      when(readerBuilder.build()).thenThrow(sharedFailure);
      mockedReader.when(() -> PeriodicMetricReader.builder(exporter)).thenReturn(readerBuilder);

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options, credentials)) {
        IllegalStateException thrown =
            assertThrows(IllegalStateException.class, provider::getOpenTelemetry);

        assertThat(thrown).isSameInstanceAs(sharedFailure);
        assertThat(thrown.getSuppressed()).isEmpty();
        verify(exporter).close();
      }
    }
  }

  @Test
  void getOpenTelemetry_whenSdkMeterProviderBuildThrows_closesMetricReader() throws IOException {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-meter-provider-fail");
    UserCredentials credentials = createTestUserCredentials("refresh-token-meter-provider-fail");
    MetricExporter exporter = mockExporter();
    PeriodicMetricReader mockReader = mock(PeriodicMetricReader.class);
    IllegalStateException meterProviderFailure =
        new IllegalStateException("meter provider build failed");

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<PeriodicMetricReader> mockedReader = mockStatic(PeriodicMetricReader.class);
        MockedStatic<SdkMeterProvider> mockedMeterProvider = mockStatic(SdkMeterProvider.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenReturn(exporter);
      PeriodicMetricReaderBuilder readerBuilder = mock(PeriodicMetricReaderBuilder.class);
      when(readerBuilder.setInterval(any())).thenReturn(readerBuilder);
      when(readerBuilder.build()).thenReturn(mockReader);
      mockedReader.when(() -> PeriodicMetricReader.builder(exporter)).thenReturn(readerBuilder);

      SdkMeterProviderBuilder meterProviderBuilder = mock(SdkMeterProviderBuilder.class);
      when(meterProviderBuilder.setResource(any())).thenReturn(meterProviderBuilder);
      when(meterProviderBuilder.registerView(any(), any())).thenReturn(meterProviderBuilder);
      when(meterProviderBuilder.registerMetricReader(mockReader)).thenReturn(meterProviderBuilder);
      when(meterProviderBuilder.build()).thenThrow(meterProviderFailure);
      mockedMeterProvider.when(SdkMeterProvider::builder).thenReturn(meterProviderBuilder);

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options, credentials)) {
        IllegalStateException thrown =
            assertThrows(IllegalStateException.class, provider::getOpenTelemetry);

        assertThat(thrown).isSameInstanceAs(meterProviderFailure);
        verify(mockReader).close();
        verify(exporter, never()).close();
      }
    }
  }

  @Test
  void getOpenTelemetry_whenOpenTelemetrySdkBuildThrows_closesMeterProvider() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-sdk-build-fail");
    UserCredentials credentials = createTestUserCredentials("refresh-token-sdk-build-fail");
    MetricExporter exporter = mockExporter();
    IllegalStateException sdkBuildFailure = new IllegalStateException("sdk build failed");

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenReturn(exporter);

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options, credentials) {
            @Override
            OpenTelemetrySdk buildOpenTelemetrySdkFromMeterProvider(
                SdkMeterProvider meterProvider) {
              throw sdkBuildFailure;
            }
          }) {
        IllegalStateException thrown =
            assertThrows(IllegalStateException.class, provider::getOpenTelemetry);

        assertThat(thrown).isSameInstanceAs(sdkBuildFailure);
        verify(exporter, times(1)).shutdown();
      }
    }
  }

  @Test
  void
      getOpenTelemetry_whenOpenTelemetrySdkBuildAndMeterProviderCloseThrowSameException_doesNotSelfSuppress() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-sdk-same-exc");
    UserCredentials credentials = createTestUserCredentials("refresh-token-sdk-same-exc");
    MetricExporter exporter = mockExporter();
    SdkMeterProvider mockMeterProvider = mock(SdkMeterProvider.class);
    IllegalStateException sharedFailure = new IllegalStateException("shared sdk failure");
    doThrow(sharedFailure).when(mockMeterProvider).close();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
            mockStatic(GoogleCloudMetricExporter.class);
        MockedStatic<SdkMeterProvider> mockedMeterProvider = mockStatic(SdkMeterProvider.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenReturn(exporter);
      SdkMeterProviderBuilder meterProviderBuilder = mock(SdkMeterProviderBuilder.class);
      when(meterProviderBuilder.setResource(any())).thenReturn(meterProviderBuilder);
      when(meterProviderBuilder.registerView(any(), any())).thenReturn(meterProviderBuilder);
      when(meterProviderBuilder.registerMetricReader(any())).thenReturn(meterProviderBuilder);
      when(meterProviderBuilder.build()).thenReturn(mockMeterProvider);
      mockedMeterProvider.when(SdkMeterProvider::builder).thenReturn(meterProviderBuilder);

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options, credentials) {
            @Override
            OpenTelemetrySdk buildOpenTelemetrySdkFromMeterProvider(
                SdkMeterProvider meterProvider) {
              throw sharedFailure;
            }
          }) {
        IllegalStateException thrown =
            assertThrows(IllegalStateException.class, provider::getOpenTelemetry);

        assertThat(thrown).isSameInstanceAs(sharedFailure);
        assertThat(thrown.getSuppressed()).isEmpty();
        verify(mockMeterProvider).close();
      }
    }
  }

  @Test
  void flushAndCloseSdk_whenFlushAndCloseThrowSameException_doesNotSelfSuppress() {
    IllegalStateException sharedFailure = new IllegalStateException("shared flush/close failure");

    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () ->
                CloudMonitoringOpenTelemetryProvider.flushAndCloseSdk(
                    () -> {
                      throw sharedFailure;
                    },
                    () -> {
                      throw sharedFailure;
                    }));

    assertThat(thrown).isSameInstanceAs(sharedFailure);
    assertThat(thrown.getSuppressed()).isEmpty();
  }

  @Test
  void getOpenTelemetry_whenClosedDuringSdkBuild_discardsBuiltSdkOutsideLockAndThrows()
      throws Exception {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-mid-init-close");
    UserCredentials credentials = createTestUserCredentials("refresh-token-mid-init-close");
    CountDownLatch enteredInitLatch = new CountDownLatch(1);
    CountDownLatch releaseInitLatch = new CountDownLatch(1);
    MetricExporter exporter = mockExporter();
    ExecutorService executor = Executors.newFixedThreadPool(2);
    CloudMonitoringOpenTelemetryProvider provider =
        new CloudMonitoringOpenTelemetryProvider(options, credentials) {
          @Override
          MetricExporter createMetricExporter(MetricConfiguration configuration) {
            enteredInitLatch.countDown();
            try {
              assertThat(releaseInitLatch.await(10, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new IllegalStateException("Interrupted during test init", e);
            }
            return exporter;
          }
        };

    try {
      Object sdkEntry = getPrivateField(provider, "sdkEntry");
      Object sdkInitLock = getPrivateField(sdkEntry, "sdkInitLock");
      AtomicBoolean heldLockDuringShutdown = new AtomicBoolean(true);
      doAnswer(
              invocation -> {
                heldLockDuringShutdown.set(Thread.holdsLock(sdkInitLock));
                return CompletableResultCode.ofSuccess();
              })
          .when(exporter)
          .shutdown();

      Future<OpenTelemetry> initFuture = executor.submit(provider::getOpenTelemetry);
      assertThat(enteredInitLatch.await(10, TimeUnit.SECONDS)).isTrue();

      Future<?> closeFuture =
          executor.submit(
              () -> {
                provider.close();
                return null;
              });
      awaitActiveEntryCount(0);
      releaseInitLatch.countDown();

      ExecutionException thrown =
          assertThrows(ExecutionException.class, () -> initFuture.get(10, TimeUnit.SECONDS));
      closeFuture.get(10, TimeUnit.SECONDS);
      assertThat(thrown).hasCauseThat().isInstanceOf(IllegalStateException.class);
      assertThat(thrown.getCause()).hasMessageThat().contains("closed");
      verify(exporter, times(1)).shutdown();
      assertThat(heldLockDuringShutdown.get()).isFalse();
      assertThat(getPrivateField(sdkEntry, "sdk")).isNull();
    } finally {
      releaseInitLatch.countDown();
      provider.close();
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
    }
    assertThat(CloudMonitoringOpenTelemetryProvider.activeEntryCount()).isEqualTo(0);
  }

  @Test
  void getOpenTelemetry_whenClosedDuringSdkBuildAndDiscardCloseThrows_attachesSuppressedException()
      throws Exception {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-mid-init-close-err");
    UserCredentials credentials = createTestUserCredentials("refresh-token-mid-init-close-err");
    CountDownLatch enteredInitLatch = new CountDownLatch(1);
    CountDownLatch releaseInitLatch = new CountDownLatch(1);
    MetricExporter exporter = mockExporter();
    IllegalStateException discardCloseFailure = new IllegalStateException("discard close failed");
    ExecutorService executor = Executors.newFixedThreadPool(2);
    CloudMonitoringOpenTelemetryProvider provider =
        new CloudMonitoringOpenTelemetryProvider(options, credentials) {
          @Override
          MetricExporter createMetricExporter(MetricConfiguration configuration) {
            enteredInitLatch.countDown();
            try {
              assertThat(releaseInitLatch.await(10, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new IllegalStateException("Interrupted during test init", e);
            }
            return exporter;
          }

          @Override
          void closeSdk(OpenTelemetrySdk sdk) {
            super.closeSdk(sdk);
            throw discardCloseFailure;
          }
        };

    try {
      Future<OpenTelemetry> initFuture = executor.submit(provider::getOpenTelemetry);
      assertThat(enteredInitLatch.await(10, TimeUnit.SECONDS)).isTrue();

      Future<?> closeFuture =
          executor.submit(
              () -> {
                provider.close();
                return null;
              });
      awaitActiveEntryCount(0);
      releaseInitLatch.countDown();

      ExecutionException thrown =
          assertThrows(ExecutionException.class, () -> initFuture.get(10, TimeUnit.SECONDS));
      closeFuture.get(10, TimeUnit.SECONDS);
      assertThat(thrown).hasCauseThat().isInstanceOf(IllegalStateException.class);
      assertThat(thrown.getCause()).hasMessageThat().contains("closed");
      assertThat(thrown.getCause().getSuppressed()).asList().containsExactly(discardCloseFailure);
      verify(exporter, times(1)).shutdown();
    } finally {
      releaseInitLatch.countDown();
      provider.close();
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
    }
    assertThat(CloudMonitoringOpenTelemetryProvider.activeEntryCount()).isEqualTo(0);
  }

  @Test
  void getOpenTelemetry_afterClose_throwsIllegalStateException() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .build();

    try (CloudMonitoringOpenTelemetryProvider provider =
        new CloudMonitoringOpenTelemetryProvider(options)) {
      provider.close();

      IllegalStateException thrown =
          assertThrows(IllegalStateException.class, provider::getOpenTelemetry);

      assertThat(thrown).hasMessageThat().contains("closed");
    }
  }

  @Test
  void getOpenTelemetry_whenClosedWhileWaitingForInitLock_throwsIllegalStateException()
      throws Exception {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-lock-close")
            .setExportIntervalSeconds(30)
            .build();
    UserCredentials credentials = createTestUserCredentials("refresh-token-lock-close");
    CountDownLatch enteredInitLatch = new CountDownLatch(1);
    CountDownLatch releaseInitLatch = new CountDownLatch(1);
    MetricExporter exporter = mockExporter();
    ExecutorService executor = Executors.newFixedThreadPool(3);
    CloudMonitoringOpenTelemetryProvider provider =
        new CloudMonitoringOpenTelemetryProvider(options, credentials) {
          @Override
          MetricExporter createMetricExporter(MetricConfiguration configuration) {
            enteredInitLatch.countDown();
            try {
              assertThat(releaseInitLatch.await(10, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new IllegalStateException("Interrupted during test init", e);
            }
            return exporter;
          }
        };

    try {
      Future<OpenTelemetry> initFuture = executor.submit(provider::getOpenTelemetry);
      assertThat(enteredInitLatch.await(10, TimeUnit.SECONDS)).isTrue();

      AtomicReference<Thread> waiterThreadRef = new AtomicReference<>();
      CountDownLatch waiterStartedLatch = new CountDownLatch(1);
      Future<OpenTelemetry> waiterFuture =
          executor.submit(
              () -> {
                waiterThreadRef.set(Thread.currentThread());
                waiterStartedLatch.countDown();
                return provider.getOpenTelemetry();
              });
      assertThat(waiterStartedLatch.await(10, TimeUnit.SECONDS)).isTrue();
      awaitThreadState(waiterThreadRef.get(), Thread.State.BLOCKED);

      Future<?> closeFuture =
          executor.submit(
              () -> {
                provider.close();
                return null;
              });
      awaitActiveEntryCount(0);

      releaseInitLatch.countDown();
      ExecutionException initThrown =
          assertThrows(ExecutionException.class, () -> initFuture.get(10, TimeUnit.SECONDS));
      assertThat(initThrown).hasCauseThat().isInstanceOf(IllegalStateException.class);
      assertThat(initThrown.getCause()).hasMessageThat().contains("closed");
      closeFuture.get(10, TimeUnit.SECONDS);

      ExecutionException thrown =
          assertThrows(ExecutionException.class, () -> waiterFuture.get(10, TimeUnit.SECONDS));
      assertThat(thrown).hasCauseThat().isInstanceOf(IllegalStateException.class);
      assertThat(thrown.getCause()).hasMessageThat().contains("closed");
      verify(exporter, times(1)).shutdown();
    } finally {
      releaseInitLatch.countDown();
      provider.close();
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
    }
    assertThat(CloudMonitoringOpenTelemetryProvider.activeEntryCount()).isEqualTo(0);
  }

  @Test
  void close_nonLastProviderBeforeSdkInitialized_doesNotFlushAndKeepsEntryActive() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-non-last-close")
            .setExportIntervalSeconds(30)
            .build();
    UserCredentials credentials = createTestUserCredentials("refresh-token-non-last");
    MetricExporter exporter = mockExporter();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenReturn(exporter);

      try (CloudMonitoringOpenTelemetryProvider provider1 =
              new CloudMonitoringOpenTelemetryProvider(options, credentials);
          CloudMonitoringOpenTelemetryProvider provider2 =
              new CloudMonitoringOpenTelemetryProvider(options, credentials)) {
        provider1.close();
        assertThat(CloudMonitoringOpenTelemetryProvider.activeEntryCount()).isEqualTo(1);
        mockedExporter.verifyNoInteractions();

        assertThat(provider2.getOpenTelemetry()).isNotNull();
        mockedExporter.verify(
            () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(1));
        verify(exporter, never()).shutdown();
      }
      verify(exporter, times(1)).shutdown();
    }
    assertThat(CloudMonitoringOpenTelemetryProvider.activeEntryCount()).isEqualTo(0);
  }

  @Test
  void getOpenTelemetry_whenGcpResourceProviderThrows_fallsBackToEmptyResource() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-gcp-resource-error")
            .setExportIntervalSeconds(30)
            .build();
    UserCredentials credentials = createTestUserCredentials("refresh-token-gcp-resource");
    MetricExporter exporter = mockExporter();

    try (MockedConstruction<GCPResourceProvider> mockedResourceProvider =
            mockConstruction(
                GCPResourceProvider.class,
                (mock, context) ->
                    when(mock.createResource(null))
                        .thenThrow(new RuntimeException("metadata unavailable")));
        MockedStatic<GoogleCloudMetricExporter> mockedExporter =
            mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenReturn(exporter);

      try (CloudMonitoringOpenTelemetryProvider provider =
          new CloudMonitoringOpenTelemetryProvider(options, credentials)) {
        assertThat(provider.getOpenTelemetry()).isNotNull();
      }
      assertThat(mockedResourceProvider.constructed()).hasSize(1);
      verify(exporter, times(1)).shutdown();
    }
    assertThat(CloudMonitoringOpenTelemetryProvider.activeEntryCount()).isEqualTo(0);
  }

  @Test
  void getOpenTelemetry_withServiceAccountNullClientEmail_isolatesByInstance() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-sa-null-email");
    ServiceAccountCredentials sa1 = mock(ServiceAccountCredentials.class);
    when(sa1.getClientEmail()).thenReturn(null);
    when(sa1.getPrivateKeyId()).thenReturn("key-1");
    ServiceAccountCredentials sa2 = mock(ServiceAccountCredentials.class);
    when(sa2.getClientEmail()).thenReturn(null);
    when(sa2.getPrivateKeyId()).thenReturn("key-1");

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider provider1 =
              new CloudMonitoringOpenTelemetryProvider(options, sa1);
          CloudMonitoringOpenTelemetryProvider provider2 =
              new CloudMonitoringOpenTelemetryProvider(options, sa2)) {
        assertThat(provider1.getOpenTelemetry()).isNotSameInstanceAs(provider2.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(2));
    }
  }

  @Test
  void getOpenTelemetry_withImpersonatedCredentialsNullAccount_isolatesByInstance() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-imp-null-account");
    ImpersonatedCredentials impNullAccount1 = mock(ImpersonatedCredentials.class);
    when(impNullAccount1.getAccount()).thenReturn(null);
    when(impNullAccount1.toBuilder()).thenReturn(mock(ImpersonatedCredentials.Builder.class));
    ImpersonatedCredentials impNullAccount2 = mock(ImpersonatedCredentials.class);
    when(impNullAccount2.getAccount()).thenReturn(null);
    when(impNullAccount2.toBuilder()).thenReturn(mock(ImpersonatedCredentials.Builder.class));

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider p1 =
              new CloudMonitoringOpenTelemetryProvider(options, impNullAccount1);
          CloudMonitoringOpenTelemetryProvider p2 =
              new CloudMonitoringOpenTelemetryProvider(options, impNullAccount2)) {
        assertThat(p1.getOpenTelemetry()).isNotSameInstanceAs(p2.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(2));
    }
  }

  @Test
  void getOpenTelemetry_withImpersonatedCredentialsNullBuilder_isolatesByInstance() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-imp-null-builder");
    ImpersonatedCredentials impNullBuilder1 = mock(ImpersonatedCredentials.class);
    when(impNullBuilder1.getAccount()).thenReturn("sa@example.iam.gserviceaccount.com");
    when(impNullBuilder1.toBuilder()).thenReturn(null);
    ImpersonatedCredentials impNullBuilder2 = mock(ImpersonatedCredentials.class);
    when(impNullBuilder2.getAccount()).thenReturn("sa@example.iam.gserviceaccount.com");
    when(impNullBuilder2.toBuilder()).thenReturn(null);

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider p1 =
              new CloudMonitoringOpenTelemetryProvider(options, impNullBuilder1);
          CloudMonitoringOpenTelemetryProvider p2 =
              new CloudMonitoringOpenTelemetryProvider(options, impNullBuilder2)) {
        assertThat(p1.getOpenTelemetry()).isNotSameInstanceAs(p2.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(2));
    }
  }

  @Test
  void getOpenTelemetry_withImpersonatedCredentialsNullScopesAndDelegates_sharesSdk() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-imp-null-lists");
    UserCredentials sourceCredentials = createTestUserCredentials("imp-source-refresh");
    ImpersonatedCredentials.Builder builder1 = mock(ImpersonatedCredentials.Builder.class);
    when(builder1.getScopes()).thenReturn(null);
    when(builder1.getDelegates()).thenReturn(null);
    when(builder1.getUniverseDomain()).thenReturn("googleapis.com");
    ImpersonatedCredentials imp1 = mock(ImpersonatedCredentials.class);
    when(imp1.getAccount()).thenReturn("sa@example.iam.gserviceaccount.com");
    when(imp1.getSourceCredentials()).thenReturn(sourceCredentials);
    when(imp1.toBuilder()).thenReturn(builder1);

    ImpersonatedCredentials.Builder builder2 = mock(ImpersonatedCredentials.Builder.class);
    when(builder2.getScopes()).thenReturn(null);
    when(builder2.getDelegates()).thenReturn(null);
    when(builder2.getUniverseDomain()).thenReturn("googleapis.com");
    ImpersonatedCredentials imp2 = mock(ImpersonatedCredentials.class);
    when(imp2.getAccount()).thenReturn("sa@example.iam.gserviceaccount.com");
    when(imp2.getSourceCredentials()).thenReturn(sourceCredentials);
    when(imp2.toBuilder()).thenReturn(builder2);

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider p1 =
              new CloudMonitoringOpenTelemetryProvider(options, imp1);
          CloudMonitoringOpenTelemetryProvider p2 =
              new CloudMonitoringOpenTelemetryProvider(options, imp2)) {
        assertThat(p1.getOpenTelemetry()).isSameInstanceAs(p2.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(1));
    }
  }

  @Test
  void getOpenTelemetry_withUserCredentialsNullRefreshToken_isolatesByInstance() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-uc-null-refresh");
    UserCredentials accessOnly1 =
        UserCredentials.newBuilder()
            .setClientId("client-access-only")
            .setClientSecret("secret-access-only")
            .setAccessToken(AccessToken.newBuilder().setTokenValue("access-only-1").build())
            .build();
    UserCredentials accessOnly2 =
        UserCredentials.newBuilder()
            .setClientId("client-access-only")
            .setClientSecret("secret-access-only")
            .setAccessToken(AccessToken.newBuilder().setTokenValue("access-only-2").build())
            .build();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider pAccess1 =
              new CloudMonitoringOpenTelemetryProvider(options, accessOnly1);
          CloudMonitoringOpenTelemetryProvider pAccess2 =
              new CloudMonitoringOpenTelemetryProvider(options, accessOnly2)) {
        assertThat(pAccess1.getOpenTelemetry()).isNotSameInstanceAs(pAccess2.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(2));
    }
  }

  @Test
  void getOpenTelemetry_withUserCredentialsNullClientSecret_sharesSdk() throws IOException {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-uc-null-secret");
    UserCredentials noSecret1 = mock(UserCredentials.class);
    when(noSecret1.getClientId()).thenReturn("client-no-secret");
    when(noSecret1.getClientSecret()).thenReturn(null);
    when(noSecret1.getRefreshToken()).thenReturn("refresh-no-secret");
    when(noSecret1.getUniverseDomain()).thenReturn("googleapis.com");
    UserCredentials noSecret2 = mock(UserCredentials.class);
    when(noSecret2.getClientId()).thenReturn("client-no-secret");
    when(noSecret2.getClientSecret()).thenReturn(null);
    when(noSecret2.getRefreshToken()).thenReturn("refresh-no-secret");
    when(noSecret2.getUniverseDomain()).thenReturn("googleapis.com");

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider pNoSecret1 =
              new CloudMonitoringOpenTelemetryProvider(options, noSecret1);
          CloudMonitoringOpenTelemetryProvider pNoSecret2 =
              new CloudMonitoringOpenTelemetryProvider(options, noSecret2)) {
        assertThat(pNoSecret1.getOpenTelemetry()).isSameInstanceAs(pNoSecret2.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(1));
    }
  }

  @Test
  void getOpenTelemetry_withUserCredentialsNullBuilder_sharesSdk() throws IOException {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-uc-null-builder");
    UserCredentials nullBuilderUc1 = mock(UserCredentials.class);
    when(nullBuilderUc1.getRefreshToken()).thenReturn("refresh-null-builder");
    when(nullBuilderUc1.getClientId()).thenReturn("client-null-builder");
    when(nullBuilderUc1.toBuilder()).thenReturn(null);
    when(nullBuilderUc1.getUniverseDomain()).thenReturn("googleapis.com");

    UserCredentials nullBuilderUc2 = mock(UserCredentials.class);
    when(nullBuilderUc2.getRefreshToken()).thenReturn("refresh-null-builder");
    when(nullBuilderUc2.getClientId()).thenReturn("client-null-builder");
    when(nullBuilderUc2.toBuilder()).thenReturn(null);
    when(nullBuilderUc2.getUniverseDomain()).thenReturn("googleapis.com");

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider pNullBuilder1 =
              new CloudMonitoringOpenTelemetryProvider(options, nullBuilderUc1);
          CloudMonitoringOpenTelemetryProvider pNullBuilder2 =
              new CloudMonitoringOpenTelemetryProvider(options, nullBuilderUc2)) {
        assertThat(pNullBuilder1.getOpenTelemetry())
            .isSameInstanceAs(pNullBuilder2.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(1));
    }
  }

  @Test
  void getOpenTelemetry_withUserCredentialsUniverseDomainIOException_fallsBackToBuilder()
      throws IOException {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-uc-universe-io");
    UserCredentials.Builder ioFallbackBuilder1 = mock(UserCredentials.Builder.class);
    when(ioFallbackBuilder1.getTokenServerUri())
        .thenReturn(URI.create("https://oauth2.googleapis.com/token"));
    when(ioFallbackBuilder1.getUniverseDomain()).thenReturn("googleapis.com");
    UserCredentials ioFallbackUc1 = mock(UserCredentials.class);
    when(ioFallbackUc1.getRefreshToken()).thenReturn("refresh-io");
    when(ioFallbackUc1.getClientId()).thenReturn("client-io");
    when(ioFallbackUc1.toBuilder()).thenReturn(ioFallbackBuilder1);
    when(ioFallbackUc1.getUniverseDomain()).thenThrow(new IOException("universe unavailable"));

    UserCredentials.Builder ioFallbackBuilder2 = mock(UserCredentials.Builder.class);
    when(ioFallbackBuilder2.getTokenServerUri())
        .thenReturn(URI.create("https://oauth2.googleapis.com/token"));
    when(ioFallbackBuilder2.getUniverseDomain()).thenReturn("googleapis.com");
    UserCredentials ioFallbackUc2 = mock(UserCredentials.class);
    when(ioFallbackUc2.getRefreshToken()).thenReturn("refresh-io");
    when(ioFallbackUc2.getClientId()).thenReturn("client-io");
    when(ioFallbackUc2.toBuilder()).thenReturn(ioFallbackBuilder2);
    when(ioFallbackUc2.getUniverseDomain()).thenThrow(new IOException("universe unavailable"));

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider pIo1 =
              new CloudMonitoringOpenTelemetryProvider(options, ioFallbackUc1);
          CloudMonitoringOpenTelemetryProvider pIo2 =
              new CloudMonitoringOpenTelemetryProvider(options, ioFallbackUc2)) {
        assertThat(pIo1.getOpenTelemetry()).isSameInstanceAs(pIo2.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(1));
    }
  }

  @Test
  void getOpenTelemetry_withUserCredentialsUniverseDomainIOExceptionAndNullBuilder_succeeds()
      throws IOException {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-uc-io-null-builder");
    UserCredentials ioNullBuilderUc = mock(UserCredentials.class);
    when(ioNullBuilderUc.getRefreshToken()).thenReturn("refresh-io-null-builder");
    when(ioNullBuilderUc.getClientId()).thenReturn("client-io-null-builder");
    when(ioNullBuilderUc.toBuilder()).thenReturn(null);
    when(ioNullBuilderUc.getUniverseDomain()).thenThrow(new IOException("universe unavailable"));

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider pIoNullBuilder =
          new CloudMonitoringOpenTelemetryProvider(options, ioNullBuilderUc)) {
        assertThat(pIoNullBuilder.getOpenTelemetry()).isNotNull();
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(1));
    }
  }

  @Test
  void getOpenTelemetry_withComputeEngineCredentialsNullBuilderAndNullScopes_sharesSdk() {
    OpenTelemetryOptions options = cloudMonitoringOptions("test-project-ce-nulls");
    ComputeEngineCredentials ce1 = mock(ComputeEngineCredentials.class);
    when(ce1.getScopes()).thenReturn(null);
    when(ce1.toBuilder()).thenReturn(null);
    ComputeEngineCredentials ce2 = mock(ComputeEngineCredentials.class);
    when(ce2.getScopes()).thenReturn(null);
    when(ce2.toBuilder()).thenReturn(null);

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider p1 =
              new CloudMonitoringOpenTelemetryProvider(options, ce1);
          CloudMonitoringOpenTelemetryProvider p2 =
              new CloudMonitoringOpenTelemetryProvider(options, ce2)) {
        assertThat(p1.getOpenTelemetry()).isSameInstanceAs(p2.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(1));
    }
  }

  @Test
  void sdkKey_equalsAndHashCode_comparesProjectIntervalAndCredentialKey() throws Exception {
    OpenTelemetryOptions optionsA30 = cloudMonitoringOptions("project-a");
    OpenTelemetryOptions optionsB30 = cloudMonitoringOptions("project-b");
    OpenTelemetryOptions optionsA60 =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("project-a")
            .setExportIntervalSeconds(60)
            .build();
    UserCredentials uc1 = createTestUserCredentials("token-1");
    UserCredentials uc1Eq = createTestUserCredentials("token-1");
    UserCredentials uc2 = createTestUserCredentials("token-2");

    try (CloudMonitoringOpenTelemetryProvider p1 =
            new CloudMonitoringOpenTelemetryProvider(optionsA30, uc1);
        CloudMonitoringOpenTelemetryProvider p1Eq =
            new CloudMonitoringOpenTelemetryProvider(optionsA30, uc1Eq);
        CloudMonitoringOpenTelemetryProvider pDiffProject =
            new CloudMonitoringOpenTelemetryProvider(optionsB30, uc1);
        CloudMonitoringOpenTelemetryProvider pDiffInterval =
            new CloudMonitoringOpenTelemetryProvider(optionsA60, uc1);
        CloudMonitoringOpenTelemetryProvider pDiffCred =
            new CloudMonitoringOpenTelemetryProvider(optionsA30, uc2)) {
      Object sdkKey1 = getPrivateField(p1, "sdkKey");
      Object sdkKey1Eq = getPrivateField(p1Eq, "sdkKey");
      Object sdkKeyDiffProject = getPrivateField(pDiffProject, "sdkKey");
      Object sdkKeyDiffInterval = getPrivateField(pDiffInterval, "sdkKey");
      Object sdkKeyDiffCred = getPrivateField(pDiffCred, "sdkKey");

      assertThat(sdkKey1.equals(sdkKey1)).isTrue();
      assertThat(sdkKey1.equals("not-an-sdk-key")).isFalse();
      assertThat(sdkKey1.equals(sdkKey1Eq)).isTrue();
      assertThat(sdkKey1.hashCode()).isEqualTo(sdkKey1Eq.hashCode());
      assertThat(sdkKey1.equals(sdkKeyDiffProject)).isFalse();
      assertThat(sdkKey1.equals(sdkKeyDiffInterval)).isFalse();
      assertThat(sdkKey1.equals(sdkKeyDiffCred)).isFalse();
    }
    assertThat(CloudMonitoringOpenTelemetryProvider.activeEntryCount()).isEqualTo(0);
  }

  @Test
  void valueCredentialKey_equalsAndHashCode_comparesValues() throws Exception {
    OpenTelemetryOptions options = cloudMonitoringOptions("project-a");
    UserCredentials uc1 = createTestUserCredentials("token-1");
    UserCredentials uc1Eq = createTestUserCredentials("token-1");
    UserCredentials uc2 = createTestUserCredentials("token-2");
    OAuth2Credentials oauth1 =
        OAuth2Credentials.create(AccessToken.newBuilder().setTokenValue("oauth-1").build());

    try (CloudMonitoringOpenTelemetryProvider p1 =
            new CloudMonitoringOpenTelemetryProvider(options, uc1);
        CloudMonitoringOpenTelemetryProvider p1Eq =
            new CloudMonitoringOpenTelemetryProvider(options, uc1Eq);
        CloudMonitoringOpenTelemetryProvider pDiffCred =
            new CloudMonitoringOpenTelemetryProvider(options, uc2);
        CloudMonitoringOpenTelemetryProvider pIdentity =
            new CloudMonitoringOpenTelemetryProvider(options, oauth1)) {
      Object valKey1 = getPrivateField(getPrivateField(p1, "sdkKey"), "credentialKey");
      Object valKey1Eq = getPrivateField(getPrivateField(p1Eq, "sdkKey"), "credentialKey");
      Object valKey2 = getPrivateField(getPrivateField(pDiffCred, "sdkKey"), "credentialKey");
      Object idKey = getPrivateField(getPrivateField(pIdentity, "sdkKey"), "credentialKey");

      assertThat(valKey1.equals(valKey1)).isTrue();
      assertThat(valKey1.equals("not-a-credential-key")).isFalse();
      assertThat(valKey1.equals(idKey)).isFalse();
      assertThat(valKey1.equals(valKey1Eq)).isTrue();
      assertThat(valKey1.hashCode()).isEqualTo(valKey1Eq.hashCode());
      assertThat(valKey1.equals(valKey2)).isFalse();
    }
    assertThat(CloudMonitoringOpenTelemetryProvider.activeEntryCount()).isEqualTo(0);
  }

  @Test
  void identityCredentialKey_equalsAndHashCode_usesReferenceIdentity() throws Exception {
    OpenTelemetryOptions options = cloudMonitoringOptions("project-a");
    UserCredentials uc1 = createTestUserCredentials("token-1");
    OAuth2Credentials oauth1 =
        OAuth2Credentials.create(AccessToken.newBuilder().setTokenValue("oauth-1").build());
    OAuth2Credentials oauth2 =
        OAuth2Credentials.create(AccessToken.newBuilder().setTokenValue("oauth-1").build());

    try (CloudMonitoringOpenTelemetryProvider pVal =
            new CloudMonitoringOpenTelemetryProvider(options, uc1);
        CloudMonitoringOpenTelemetryProvider pIdentity1 =
            new CloudMonitoringOpenTelemetryProvider(options, oauth1);
        CloudMonitoringOpenTelemetryProvider pIdentity1Same =
            new CloudMonitoringOpenTelemetryProvider(options, oauth1);
        CloudMonitoringOpenTelemetryProvider pIdentity2 =
            new CloudMonitoringOpenTelemetryProvider(options, oauth2)) {
      Object valKey = getPrivateField(getPrivateField(pVal, "sdkKey"), "credentialKey");
      Object idKey1 = getPrivateField(getPrivateField(pIdentity1, "sdkKey"), "credentialKey");
      Object idKey1Same =
          getPrivateField(getPrivateField(pIdentity1Same, "sdkKey"), "credentialKey");
      Object idKey2 = getPrivateField(getPrivateField(pIdentity2, "sdkKey"), "credentialKey");

      assertThat(idKey1.equals(idKey1)).isTrue();
      assertThat(idKey1.equals("not-a-credential-key")).isFalse();
      assertThat(idKey1.equals(valKey)).isFalse();
      assertThat(idKey1.equals(idKey1Same)).isTrue();
      assertThat(idKey1.hashCode()).isEqualTo(idKey1Same.hashCode());
      assertThat(idKey1.equals(idKey2)).isFalse();
    }
    assertThat(CloudMonitoringOpenTelemetryProvider.activeEntryCount()).isEqualTo(0);
  }

  private static OpenTelemetryOptions cloudMonitoringOptions(String projectId) {
    return OpenTelemetryOptions.builder()
        .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
        .setProjectId(projectId)
        .setExportIntervalSeconds(30)
        .build();
  }

  private static ComputeEngineCredentials mockComputeEngineCredentials(
      ComputeEngineCredentials.GoogleAuthTransport transport,
      ComputeEngineCredentials.BindingEnforcement bindingEnforcement) {
    ComputeEngineCredentials.Builder builder = mock(ComputeEngineCredentials.Builder.class);
    when(builder.getGoogleAuthTransport()).thenReturn(transport);
    when(builder.getBindingEnforcement()).thenReturn(bindingEnforcement);
    when(builder.getUniverseDomain()).thenReturn("googleapis.com");
    ComputeEngineCredentials credentials = mock(ComputeEngineCredentials.class);
    when(credentials.getScopes()).thenReturn(Collections.emptySet());
    when(credentials.toBuilder()).thenReturn(builder);
    return credentials;
  }

  private static Object getPrivateField(Object target, String fieldName) throws Exception {
    Class<?> clazz = target.getClass();
    while (clazz != null) {
      try {
        Field field = clazz.getDeclaredField(fieldName);
        field.setAccessible(true);
        return field.get(target);
      } catch (NoSuchFieldException ignored) {
        clazz = clazz.getSuperclass();
      }
    }
    throw new NoSuchFieldException(fieldName);
  }

  private static void awaitThreadState(Thread thread, Thread.State targetState) {
    long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (thread.getState() != targetState) {
      if (System.nanoTime() > deadlineNanos) {
        throw new AssertionError(
            "Timed out waiting for thread state "
                + targetState
                + ", current: "
                + thread.getState());
      }
      Thread.onSpinWait();
    }
  }

  private static void awaitActiveEntryCount(int expectedCount) {
    long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (CloudMonitoringOpenTelemetryProvider.activeEntryCount() != expectedCount) {
      if (System.nanoTime() > deadlineNanos) {
        throw new AssertionError(
            "Timed out waiting for activeEntryCount="
                + expectedCount
                + ", current: "
                + CloudMonitoringOpenTelemetryProvider.activeEntryCount());
      }
      Thread.onSpinWait();
    }
  }

  private static KeyPair generateRsaKeyPair() throws Exception {
    KeyPairGenerator keyGen = KeyPairGenerator.getInstance("RSA");
    keyGen.initialize(2048);
    return keyGen.generateKeyPair();
  }

  private static String captureServiceInstanceId(MetricExporter exporter) {
    @SuppressWarnings("unchecked")
    ArgumentCaptor<Collection<MetricData>> metricsCaptor =
        ArgumentCaptor.forClass(Collection.class);
    verify(exporter, atLeastOnce()).export(metricsCaptor.capture());
    return metricsCaptor
        .getValue()
        .iterator()
        .next()
        .getResource()
        .getAttribute(AttributeKey.stringKey("service.instance.id"));
  }

  private static UserCredentials createTestUserCredentials(String refreshToken) {
    return UserCredentials.newBuilder()
        .setClientId("test-client-id")
        .setClientSecret("test-client-secret")
        .setRefreshToken(refreshToken)
        .build();
  }

  private static MetricExporter mockExporter() {
    MetricExporter exporter = mock(MetricExporter.class);
    when(exporter.getDefaultAggregation(any())).thenCallRealMethod();
    when(exporter.getMemoryMode()).thenCallRealMethod();
    when(exporter.getAggregationTemporality(any())).thenReturn(AggregationTemporality.CUMULATIVE);
    when(exporter.export(any())).thenReturn(CompletableResultCode.ofSuccess());
    when(exporter.flush()).thenReturn(CompletableResultCode.ofSuccess());
    when(exporter.shutdown()).thenReturn(CompletableResultCode.ofSuccess());
    return exporter;
  }
}
