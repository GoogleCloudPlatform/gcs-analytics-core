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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.ComputeEngineCredentials;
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
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import java.io.IOException;
import java.net.URI;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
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
  void
      getOpenTelemetry_withEquivalentUserCredentialsAcrossAccessTokens_sharesSdkAndIsolatesDifferentTokensOrClientIds() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .setExportIntervalSeconds(30)
            .build();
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
    UserCredentials credsDifferentRefresh =
        UserCredentials.newBuilder()
            .setClientId("client-a")
            .setClientSecret("secret-a")
            .setRefreshToken("refresh-token-2")
            .build();
    UserCredentials credsDifferentClient =
        UserCredentials.newBuilder()
            .setClientId("client-b")
            .setClientSecret("secret-a")
            .setRefreshToken("refresh-token-1")
            .build();
    MetricExporter sharedExporter = mockExporter();
    MetricExporter diffRefreshExporter = mockExporter();
    MetricExporter diffClientExporter = mockExporter();
    AtomicInteger exporterIndex = new AtomicInteger();

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(
              invocation -> {
                int idx = exporterIndex.getAndIncrement();
                if (idx == 0) {
                  return sharedExporter;
                }
                return idx == 1 ? diffRefreshExporter : diffClientExporter;
              });

      try (CloudMonitoringOpenTelemetryProvider provider1 =
              new CloudMonitoringOpenTelemetryProvider(options, creds1);
          CloudMonitoringOpenTelemetryProvider provider2 =
              new CloudMonitoringOpenTelemetryProvider(options, creds2);
          CloudMonitoringOpenTelemetryProvider diffRefreshProvider =
              new CloudMonitoringOpenTelemetryProvider(options, credsDifferentRefresh);
          CloudMonitoringOpenTelemetryProvider diffClientProvider =
              new CloudMonitoringOpenTelemetryProvider(options, credsDifferentClient)) {
        OpenTelemetry otel1 = provider1.getOpenTelemetry();
        OpenTelemetry otel2 = provider2.getOpenTelemetry();
        OpenTelemetry otelDiffRefresh = diffRefreshProvider.getOpenTelemetry();
        OpenTelemetry otelDiffClient = diffClientProvider.getOpenTelemetry();

        assertThat(otel1).isSameInstanceAs(otel2);
        assertThat(otelDiffRefresh).isNotSameInstanceAs(otel1);
        assertThat(otelDiffClient).isNotSameInstanceAs(otel1);
        assertThat(otelDiffRefresh).isNotSameInstanceAs(otelDiffClient);
        mockedExporter.verify(
            () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(3));

        provider1.close();
        verify(sharedExporter, never()).shutdown();
        assertThat(provider2.getOpenTelemetry()).isSameInstanceAs(otel1);
      }
      verify(sharedExporter).shutdown();
      verify(diffRefreshExporter).shutdown();
      verify(diffClientExporter).shutdown();
    }
  }

  @Test
  void getOpenTelemetry_withEquivalentFactoryCredentialTypes_sharesOrIsolatesByIdentity() {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .setExportIntervalSeconds(30)
            .build();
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
    ComputeEngineCredentials ce1 = ComputeEngineCredentials.create();
    ComputeEngineCredentials ce2 = ComputeEngineCredentials.create();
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
    OAuth2Credentials custom1 =
        OAuth2Credentials.create(AccessToken.newBuilder().setTokenValue("token-1").build());
    OAuth2Credentials custom2 =
        OAuth2Credentials.create(AccessToken.newBuilder().setTokenValue("token-1").build());

    try (MockedStatic<GoogleCloudMetricExporter> mockedExporter =
        mockStatic(GoogleCloudMetricExporter.class)) {
      mockedExporter
          .when(() -> GoogleCloudMetricExporter.createWithConfiguration(any()))
          .thenAnswer(invocation -> mockExporter());

      try (CloudMonitoringOpenTelemetryProvider ceProvider1 =
              new CloudMonitoringOpenTelemetryProvider(options, ce1);
          CloudMonitoringOpenTelemetryProvider ceProvider2 =
              new CloudMonitoringOpenTelemetryProvider(options, ce2);
          CloudMonitoringOpenTelemetryProvider impProvider1 =
              new CloudMonitoringOpenTelemetryProvider(options, imp1);
          CloudMonitoringOpenTelemetryProvider impProvider2 =
              new CloudMonitoringOpenTelemetryProvider(options, imp2);
          CloudMonitoringOpenTelemetryProvider customProvider1 =
              new CloudMonitoringOpenTelemetryProvider(options, custom1);
          CloudMonitoringOpenTelemetryProvider customProvider2 =
              new CloudMonitoringOpenTelemetryProvider(options, custom2)) {
        assertThat(ceProvider1.getOpenTelemetry()).isSameInstanceAs(ceProvider2.getOpenTelemetry());
        assertThat(impProvider1.getOpenTelemetry())
            .isSameInstanceAs(impProvider2.getOpenTelemetry());
        assertThat(customProvider1.getOpenTelemetry())
            .isNotSameInstanceAs(customProvider2.getOpenTelemetry());
      }
      // 1 for CE, 1 for Impersonated, 2 for distinct OAuth2Credentials.
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(4));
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
  void
      getOpenTelemetry_withServiceAccountCredentials_sharesEquivalentAndIsolatesDelegatedOrNullKeyId()
          throws Exception {
    OpenTelemetryOptions options =
        OpenTelemetryOptions.builder()
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-123")
            .setExportIntervalSeconds(30)
            .build();
    KeyPairGenerator keyGen = KeyPairGenerator.getInstance("RSA");
    keyGen.initialize(2048);
    KeyPair keyPair = keyGen.generateKeyPair();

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
    ServiceAccountCredentials saDifferentDelegatedUser =
        ServiceAccountCredentials.newBuilder()
            .setClientEmail("sa@example.iam.gserviceaccount.com")
            .setPrivateKey(keyPair.getPrivate())
            .setPrivateKeyId("key-1")
            .setServiceAccountUser("bob@example.com")
            .setTokenServerUri(URI.create("https://oauth2.googleapis.com/token"))
            .build();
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

      try (CloudMonitoringOpenTelemetryProvider provider1 =
              new CloudMonitoringOpenTelemetryProvider(options, sa1);
          CloudMonitoringOpenTelemetryProvider provider1Equivalent =
              new CloudMonitoringOpenTelemetryProvider(options, sa1Equivalent);
          CloudMonitoringOpenTelemetryProvider providerDelegated =
              new CloudMonitoringOpenTelemetryProvider(options, saDifferentDelegatedUser);
          CloudMonitoringOpenTelemetryProvider providerNullKeyId1 =
              new CloudMonitoringOpenTelemetryProvider(options, saNullKeyId1);
          CloudMonitoringOpenTelemetryProvider providerNullKeyId2 =
              new CloudMonitoringOpenTelemetryProvider(options, saNullKeyId2)) {
        OpenTelemetry otel1 = provider1.getOpenTelemetry();
        assertThat(provider1Equivalent.getOpenTelemetry()).isSameInstanceAs(otel1);
        assertThat(providerDelegated.getOpenTelemetry()).isNotSameInstanceAs(otel1);
        assertThat(providerNullKeyId1.getOpenTelemetry()).isNotSameInstanceAs(otel1);
        assertThat(providerNullKeyId2.getOpenTelemetry())
            .isNotSameInstanceAs(providerNullKeyId1.getOpenTelemetry());
      }
      mockedExporter.verify(
          () -> GoogleCloudMetricExporter.createWithConfiguration(any()), times(4));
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
