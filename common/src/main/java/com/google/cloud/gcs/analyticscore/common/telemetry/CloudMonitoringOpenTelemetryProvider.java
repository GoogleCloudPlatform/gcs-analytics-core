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
import com.google.auth.oauth2.ComputeEngineCredentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ImpersonatedCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.auth.oauth2.UserCredentials;
import com.google.cloud.opentelemetry.metric.GoogleCloudMetricExporter;
import com.google.cloud.opentelemetry.metric.MetricConfiguration;
import com.google.common.annotations.VisibleForTesting;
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
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A provider that programmatically builds an OpenTelemetry SDK explicitly configured with a {@link
 * GoogleCloudMetricExporter}.
 *
 * <p>SDK instances are shared JVM-wide per {@code (projectId, exportInterval, credential identity)}
 * and reference-counted. When an entry is shared, the exporter uses the credentials supplied by the
 * first provider that created the entry. Calling {@link #close()} releases one reference and, when
 * the last active provider closes, synchronously flushes and shuts down the underlying SDK.
 */
public class CloudMonitoringOpenTelemetryProvider implements OpenTelemetryProvider {
  private static final Logger LOG =
      LoggerFactory.getLogger(CloudMonitoringOpenTelemetryProvider.class);

  private static final ConcurrentHashMap<SdkKey, SdkEntry> SDK_ENTRIES = new ConcurrentHashMap<>();

  private final Duration exportInterval;
  private final Optional<String> projectId;
  private final Credentials credentials;
  private final SdkKey sdkKey;
  private final SdkEntry sdkEntry;
  private final AtomicBoolean closed = new AtomicBoolean(false);

  /**
   * Creates a Cloud Monitoring provider that uses the environment's default credentials
   * (Application Default Credentials). Callers with explicit filesystem credentials should prefer
   * {@link #CloudMonitoringOpenTelemetryProvider(OpenTelemetryOptions, Credentials)}.
   *
   * @param openTelemetryOptions OpenTelemetry configuration options.
   */
  public CloudMonitoringOpenTelemetryProvider(OpenTelemetryOptions openTelemetryOptions) {
    this(openTelemetryOptions, /* credentials= */ null, /* allowNullCredentials= */ true);
  }

  /**
   * Creates a Cloud Monitoring provider using the supplied credentials for metric export.
   *
   * <p>Providers with matching {@code (projectId, exportInterval, credential identity)} share a
   * reference-counted OpenTelemetry SDK whose exporter uses the credentials instance from the first
   * provider that created the shared entry.
   *
   * @param openTelemetryOptions OpenTelemetry configuration options.
   * @param credentials Explicit non-null credentials used by the Cloud Monitoring exporter.
   * @throws NullPointerException if {@code openTelemetryOptions} or {@code credentials} is null.
   */
  public CloudMonitoringOpenTelemetryProvider(
      OpenTelemetryOptions openTelemetryOptions, Credentials credentials) {
    this(
        openTelemetryOptions,
        Objects.requireNonNull(credentials, "credentials should not be null"),
        /* allowNullCredentials= */ false);
  }

  private CloudMonitoringOpenTelemetryProvider(
      OpenTelemetryOptions openTelemetryOptions,
      Credentials credentials,
      boolean allowNullCredentials) {
    Objects.requireNonNull(openTelemetryOptions, "openTelemetryOptions should not be null");
    this.exportInterval = Duration.ofSeconds(openTelemetryOptions.getExportIntervalSeconds());
    this.projectId = openTelemetryOptions.getProjectId();
    this.credentials =
        allowNullCredentials
            ? credentials
            : Objects.requireNonNull(credentials, "credentials should not be null");
    this.sdkKey = new SdkKey(this.projectId, this.exportInterval, this.credentials);
    this.sdkEntry =
        SDK_ENTRIES.compute(
            this.sdkKey,
            (key, existing) -> {
              SdkEntry entry = (existing == null || existing.retired) ? new SdkEntry() : existing;
              entry.activeCount++;
              return entry;
            });
  }

  @Override
  public OpenTelemetry getOpenTelemetry() {
    if (closed.get()) {
      throw new IllegalStateException("CloudMonitoringOpenTelemetryProvider is closed");
    }
    OpenTelemetrySdk existingSdk = sdkEntry.sdk;
    if (existingSdk != null) {
      return existingSdk;
    }
    synchronized (sdkEntry.sdkInitLock) {
      if (closed.get() || sdkEntry.retired) {
        throw new IllegalStateException("CloudMonitoringOpenTelemetryProvider is closed");
      }
      if (sdkEntry.sdk == null) {
        sdkEntry.sdk =
            OpenTelemetrySdk.builder()
                .setMeterProvider(
                    getMeterProviderWithCloudMonitoringExporter(
                        exportInterval, sdkEntry.instanceId))
                .build();
      }
      return sdkEntry.sdk;
    }
  }

  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    AtomicBoolean isLastActive = new AtomicBoolean(false);
    SDK_ENTRIES.computeIfPresent(
        sdkKey,
        (key, entry) -> {
          if (entry != sdkEntry) {
            return entry;
          }
          entry.activeCount--;
          if (entry.activeCount <= 0) {
            entry.retired = true;
            isLastActive.set(true);
            return null;
          }
          return entry;
        });

    if (!isLastActive.get()) {
      OpenTelemetrySdk sdkToFlush = sdkEntry.sdk;
      if (sdkToFlush != null) {
        flushSdk(sdkToFlush, /* waitForCompletion= */ false);
      }
      return;
    }

    OpenTelemetrySdk sdkToClose;
    synchronized (sdkEntry.sdkInitLock) {
      sdkToClose = sdkEntry.sdk;
      sdkEntry.sdk = null;
    }
    if (sdkToClose == null) {
      return;
    }

    flushAndCloseSdk(() -> flushSdk(sdkToClose, /* waitForCompletion= */ true), sdkToClose::close);
  }

  @VisibleForTesting
  static void flushAndCloseSdk(Runnable flushAction, Runnable closeAction) {
    Throwable primaryError = null;
    try {
      flushAction.run();
    } catch (Throwable t) {
      primaryError = t;
    } finally {
      try {
        closeAction.run();
      } catch (Throwable closeThrowable) {
        if (primaryError != null) {
          primaryError.addSuppressed(closeThrowable);
        } else {
          primaryError = closeThrowable;
        }
      }
    }
    if (primaryError != null) {
      if (primaryError instanceof Error) {
        throw (Error) primaryError;
      }
      if (primaryError instanceof RuntimeException) {
        throw (RuntimeException) primaryError;
      }
      throw new RuntimeException("Failed to close OpenTelemetrySdk", primaryError);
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

  private SdkMeterProvider getMeterProviderWithCloudMonitoringExporter(
      Duration exportInterval, String instanceId) {
    Resource resource =
        Resource.getDefault().merge(getGcpResource()).merge(getInstanceResource(instanceId));
    SdkMeterProviderBuilder meterProviderBuilder = SdkMeterProvider.builder().setResource(resource);
    MetricExporter cloudExporter = createMetricExporter(getMetricConfiguration());
    PeriodicMetricReader metricReader =
        PeriodicMetricReader.builder(cloudExporter).setInterval(exportInterval).build();

    // Dropping OTEL internal metrics to avoid high cardinality data points.
    meterProviderBuilder.registerView(
        InstrumentSelector.builder().setName("otel.sdk.*").build(),
        View.builder().setAggregation(Aggregation.drop()).build());

    return meterProviderBuilder.registerMetricReader(metricReader).build();
  }

  private Resource getInstanceResource(String instanceId) {
    return Resource.builder()
        .put(AttributeKey.stringKey("service.instance.id"), instanceId)
        .build();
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

  @VisibleForTesting
  static int activeEntryCount() {
    return SDK_ENTRIES.size();
  }

  @VisibleForTesting
  MetricExporter createMetricExporter(MetricConfiguration configuration) {
    return GoogleCloudMetricExporter.createWithConfiguration(configuration);
  }

  @VisibleForTesting
  MetricConfiguration getMetricConfiguration() {
    MetricConfiguration.Builder configBuilder = MetricConfiguration.builder();
    projectId.ifPresent(configBuilder::setProjectId);
    if (credentials != null) {
      configBuilder.setCredentials(credentials);
    }
    return configBuilder.build();
  }

  private static final class SdkKey {
    private final Optional<String> projectId;
    private final Duration exportInterval;
    private final CredentialKey credentialKey;

    SdkKey(Optional<String> projectId, Duration exportInterval, Credentials credentials) {
      this.projectId = projectId;
      this.exportInterval = exportInterval;
      this.credentialKey = CredentialKey.from(credentials);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof SdkKey)) {
        return false;
      }
      SdkKey other = (SdkKey) o;
      return projectId.equals(other.projectId)
          && exportInterval.equals(other.exportInterval)
          && credentialKey.equals(other.credentialKey);
    }

    @Override
    public int hashCode() {
      return Objects.hash(projectId, exportInterval, credentialKey);
    }
  }

  /**
   * Immutable key representing a credential's identity for SDK sharing without storing raw secrets,
   * performing network calls, or depending on mutable access token state.
   */
  private interface CredentialKey {
    CredentialKey NULL_CREDENTIAL = new NullCredentialKey();

    static CredentialKey from(Credentials credentials) {
      if (credentials == null) {
        return NULL_CREDENTIAL;
      }
      if (credentials instanceof ServiceAccountCredentials) {
        ServiceAccountCredentials sa = (ServiceAccountCredentials) credentials;
        if (sa.getClientEmail() == null || sa.getPrivateKeyId() == null) {
          return new IdentityCredentialKey(credentials);
        }
        return new ValueCredentialKey(
            sa.getClass(),
            sa.getClientEmail(),
            sa.getPrivateKeyId(),
            sa.getServiceAccountUser(),
            copyOfSet(sa.getScopes()),
            copyOfSet(sa.getDefaultScopes()),
            sa.getQuotaProjectId(),
            sa.getTokenServerUri(),
            safeUniverseDomain(sa),
            sa.getUseJwtAccessWithScope());
      }
      if (credentials instanceof ComputeEngineCredentials) {
        ComputeEngineCredentials ce = (ComputeEngineCredentials) credentials;
        // Avoid getAccount() and getUniverseDomain() directly because they may query the GCE
        // metadata server.
        return new ValueCredentialKey(
            ce.getClass(),
            copyOfSet(ce.getScopes()),
            ce.getQuotaProjectId(),
            safeUniverseDomain(ce));
      }
      if (credentials instanceof ImpersonatedCredentials) {
        ImpersonatedCredentials imp = (ImpersonatedCredentials) credentials;
        String account = imp.getAccount();
        ImpersonatedCredentials.Builder builder = imp.toBuilder();
        if (account == null || builder == null) {
          return new IdentityCredentialKey(credentials);
        }
        CredentialKey sourceKey = from(imp.getSourceCredentials());
        return new ValueCredentialKey(
            imp.getClass(),
            account,
            copyOfList(builder.getScopes()),
            copyOfList(builder.getDelegates()),
            imp.getQuotaProjectId(),
            safeUniverseDomain(imp),
            sourceKey);
      }
      if (credentials instanceof UserCredentials) {
        UserCredentials uc = (UserCredentials) credentials;
        String refreshToken = uc.getRefreshToken();
        if (refreshToken == null) {
          return new IdentityCredentialKey(credentials);
        }
        UserCredentials.Builder builder = uc.toBuilder();
        URI tokenServerUri = builder != null ? builder.getTokenServerUri() : null;
        return new ValueCredentialKey(
            uc.getClass(),
            uc.getClientId(),
            sha256OrNull(uc.getClientSecret()),
            sha256OrNull(refreshToken),
            uc.getQuotaProjectId(),
            tokenServerUri,
            safeUniverseDomain(uc));
      }
      // ExternalAccountCredentials and unknown credential types fall back to reference identity so
      // distinct federated credential sources or custom suppliers never share an SDK.
      return new IdentityCredentialKey(credentials);
    }

    private static String safeUniverseDomain(GoogleCredentials credentials) {
      if (credentials instanceof ComputeEngineCredentials
          || credentials instanceof ImpersonatedCredentials) {
        GoogleCredentials.Builder builder = credentials.toBuilder();
        return builder != null ? builder.getUniverseDomain() : null;
      }
      try {
        return credentials.getUniverseDomain();
      } catch (IOException e) {
        GoogleCredentials.Builder builder = credentials.toBuilder();
        return builder != null ? builder.getUniverseDomain() : null;
      }
    }

    private static String sha256OrNull(String value) {
      return value == null ? null : sha256Hex(value);
    }

    private static Set<String> copyOfSet(Collection<String> values) {
      return values == null
          ? Collections.emptySet()
          : Collections.unmodifiableSet(new LinkedHashSet<>(values));
    }

    private static List<String> copyOfList(Collection<String> values) {
      return values == null
          ? Collections.emptyList()
          : Collections.unmodifiableList(new ArrayList<>(values));
    }

    private static String sha256Hex(String value) {
      try {
        byte[] digest =
            MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
        StringBuilder hex = new StringBuilder(digest.length * 2);
        for (byte b : digest) {
          hex.append(Character.forDigit((b >>> 4) & 0xF, 16));
          hex.append(Character.forDigit(b & 0xF, 16));
        }
        return hex.toString();
      } catch (Exception e) {
        throw new IllegalStateException("SHA-256 digest unavailable", e);
      }
    }
  }

  private static final class NullCredentialKey implements CredentialKey {
    @Override
    public boolean equals(Object o) {
      return o instanceof NullCredentialKey;
    }

    @Override
    public int hashCode() {
      return 0;
    }
  }

  private static final class ValueCredentialKey implements CredentialKey {
    private final List<Object> parts;
    private final int hashCode;

    ValueCredentialKey(Object... parts) {
      this.parts = Collections.unmodifiableList(Arrays.asList(parts));
      this.hashCode = this.parts.hashCode();
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof ValueCredentialKey)) {
        return false;
      }
      return parts.equals(((ValueCredentialKey) o).parts);
    }

    @Override
    public int hashCode() {
      return hashCode;
    }
  }

  private static final class IdentityCredentialKey implements CredentialKey {
    private final Credentials credentials;

    IdentityCredentialKey(Credentials credentials) {
      this.credentials = credentials;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof IdentityCredentialKey)) {
        return false;
      }
      return credentials == ((IdentityCredentialKey) o).credentials;
    }

    @Override
    public int hashCode() {
      return System.identityHashCode(credentials);
    }
  }

  private static final class SdkEntry {
    private final Object sdkInitLock = new Object();
    private final String instanceId = UUID.randomUUID().toString();
    private int activeCount = 0;
    private volatile boolean retired = false;
    private volatile OpenTelemetrySdk sdk;
  }
}
