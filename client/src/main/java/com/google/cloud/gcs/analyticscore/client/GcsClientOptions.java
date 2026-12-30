/*
 * Copyright 2025 Google LLC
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
package com.google.cloud.gcs.analyticscore.client;

import static com.google.common.base.Preconditions.checkArgument;

import com.google.auto.value.AutoValue;
import com.google.cloud.gcs.analyticscore.common.ConfigurationUtil;
import com.google.cloud.storage.BlobWriteSessionConfig;
import com.google.cloud.storage.BlobWriteSessionConfigs;
import com.google.cloud.storage.ParallelCompositeUploadBlobWriteSessionConfig;
import com.google.common.collect.ImmutableSet;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Configuration options for the GCS client. */
@AutoValue
public abstract class GcsClientOptions {

  private static final Logger LOG = LoggerFactory.getLogger(GcsClientOptions.class);

  private static final int MB = 1024 * 1024;

  private static final String CLIENT_LIB_TOKEN_KEY = "client-lib-token";
  private static final String SERVICE_HOST_KEY = "service.host";
  private static final String UNIVERSE_DOMAIN_KEY = "universe-domain";
  private static final String USER_AGENT_KEY = "user-agent";
  static final String PROJECT_ID_KEY = "project-id";
  private static final String CLIENT_PROTOCOL_KEY = "client.protocol";

  private static final String UPLOAD_CHUNK_SIZE_KEY = "channel.write.chunk-size-bytes";
  private static final String UPLOAD_TYPE_KEY = "channel.write.upload-type";
  private static final String PCU_BUFFER_COUNT_KEY = "channel.write.pcu.buffer.count";
  private static final String PCU_BUFFER_CAPACITY_KEY = "channel.write.pcu.buffer.capacity-bytes";
  private static final String PCU_PART_FILE_CLEANUP_TYPE_KEY =
      "channel.write.pcu.part-file.cleanup-type";
  private static final String PCU_PART_FILE_NAME_PREFIX_KEY =
      "channel.write.pcu.part-file.name-prefix";
  private static final String TEMPORARY_PATHS_KEY = "channel.write.temporary-paths";
  static final String BATCH_THREADS_KEY = "batch.threads";
  static final String MAX_REQUESTS_PER_BATCH_KEY = "max.requests.per.batch";
  static final String BIDI_SESSION_IDLE_TIMEOUT_SECONDS_KEY =
      "analytics-core.read.bidi.session.idle-timeout-seconds";
  static final String BIDI_SESSION_MAX_IDLE_COUNT_KEY =
      "analytics-core.read.bidi.session.max-idle-count";

  // TODO: Benchmark and determine the optimal default batch executor configuration; currently
  // mirrors hadoop-connectors defaults.
  private static final int DEFAULT_BATCH_THREADS = 15;
  static final int MAX_BATCH_THREADS = 1024;
  private static final int DEFAULT_MAX_REQUESTS_PER_BATCH = 15;
  private static final Duration DEFAULT_BIDI_SESSION_IDLE_TIMEOUT = Duration.ofSeconds(60);
  private static final int DEFAULT_BIDI_SESSION_MAX_IDLE_COUNT = 64;

  /** GCS accepts at most 100 calls in one batch request. */
  static final int MAX_REQUESTS_PER_BATCH_LIMIT = 100;

  /**
   * Upload strategies matching the configurations offered by the google-cloud-storage Java client.
   */
  public enum UploadType {
    CHUNK_UPLOAD,
    WRITE_TO_DISK_THEN_UPLOAD,
    JOURNALING,
    PARALLEL_COMPOSITE_UPLOAD
  }

  /** Part file cleanup strategy for parallel composite upload. */
  public enum PartFileCleanupType {
    ALWAYS,
    NEVER,
    ON_SUCCESS
  }

  /**
   * Transport protocol used by the Cloud Storage client.
   *
   * <p>This selects the transport for <em>all</em> operations, and additionally enables bidi reads
   * when set to {@link #BIDI}. It deliberately does <em>not</em> enable appendable (bidi) writes —
   * those are restricted to zonal buckets using the Rapid storage class, so they require the
   * separate {@code channel.write.bidi.enabled} option on {@link GcsWriteOptions}.
   */
  public enum Protocol {
    /** JSON over HTTP. The default. */
    HTTP,
    /** gRPC, without bidi streaming. */
    GRPC,
    /** gRPC with bidi streaming reads. Required for appendable writes. */
    BIDI
  }

  public abstract Optional<String> getProjectId();

  public abstract Optional<String> getClientLibToken();

  public abstract Optional<String> getServiceHost();

  public abstract Optional<String> getUniverseDomain();

  public abstract Optional<String> getUserAgent();

  public abstract Protocol getProtocol();

  /**
   * Returns whether bidi streaming reads are enabled.
   *
   * <p>Note this does <em>not</em> imply appendable writes; see {@link
   * GcsWriteOptions#isBidiWriteEnabled()}.
   */
  boolean isBidiEnabled() {
    return getProtocol() == Protocol.BIDI;
  }

  /** Returns whether the gRPC transport should be used. */
  boolean isGrpcEnabled() {
    return getProtocol() == Protocol.GRPC || getProtocol() == Protocol.BIDI;
  }

  public abstract GcsReadOptions getGcsReadOptions();

  public abstract GcsWriteOptions getGcsWriteOptions();

  /** Returns the retry settings applied to the underlying Cloud Storage client. */
  public abstract GcsRetryOptions getGcsRetryOptions();

  // Upload Session configurations
  public abstract int getUploadChunkSize();

  public abstract UploadType getUploadType();

  public abstract int getPcuBufferCount();

  public abstract int getPcuBufferCapacity();

  public abstract PartFileCleanupType getPcuPartFileCleanupType();

  public abstract String getPcuPartFileNamePrefix();

  public abstract ImmutableSet<String> getTemporaryPaths();

  /**
   * Returns the maximum number of threads used per batch operation (default {@code 15}, valid range
   * {@code [0, 1024]}).
   *
   * <p>When {@code 0}, batch requests run synchronously on the calling thread. Configured via the
   * {@code batch.threads} option key under the embedder prefix (for example {@code
   * fs.gs.batch.threads}); values outside {@code [0, 1024]} are rejected by {@link
   * Builder#build()}.
   */
  public abstract int getBatchThreads();

  /**
   * Returns the maximum number of object deletes sent in one HTTP batch request (default {@code
   * 15}, clamped to GCS's limit of {@code 100}), so that up to {@code batch.threads} times this
   * many deletes are in flight, as in hadoop-connectors. {@code 1} sends every delete in its own
   * request.
   *
   * <p>Applies only when {@link #getProtocol()} is {@link Protocol#HTTP}: gRPC has no batch
   * requests, so each object is deleted with its own request. Configured via the {@code
   * max.requests.per.batch} option key under the embedder prefix (for example {@code
   * fs.gs.max.requests.per.batch}).
   */
  public abstract int getMaxRequestsPerBatch();

  /**
   * Returns how long an idle generation-pinned BiDi {@link
   * com.google.cloud.storage.BlobReadSession} may linger in the client session registry before
   * being closed (default 60 seconds; {@link Duration#ZERO} disables idle retention while keeping
   * live session multiplexing active).
   */
  public abstract Duration getBidiSessionIdleTimeout();

  /**
   * Returns the maximum number of idle BiDi {@link com.google.cloud.storage.BlobReadSession}
   * instances retained by this client (default {@code 64}; {@code 0} disables idle retention).
   */
  public abstract int getBidiSessionMaxIdleCount();

  public abstract Builder toBuilder();

  // TODO: Benchmark and determine the optimal default values for write options.
  public static Builder builder() {
    return new AutoValue_GcsClientOptions.Builder()
        .setProtocol(Protocol.HTTP)
        .setGcsReadOptions(GcsReadOptions.builder().build())
        .setGcsWriteOptions(GcsWriteOptions.builder().build())
        .setGcsRetryOptions(GcsRetryOptions.builder().build())
        .setUploadChunkSize(24 * MB)
        .setUploadType(UploadType.CHUNK_UPLOAD)
        .setPcuBufferCount(1)
        .setPcuBufferCapacity(32 * MB)
        .setPcuPartFileCleanupType(PartFileCleanupType.ALWAYS)
        .setPcuPartFileNamePrefix("")
        .setTemporaryPaths(ImmutableSet.of())
        .setBatchThreads(DEFAULT_BATCH_THREADS)
        .setMaxRequestsPerBatch(DEFAULT_MAX_REQUESTS_PER_BATCH)
        .setBidiSessionIdleTimeout(DEFAULT_BIDI_SESSION_IDLE_TIMEOUT)
        .setBidiSessionMaxIdleCount(DEFAULT_BIDI_SESSION_MAX_IDLE_COUNT);
  }

  public static GcsClientOptions createFromOptions(
      Map<String, String> analyticsCoreOptions, String prefix) {
    GcsClientOptions.Builder optionsBuilder = builder();
    if (analyticsCoreOptions.containsKey(prefix + PROJECT_ID_KEY)) {
      optionsBuilder.setProjectId(analyticsCoreOptions.get(prefix + PROJECT_ID_KEY));
    }
    if (analyticsCoreOptions.containsKey(prefix + CLIENT_LIB_TOKEN_KEY)) {
      optionsBuilder.setClientLibToken(analyticsCoreOptions.get(prefix + CLIENT_LIB_TOKEN_KEY));
    }
    if (analyticsCoreOptions.containsKey(prefix + SERVICE_HOST_KEY)) {
      optionsBuilder.setServiceHost(analyticsCoreOptions.get(prefix + SERVICE_HOST_KEY));
    }
    ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, prefix + UNIVERSE_DOMAIN_KEY)
        .ifPresent(optionsBuilder::setUniverseDomain);
    if (analyticsCoreOptions.containsKey(prefix + USER_AGENT_KEY)) {
      optionsBuilder.setUserAgent(analyticsCoreOptions.get(prefix + USER_AGENT_KEY));
    }

    ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, prefix + CLIENT_PROTOCOL_KEY)
        .map(s -> Protocol.valueOf(s.toUpperCase(Locale.ROOT)))
        .ifPresent(optionsBuilder::setProtocol);

    ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, prefix + UPLOAD_CHUNK_SIZE_KEY)
        .map(val -> ConfigurationUtil.safeParseInteger(prefix + UPLOAD_CHUNK_SIZE_KEY, val))
        .ifPresent(optionsBuilder::setUploadChunkSize);
    ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, prefix + UPLOAD_TYPE_KEY)
        .map(s -> UploadType.valueOf(s.replace('-', '_').toUpperCase(Locale.ROOT)))
        .ifPresent(optionsBuilder::setUploadType);
    ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, prefix + PCU_BUFFER_COUNT_KEY)
        .map(val -> ConfigurationUtil.safeParseInteger(prefix + PCU_BUFFER_COUNT_KEY, val))
        .ifPresent(optionsBuilder::setPcuBufferCount);
    ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, prefix + PCU_BUFFER_CAPACITY_KEY)
        .map(val -> ConfigurationUtil.safeParseInteger(prefix + PCU_BUFFER_CAPACITY_KEY, val))
        .ifPresent(optionsBuilder::setPcuBufferCapacity);
    ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, prefix + PCU_PART_FILE_CLEANUP_TYPE_KEY)
        .map(s -> PartFileCleanupType.valueOf(s.replace('-', '_').toUpperCase(Locale.ROOT)))
        .ifPresent(optionsBuilder::setPcuPartFileCleanupType);
    Optional.ofNullable(analyticsCoreOptions.get(prefix + PCU_PART_FILE_NAME_PREFIX_KEY))
        .ifPresent(optionsBuilder::setPcuPartFileNamePrefix);
    Optional.ofNullable(analyticsCoreOptions.get(prefix + TEMPORARY_PATHS_KEY))
        .filter(pathsStr -> !pathsStr.trim().isEmpty())
        .map(
            pathsStr ->
                Arrays.stream(pathsStr.split(","))
                    .map(String::trim)
                    .filter(s -> !s.isEmpty())
                    .collect(Collectors.toList()))
        .ifPresent(optionsBuilder::setTemporaryPaths);
    ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, prefix + BATCH_THREADS_KEY)
        .map(val -> ConfigurationUtil.safeParseInteger(prefix + BATCH_THREADS_KEY, val))
        .ifPresent(optionsBuilder::setBatchThreads);
    ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, prefix + MAX_REQUESTS_PER_BATCH_KEY)
        .map(val -> ConfigurationUtil.safeParseInteger(prefix + MAX_REQUESTS_PER_BATCH_KEY, val))
        .ifPresent(optionsBuilder::setMaxRequestsPerBatch);
    ConfigurationUtil.getTrimmedValue(
            analyticsCoreOptions, prefix + BIDI_SESSION_IDLE_TIMEOUT_SECONDS_KEY)
        .map(
            val ->
                Duration.ofSeconds(
                    ConfigurationUtil.safeParseInteger(
                        prefix + BIDI_SESSION_IDLE_TIMEOUT_SECONDS_KEY, val)))
        .ifPresent(optionsBuilder::setBidiSessionIdleTimeout);
    ConfigurationUtil.getTrimmedValue(
            analyticsCoreOptions, prefix + BIDI_SESSION_MAX_IDLE_COUNT_KEY)
        .map(
            val ->
                ConfigurationUtil.safeParseInteger(prefix + BIDI_SESSION_MAX_IDLE_COUNT_KEY, val))
        .ifPresent(optionsBuilder::setBidiSessionMaxIdleCount);

    optionsBuilder.setGcsReadOptions(
        GcsReadOptions.createFromOptions(analyticsCoreOptions, prefix));
    optionsBuilder.setGcsWriteOptions(
        GcsWriteOptions.createFromOptions(analyticsCoreOptions, prefix));
    optionsBuilder.setGcsRetryOptions(
        GcsRetryOptions.createFromOptions(analyticsCoreOptions, prefix));

    return optionsBuilder.build();
  }

  /** Builder for {@link GcsClientOptions}. */
  @AutoValue.Builder
  public abstract static class Builder {

    public abstract Builder setProjectId(String projectId);

    public abstract Builder setClientLibToken(String clientLibToken);

    public abstract Builder setServiceHost(String serviceHost);

    public abstract Builder setUniverseDomain(String universeDomain);

    public abstract Builder setUserAgent(String userAgent);

    public abstract Builder setProtocol(Protocol protocol);

    public abstract Builder setGcsReadOptions(GcsReadOptions readOptions);

    public abstract Builder setGcsWriteOptions(GcsWriteOptions writeOptions);

    public abstract Builder setGcsRetryOptions(GcsRetryOptions retryOptions);

    public abstract Builder setUploadChunkSize(int size);

    public abstract Builder setUploadType(UploadType type);

    public abstract Builder setPcuBufferCount(int count);

    public abstract Builder setPcuBufferCapacity(int capacity);

    public abstract Builder setPcuPartFileCleanupType(PartFileCleanupType cleanupType);

    public abstract Builder setPcuPartFileNamePrefix(String prefix);

    public abstract Builder setTemporaryPaths(ImmutableSet<String> paths);

    public Builder setTemporaryPaths(Collection<String> paths) {
      return setTemporaryPaths(ImmutableSet.copyOf(paths));
    }

    /**
     * Sets the maximum number of threads used per batch operation (default {@code 15}).
     *
     * <p>Must be in {@code [0, 1024]} (validated by {@link #build()}); {@code 0} runs batch
     * requests synchronously on the calling thread.
     */
    public abstract Builder setBatchThreads(int batchThreads);

    /**
     * Sets the maximum number of object deletes sent in one HTTP batch request (default {@code
     * 15}). Must be positive; values above {@code 100} are clamped to {@code 100} by {@link
     * #build()}.
     */
    public abstract Builder setMaxRequestsPerBatch(int maxRequestsPerBatch);

    public abstract Builder setBidiSessionIdleTimeout(Duration idleTimeout);

    public abstract Builder setBidiSessionMaxIdleCount(int maxIdleCount);

    abstract GcsClientOptions autoBuild();

    public GcsClientOptions build() {
      GcsClientOptions options = autoBuild();
      checkArgument(
          !options.getGcsWriteOptions().isBidiWriteEnabled()
              || options.getProtocol() == Protocol.BIDI,
          "Appendable writes require %s=BIDI, but was %s",
          CLIENT_PROTOCOL_KEY,
          options.getProtocol());
      checkArgument(
          options.getBatchThreads() >= 0,
          "%s must be non-negative, but was %s",
          BATCH_THREADS_KEY,
          options.getBatchThreads());
      checkArgument(
          options.getBatchThreads() <= MAX_BATCH_THREADS,
          "%s must be at most %s, but was %s",
          BATCH_THREADS_KEY,
          MAX_BATCH_THREADS,
          options.getBatchThreads());
      checkArgument(
          options.getMaxRequestsPerBatch() >= 1,
          "%s must be positive, but was %s",
          MAX_REQUESTS_PER_BATCH_KEY,
          options.getMaxRequestsPerBatch());
      checkArgument(
          !options.getBidiSessionIdleTimeout().isNegative(),
          "%s must be non-negative, but was %s",
          BIDI_SESSION_IDLE_TIMEOUT_SECONDS_KEY,
          options.getBidiSessionIdleTimeout());
      checkArgument(
          options.getBidiSessionMaxIdleCount() >= 0,
          "%s must be non-negative, but was %s",
          BIDI_SESSION_MAX_IDLE_COUNT_KEY,
          options.getBidiSessionMaxIdleCount());
      if (options.getMaxRequestsPerBatch() > MAX_REQUESTS_PER_BATCH_LIMIT) {
        LOG.warn(
            "{} value {} exceeds GCS batch limit {}; clamping to {}",
            MAX_REQUESTS_PER_BATCH_KEY,
            options.getMaxRequestsPerBatch(),
            MAX_REQUESTS_PER_BATCH_LIMIT,
            MAX_REQUESTS_PER_BATCH_LIMIT);
        options =
            options.toBuilder().setMaxRequestsPerBatch(MAX_REQUESTS_PER_BATCH_LIMIT).autoBuild();
      }
      return options;
    }
  }

  public BlobWriteSessionConfig generateSessionConfig() {
    switch (this.getUploadType()) {
      case PARALLEL_COMPOSITE_UPLOAD:
        return getParallelCompositeUploadSessionConfig();
      case WRITE_TO_DISK_THEN_UPLOAD:
        return getWriteToDiskSessionConfig();
      case JOURNALING:
        return getJournalingSessionConfig();
      case CHUNK_UPLOAD:
        return BlobWriteSessionConfigs.getDefault().withChunkSize(this.getUploadChunkSize());
      default:
        return BlobWriteSessionConfigs.getDefault();
    }
  }

  private BlobWriteSessionConfig getParallelCompositeUploadSessionConfig() {
    return BlobWriteSessionConfigs.parallelCompositeUpload()
        .withBufferAllocationStrategy(
            ParallelCompositeUploadBlobWriteSessionConfig.BufferAllocationStrategy.fixedPool(
                this.getPcuBufferCount(), this.getPcuBufferCapacity()))
        .withPartCleanupStrategy(getSdkCleanupStrategy(this.getPcuPartFileCleanupType()))
        .withPartNamingStrategy(
            ParallelCompositeUploadBlobWriteSessionConfig.PartNamingStrategy.prefix(
                this.getPcuPartFileNamePrefix()));
  }

  private BlobWriteSessionConfig getWriteToDiskSessionConfig() {
    try {
      if (!this.getTemporaryPaths().isEmpty()) {
        List<Path> paths = toPaths(this.getTemporaryPaths());
        return BlobWriteSessionConfigs.bufferToDiskThenUpload(paths);
      } else {
        return BlobWriteSessionConfigs.bufferToTempDirThenUpload();
      }
    } catch (IOException e) {
      throw new UncheckedIOException(
          "Failed while initializing configs for " + this.getUploadType(), e);
    }
  }

  private BlobWriteSessionConfig getJournalingSessionConfig() {
    // TODO: Add the isHttpTransport check and support for JOURNALING once gRPC support is added to
    // gcs-analytics-core.
    throw new UnsupportedOperationException(
        "JOURNALING upload type is not supported since it requires gRPC transport.");
  }

  private static List<Path> toPaths(Collection<String> pathStrings) {
    return pathStrings.stream().map(Paths::get).collect(Collectors.toList());
  }

  private static ParallelCompositeUploadBlobWriteSessionConfig.PartCleanupStrategy
      getSdkCleanupStrategy(PartFileCleanupType cleanupType) {
    switch (cleanupType) {
      case NEVER:
        return ParallelCompositeUploadBlobWriteSessionConfig.PartCleanupStrategy.never();
      case ON_SUCCESS:
        return ParallelCompositeUploadBlobWriteSessionConfig.PartCleanupStrategy.onlyOnSuccess();
      case ALWAYS:
      default:
        return ParallelCompositeUploadBlobWriteSessionConfig.PartCleanupStrategy.always();
    }
  }
}
