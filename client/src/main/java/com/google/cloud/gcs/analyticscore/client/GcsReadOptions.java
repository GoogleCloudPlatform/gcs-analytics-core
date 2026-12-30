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
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/** Configuration options for the GCS read options. */
@AutoValue
public abstract class GcsReadOptions {
  private static final String GCS_CHANNEL_READ_CHUNK_SIZE_KEY = "channel.read.chunk-size-bytes";
  private static final String DECRYPTION_KEY_KEY = "decryption-key";
  private static final String FOOTER_PREFETCH_ENABLED_KEY =
      "analytics-core.footer.prefetch.enabled";
  private static final String SMALL_FILE_FOOTER_PREFETCH_SIZE_KEY =
      "analytics-core.small-file.footer.prefetch.size-bytes";
  private static final String SMALL_FILE_CACHE_THRESHOLD_KEY =
      "analytics-core.small-file.cache.threshold-bytes";
  private static final String LARGE_FILE_FOOTER_PREFETCH_SIZE_KEY =
      "analytics-core.large-file.footer.prefetch.size-bytes";
  private static final String USER_PROJECT_KEY = "user-project";
  private static final String BIDI_READ_ENABLED_KEY = "analytics-core.read.bidi.enabled";
  private static final String BIDI_TIMEOUT_SECONDS = "analytics-core.read.bidi.timeout-seconds";
  static final String BIDI_READ_AHEAD_BUFFER_SIZE_KEY =
      "analytics-core.read.bidi.read-ahead-buffer-size-bytes";
  private static final String INPLACE_SEEK_LIMIT_KEY =
      "analytics-core.read.inplace-seek-limit-bytes";
  private static final String FILE_ACCESS_PATTERN_KEY = "analytics-core.read.file-access-pattern";
  private static final String ADAPTIVE_READ_SEQUENTIAL_READ_THRESHOLD_KEY =
      "analytics-core.adaptive-read.sequential-read-threshold";
  private static final String RANDOM_READ_MIN_REQUEST_SIZE_KEY =
      "analytics-core.random-read.min-request-size";

  private static final int KB = 1024;
  private static final int MB = 1024 * KB;

  private static final boolean DEFAULT_FOOTER_PREFETCH_ENABLED = true;

  private static final boolean DEFAULT_BIDI_READ_ENABLED = false;
  private static final int DEFAULT_BIDI_TIMEOUT_SECONDS = 10;
  private static final int DEFAULT_BIDI_READ_AHEAD_BUFFER_SIZE = 256 * KB;

  private static final int DEFAULT_INPLACE_SEEK_LIMIT = 128 * KB;
  private static final int DEFAULT_SMALL_FILE_FOOTER_PREFETCH_SIZE = 50 * KB;
  private static final int DEFAULT_LARGE_FILE_FOOTER_PREFETCH_SIZE = MB;
  private static final int DEFAULT_SMALL_FILE_CACHE_THRESHOLD = MB;
  private static final FileAccessPattern DEFAULT_FILE_ACCESS_PATTERN =
      FileAccessPattern.AUTO_SEQUENTIAL;
  private static final int DEFAULT_ADAPTIVE_READ_SEQUENTIAL_READ_THRESHOLD = 3;
  private static final int DEFAULT_RANDOM_READ_MIN_REQUEST_SIZE = 128 * KB;

  public abstract Optional<Integer> getChunkSize();

  public abstract Optional<String> getDecryptionKey();

  public abstract Optional<String> getUserProjectId();

  public abstract int getFooterPrefetchSizeSmallFile();

  public abstract int getFooterPrefetchSizeLargeFile();

  public abstract boolean isFooterPrefetchEnabled();

  public abstract int getSmallObjectCacheThresholdBytes();

  /**
   * @deprecated Use {@link GcsClientOptions#getProtocol()} instead.
   */
  @Deprecated
  public abstract boolean isBidiReadEnabled();

  public abstract int getBidiTimeout();

  /**
   * Size in bytes of the internal sequential read-ahead buffer used by {@link GcsBidiReadChannel}.
   * {@code 0} disables read-ahead buffering.
   */
  public abstract int getBidiReadAheadBufferSize();

  public abstract GcsVectoredReadOptions getGcsVectoredReadOptions();

  public abstract Builder toBuilder();

  public abstract int getInplaceSeekLimit();

  public abstract FileAccessPattern getFileAccessPattern();

  public abstract int getAdaptiveReadSequentialReadThreshold();

  public abstract int getRandomReadMinRequestSize();

  @SuppressWarnings("deprecation")
  public static Builder builder() {
    return new AutoValue_GcsReadOptions.Builder()
        .setGcsVectoredReadOptions(GcsVectoredReadOptions.builder().build())
        .setFooterPrefetchEnabled(DEFAULT_FOOTER_PREFETCH_ENABLED)
        .setFooterPrefetchSizeSmallFile(DEFAULT_SMALL_FILE_FOOTER_PREFETCH_SIZE)
        .setFooterPrefetchSizeLargeFile(DEFAULT_LARGE_FILE_FOOTER_PREFETCH_SIZE)
        .setSmallObjectCacheThresholdBytes(DEFAULT_SMALL_FILE_CACHE_THRESHOLD)
        .setInplaceSeekLimit(DEFAULT_INPLACE_SEEK_LIMIT)
        .setFileAccessPattern(DEFAULT_FILE_ACCESS_PATTERN)
        .setAdaptiveReadSequentialReadThreshold(DEFAULT_ADAPTIVE_READ_SEQUENTIAL_READ_THRESHOLD)
        .setRandomReadMinRequestSize(DEFAULT_RANDOM_READ_MIN_REQUEST_SIZE)
        .setBidiReadEnabled(DEFAULT_BIDI_READ_ENABLED)
        .setBidiTimeout(DEFAULT_BIDI_TIMEOUT_SECONDS)
        .setBidiReadAheadBufferSize(DEFAULT_BIDI_READ_AHEAD_BUFFER_SIZE);
  }

  @SuppressWarnings("deprecation")
  public static GcsReadOptions createFromOptions(
      Map<String, String> analyticsCoreOptions, String prefix) {
    GcsReadOptions.Builder optionsBuilder = builder();
    String chunkSizeKey = prefix + GCS_CHANNEL_READ_CHUNK_SIZE_KEY;
    Optional<String> chunkSize =
        ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, chunkSizeKey);
    if (chunkSize.isPresent()) {
      optionsBuilder.setChunkSize(
          ConfigurationUtil.safeParseInteger(chunkSizeKey, chunkSize.get()));
    }
    Optional<String> decryptionKey =
        ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, prefix + DECRYPTION_KEY_KEY);
    if (decryptionKey.isPresent()) {
      optionsBuilder.setDecryptionKey(decryptionKey.get());
    }
    Optional<String> userProject =
        ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, prefix + USER_PROJECT_KEY);
    if (userProject.isPresent()) {
      optionsBuilder.setUserProjectId(userProject.get());
    }
    Optional<String> footerPrefetchEnabled =
        ConfigurationUtil.getTrimmedValue(
            analyticsCoreOptions, prefix + FOOTER_PREFETCH_ENABLED_KEY);
    if (footerPrefetchEnabled.isPresent()) {
      optionsBuilder.setFooterPrefetchEnabled(Boolean.parseBoolean(footerPrefetchEnabled.get()));
    }
    String smallFileFooterPrefetchSizeKey = prefix + SMALL_FILE_FOOTER_PREFETCH_SIZE_KEY;
    Optional<String> smallFileFooterPrefetchSize =
        ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, smallFileFooterPrefetchSizeKey);
    if (smallFileFooterPrefetchSize.isPresent()) {
      optionsBuilder.setFooterPrefetchSizeSmallFile(
          ConfigurationUtil.safeParseInteger(
              smallFileFooterPrefetchSizeKey, smallFileFooterPrefetchSize.get()));
    }
    String largeFileFooterPrefetchSizeKey = prefix + LARGE_FILE_FOOTER_PREFETCH_SIZE_KEY;
    Optional<String> largeFileFooterPrefetchSize =
        ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, largeFileFooterPrefetchSizeKey);
    if (largeFileFooterPrefetchSize.isPresent()) {
      optionsBuilder.setFooterPrefetchSizeLargeFile(
          ConfigurationUtil.safeParseInteger(
              largeFileFooterPrefetchSizeKey, largeFileFooterPrefetchSize.get()));
    }
    String smallFileCacheThresholdKey = prefix + SMALL_FILE_CACHE_THRESHOLD_KEY;
    Optional<String> smallFileCacheThreshold =
        ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, smallFileCacheThresholdKey);
    if (smallFileCacheThreshold.isPresent()) {
      optionsBuilder.setSmallObjectCacheThresholdBytes(
          ConfigurationUtil.safeParseInteger(
              smallFileCacheThresholdKey, smallFileCacheThreshold.get()));
    }
    Optional<String> bidiReadEnabled =
        ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, prefix + BIDI_READ_ENABLED_KEY);
    if (bidiReadEnabled.isPresent()) {
      optionsBuilder.setBidiReadEnabled(Boolean.parseBoolean(bidiReadEnabled.get()));
    }
    String bidiTimeoutKey = prefix + BIDI_TIMEOUT_SECONDS;
    Optional<String> bidiTimeout =
        ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, bidiTimeoutKey);
    if (bidiTimeout.isPresent()) {
      optionsBuilder.setBidiTimeout(
          ConfigurationUtil.safeParseInteger(bidiTimeoutKey, bidiTimeout.get()));
    }
    String bidiReadAheadBufferSizeKey = prefix + BIDI_READ_AHEAD_BUFFER_SIZE_KEY;
    Optional<String> bidiReadAheadBufferSize =
        ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, bidiReadAheadBufferSizeKey);
    if (bidiReadAheadBufferSize.isPresent()) {
      optionsBuilder.setBidiReadAheadBufferSize(
          ConfigurationUtil.safeParseInteger(
              bidiReadAheadBufferSizeKey, bidiReadAheadBufferSize.get()));
    }
    String inplaceSeekLimitKey = prefix + INPLACE_SEEK_LIMIT_KEY;
    Optional<String> inplaceSeekLimit =
        ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, inplaceSeekLimitKey);
    if (inplaceSeekLimit.isPresent()) {
      optionsBuilder.setInplaceSeekLimit(
          ConfigurationUtil.safeParseInteger(inplaceSeekLimitKey, inplaceSeekLimit.get()));
    }
    Optional<String> fileAccessPattern =
        ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, prefix + FILE_ACCESS_PATTERN_KEY);
    if (fileAccessPattern.isPresent()) {
      optionsBuilder.setFileAccessPattern(
          FileAccessPattern.valueOf(fileAccessPattern.get().toUpperCase(Locale.ROOT)));
    }
    String adaptiveReadThresholdKey = prefix + ADAPTIVE_READ_SEQUENTIAL_READ_THRESHOLD_KEY;
    Optional<String> adaptiveReadThreshold =
        ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, adaptiveReadThresholdKey);
    if (adaptiveReadThreshold.isPresent()) {
      optionsBuilder.setAdaptiveReadSequentialReadThreshold(
          ConfigurationUtil.safeParseInteger(
              adaptiveReadThresholdKey, adaptiveReadThreshold.get()));
    }
    String randomReadMinRequestSizeKey = prefix + RANDOM_READ_MIN_REQUEST_SIZE_KEY;
    Optional<String> randomReadMinRequestSize =
        ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, randomReadMinRequestSizeKey);
    if (randomReadMinRequestSize.isPresent()) {
      optionsBuilder.setRandomReadMinRequestSize(
          ConfigurationUtil.safeParseInteger(
              randomReadMinRequestSizeKey, randomReadMinRequestSize.get()));
    }

    optionsBuilder.setGcsVectoredReadOptions(
        GcsVectoredReadOptions.createFromOptions(analyticsCoreOptions, prefix));

    return optionsBuilder.build();
  }

  /** Builder for {@link GcsReadOptions}. */
  @AutoValue.Builder
  public abstract static class Builder {

    public abstract Builder setChunkSize(Integer chunkSize);

    public abstract Builder setDecryptionKey(String decryptionKey);

    public abstract Builder setUserProjectId(String userProjectId);

    public abstract Builder setGcsVectoredReadOptions(GcsVectoredReadOptions vectoredReadOptions);

    public abstract Builder setFooterPrefetchEnabled(boolean footerPrefetchEnabled);

    public abstract Builder setFooterPrefetchSizeSmallFile(int footerPrefetchSizeSmallFile);

    public abstract Builder setFooterPrefetchSizeLargeFile(int footerPrefetchSizeLargeFile);

    public abstract Builder setSmallObjectCacheThresholdBytes(int smallObjectCacheThresholdBytes);

    /**
     * @deprecated Use {@link GcsClientOptions.Builder#setProtocol(GcsClientOptions.Protocol)}
     *     instead.
     */
    @Deprecated
    public abstract Builder setBidiReadEnabled(boolean enabled);

    public abstract Builder setBidiTimeout(int bidiTimeout);

    public abstract Builder setBidiReadAheadBufferSize(int bidiReadAheadBufferSize);

    public abstract Builder setInplaceSeekLimit(int inplaceSeekLimit);

    public abstract Builder setFileAccessPattern(FileAccessPattern fileAccessPattern);

    public abstract Builder setAdaptiveReadSequentialReadThreshold(int threshold);

    public abstract Builder setRandomReadMinRequestSize(int minRequestSize);

    abstract GcsReadOptions autoBuild();

    public GcsReadOptions build() {
      GcsReadOptions options = autoBuild();
      checkArgument(
          options.getBidiReadAheadBufferSize() >= 0,
          "%s must be non-negative, but was %s",
          BIDI_READ_AHEAD_BUFFER_SIZE_KEY,
          options.getBidiReadAheadBufferSize());
      return options;
    }
  }
}
