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

package com.google.cloud.gcs.analyticscore.client;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import com.google.auto.value.AutoValue;
import com.google.cloud.gcs.analyticscore.common.ConfigurationUtil;
import java.util.Map;

/**
 * Configuration options for predictive prefetching of Parquet reads.
 *
 * <p>Requires footer prefetching to be enabled with a footer prefetch size large enough to cover
 * the Parquet footer.
 */
@AutoValue
public abstract class GcsPrefetchOptions {

  static final String ENABLED_KEY = "analytics-core.prefetch.enabled";
  static final String BUFFER_CACHE_MAX_SIZE_BYTES_KEY =
      "analytics-core.prefetch.buffer.cache.max-size-bytes";
  static final String BUFFER_CACHE_TTL_SECONDS_KEY =
      "analytics-core.prefetch.buffer.cache.ttl-seconds";

  private static final boolean DEFAULT_ENABLED = false;
  private static final long DEFAULT_BUFFER_CACHE_MAX_SIZE_BYTES = 256L * 1024 * 1024;
  private static final long DEFAULT_BUFFER_CACHE_TTL_SECONDS = 60;

  /** Returns whether predictive prefetching is enabled. */
  public abstract boolean isEnabled();

  /**
   * Returns the approximate maximum total size (in bytes) of on-heap prefetched buffers held per
   * {@link GcsFileSystem} instance, including in-flight downloads.
   *
   * <p>Evicted or cancelled downloads that already started can briefly push heap usage above this
   * limit until they finish. Ranges that do not fit are read directly from GCS.
   */
  public abstract long getBufferCacheMaxSizeBytes();

  /**
   * Returns how long (in seconds) an idle prefetched range is kept before it may be evicted to make
   * room for a new range.
   */
  public abstract long getBufferCacheTtlSeconds();

  /**
   * Returns a builder for {@link GcsPrefetchOptions} with the same property values as this
   * instance.
   */
  public abstract Builder toBuilder();

  /** Returns a new builder for {@link GcsPrefetchOptions} with default values. */
  public static Builder builder() {
    return new AutoValue_GcsPrefetchOptions.Builder()
        .setEnabled(DEFAULT_ENABLED)
        .setBufferCacheMaxSizeBytes(DEFAULT_BUFFER_CACHE_MAX_SIZE_BYTES)
        .setBufferCacheTtlSeconds(DEFAULT_BUFFER_CACHE_TTL_SECONDS);
  }

  /**
   * Creates a {@link GcsPrefetchOptions} instance from a map of configuration options.
   *
   * @throws NullPointerException if {@code analyticsCoreOptions} or {@code prefix} is {@code null}
   */
  public static GcsPrefetchOptions createFromOptions(
      Map<String, String> analyticsCoreOptions, String prefix) {
    checkNotNull(analyticsCoreOptions, "analyticsCoreOptions cannot be null");
    checkNotNull(prefix, "prefix cannot be null");
    GcsPrefetchOptions.Builder optionsBuilder = builder();
    ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, prefix + ENABLED_KEY)
        .map(Boolean::parseBoolean)
        .ifPresent(optionsBuilder::setEnabled);
    ConfigurationUtil.getTrimmedValue(
            analyticsCoreOptions, prefix + BUFFER_CACHE_MAX_SIZE_BYTES_KEY)
        .map(Long::parseLong)
        .ifPresent(optionsBuilder::setBufferCacheMaxSizeBytes);
    ConfigurationUtil.getTrimmedValue(analyticsCoreOptions, prefix + BUFFER_CACHE_TTL_SECONDS_KEY)
        .map(Long::parseLong)
        .ifPresent(optionsBuilder::setBufferCacheTtlSeconds);

    return optionsBuilder.build();
  }

  /** Builder for {@link GcsPrefetchOptions}. */
  @AutoValue.Builder
  public abstract static class Builder {
    /** Sets whether predictive prefetching is enabled. */
    public abstract Builder setEnabled(boolean enabled);

    /**
     * Sets the approximate maximum total size (in bytes) of on-heap prefetched buffers held per
     * {@link GcsFileSystem} instance, including in-flight downloads.
     *
     * <p>Evicted or cancelled downloads that already started can briefly push heap usage above this
     * limit until they finish. Ranges that do not fit are read directly from GCS.
     */
    public abstract Builder setBufferCacheMaxSizeBytes(long bufferCacheMaxSizeBytes);

    /**
     * Sets how long (in seconds) an idle prefetched range is kept before it may be evicted to make
     * room for a new range.
     */
    public abstract Builder setBufferCacheTtlSeconds(long bufferCacheTtlSeconds);

    abstract GcsPrefetchOptions autoBuild();

    /**
     * Builds the {@link GcsPrefetchOptions} instance.
     *
     * @throws IllegalArgumentException if {@code bufferCacheMaxSizeBytes} or {@code
     *     bufferCacheTtlSeconds} is non-positive when {@code enabled} is {@code true}.
     */
    public GcsPrefetchOptions build() {
      GcsPrefetchOptions options = autoBuild();
      if (options.isEnabled()) {
        checkArgument(
            options.getBufferCacheMaxSizeBytes() > 0,
            "bufferCacheMaxSizeBytes must be positive when prefetch is enabled");
        checkArgument(
            options.getBufferCacheTtlSeconds() > 0,
            "bufferCacheTtlSeconds must be positive when prefetch is enabled");
      }
      return options;
    }
  }
}
