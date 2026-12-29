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

import com.google.api.gax.retrying.RetrySettings;
import com.google.auto.value.AutoValue;
import com.google.cloud.gcs.analyticscore.common.ConfigurationUtil;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Map;

/**
 * Polling policy for long-running folder renames and recursive deletes on hierarchical namespace
 * buckets. The client randomises each delay up to its current limit. Retries of individual requests
 * are independent of this policy.
 *
 * <p>Durations must be positive whole numbers of milliseconds that fit in a signed 64-bit count of
 * nanoseconds.
 */
@AutoValue
public abstract class GcsFolderPollingOptions {
  // GAX calculates the delay in milliseconds and converts it to nanoseconds before scheduling.
  private static final Duration MAX_DURATION = Duration.ofNanos(Long.MAX_VALUE);

  private static final String INITIAL_DELAY_KEY = "analytics-core.folder-polling.initial-delay-ms";
  private static final String DELAY_MULTIPLIER_KEY =
      "analytics-core.folder-polling.delay-multiplier";
  private static final String MAX_DELAY_KEY = "analytics-core.folder-polling.max-delay-ms";
  private static final String TOTAL_TIMEOUT_KEY = "analytics-core.folder-polling.total-timeout-ms";

  /** Returns the upper bound on the delay before the first poll. */
  public abstract Duration getInitialDelay();

  /** Returns the factor by which the delay limit grows after each poll. */
  public abstract double getDelayMultiplier();

  /** Returns the maximum delay between polls. */
  public abstract Duration getMaxDelay();

  /** Returns the polling time budget. Expiry does not cancel the operation on the server. */
  public abstract Duration getTotalTimeout();

  /** Returns a builder initialised with this policy. */
  public abstract Builder toBuilder();

  /**
   * Returns a builder that polls within 100 ms, increases the delay limit by a factor of 1.5 up to
   * 5 seconds and allows an hour for large folder operations.
   */
  public static Builder builder() {
    return new AutoValue_GcsFolderPollingOptions.Builder()
        .setInitialDelay(Duration.ofMillis(100))
        .setDelayMultiplier(1.5)
        .setMaxDelay(Duration.ofSeconds(5))
        .setTotalTimeout(Duration.ofHours(1));
  }

  static GcsFolderPollingOptions createFromOptions(Map<String, String> options, String prefix) {
    checkNotNull(prefix, "prefix cannot be null");
    Builder builder = builder();
    ConfigurationUtil.getTrimmedValue(options, prefix + INITIAL_DELAY_KEY)
        .map(value -> GcsRetryOptions.parseMillis(prefix + INITIAL_DELAY_KEY, value))
        .ifPresent(builder::setInitialDelay);
    ConfigurationUtil.getTrimmedValue(options, prefix + DELAY_MULTIPLIER_KEY)
        .map(value -> GcsRetryOptions.parseDouble(prefix + DELAY_MULTIPLIER_KEY, value))
        .ifPresent(builder::setDelayMultiplier);
    ConfigurationUtil.getTrimmedValue(options, prefix + MAX_DELAY_KEY)
        .map(value -> GcsRetryOptions.parseMillis(prefix + MAX_DELAY_KEY, value))
        .ifPresent(builder::setMaxDelay);
    ConfigurationUtil.getTrimmedValue(options, prefix + TOTAL_TIMEOUT_KEY)
        .map(value -> GcsRetryOptions.parseMillis(prefix + TOTAL_TIMEOUT_KEY, value))
        .ifPresent(builder::setTotalTimeout);
    return builder.build(prefix);
  }

  RetrySettings toRetrySettings() {
    return RetrySettings.newBuilder()
        .setInitialRetryDelayDuration(getInitialDelay())
        .setRetryDelayMultiplier(getDelayMultiplier())
        .setMaxRetryDelayDuration(getMaxDelay())
        .setTotalTimeoutDuration(getTotalTimeout())
        .build();
  }

  /** Builder for {@link GcsFolderPollingOptions}. */
  @AutoValue.Builder
  public abstract static class Builder {
    /** Sets the initial delay limit in positive whole milliseconds. */
    public abstract Builder setInitialDelay(Duration initialDelay);

    /** Sets the delay multiplier to a finite value of at least 1. */
    public abstract Builder setDelayMultiplier(double delayMultiplier);

    /** Sets the maximum delay in positive whole milliseconds, at least the initial delay. */
    public abstract Builder setMaxDelay(Duration maxDelay);

    /** Sets the polling time budget in positive whole milliseconds. */
    public abstract Builder setTotalTimeout(Duration totalTimeout);

    abstract GcsFolderPollingOptions autoBuild();

    /** Builds the policy, rejecting invalid delays, multipliers and timeouts. */
    public GcsFolderPollingOptions build() {
      return build("");
    }

    private GcsFolderPollingOptions build(String prefix) {
      GcsFolderPollingOptions options = autoBuild();
      checkDuration(prefix + INITIAL_DELAY_KEY, options.getInitialDelay());
      checkDuration(prefix + MAX_DELAY_KEY, options.getMaxDelay());
      checkDuration(prefix + TOTAL_TIMEOUT_KEY, options.getTotalTimeout());
      double multiplier = options.getDelayMultiplier();
      checkArgument(
          Double.isFinite(multiplier) && multiplier >= 1.0,
          "%s=%s must be a finite number of at least 1.0",
          prefix + DELAY_MULTIPLIER_KEY,
          multiplier);
      checkArgument(
          options.getInitialDelay().compareTo(options.getMaxDelay()) <= 0,
          "%s must not exceed %s",
          prefix + INITIAL_DELAY_KEY,
          prefix + MAX_DELAY_KEY);
      return options;
    }

    private static void checkDuration(String key, Duration value) {
      checkArgument(
          !value.isNegative()
              && !value.isZero()
              && value.compareTo(MAX_DURATION) <= 0
              && value.equals(value.truncatedTo(ChronoUnit.MILLIS)),
          "%s=%s must be a whole number of milliseconds between 1 and %s",
          key,
          value,
          MAX_DURATION.toMillis());
    }
  }
}
