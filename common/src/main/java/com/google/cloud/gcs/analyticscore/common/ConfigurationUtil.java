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

package com.google.cloud.gcs.analyticscore.common;

import static com.google.common.base.Preconditions.checkNotNull;

import java.util.Map;
import java.util.Optional;

/** Utility methods for parsing configuration options. */
public final class ConfigurationUtil {

  private ConfigurationUtil() {}

  /**
   * Parses a string configuration value into an integer, failing if it is outside the {@code int}
   * range.
   *
   * @param key The configuration property key, used in error messages.
   * @param valueStr The string value to parse.
   * @return The parsed integer value.
   * @throws NullPointerException If {@code key} or {@code valueStr} is null.
   * @throws IllegalArgumentException If the value is outside the {@code int} range or is not a
   *     valid integer.
   */
  public static int safeParseInteger(String key, String valueStr) {
    checkNotNull(key, "key cannot be null");
    checkNotNull(valueStr, "value for key %s cannot be null", key);
    long parsed = Long.parseLong(valueStr);
    try {
      return Math.toIntExact(parsed);
    } catch (ArithmeticException e) {
      String message =
          parsed < Integer.MIN_VALUE
              ? String.format(
                  "%s=%s cannot be less than Integer.MIN_VALUE (%d)",
                  key, valueStr, Integer.MIN_VALUE)
              : String.format(
                  "%s=%s cannot be greater than Integer.MAX_VALUE (%d)",
                  key, valueStr, Integer.MAX_VALUE);
      throw new IllegalArgumentException(message, e);
    }
  }

  /**
   * Parses a string configuration value from a map into an integer, failing if it is outside the
   * {@code int} range.
   *
   * @param options The configuration properties map.
   * @param key The configuration property key to read.
   * @return The parsed integer value.
   * @throws NullPointerException If {@code options}, {@code key}, or the value mapped to {@code
   *     key} is null.
   * @throws IllegalArgumentException If the value is outside the {@code int} range or is not a
   *     valid integer.
   */
  public static int safeParseInteger(Map<String, String> options, String key) {
    checkNotNull(options, "options cannot be null");
    checkNotNull(key, "key cannot be null");
    return safeParseInteger(key, options.get(key));
  }

  /**
   * Reads a property from a configuration map, trimming surrounding whitespace and treating blank
   * values as absent.
   *
   * @param options The configuration properties map.
   * @param key The configuration property key to read.
   * @return An {@link Optional} containing the trimmed value, or empty if absent or blank.
   */
  public static Optional<String> getTrimmedValue(Map<String, String> options, String key) {
    checkNotNull(options, "options cannot be null");
    checkNotNull(key, "key cannot be null");
    return trimToOptional(options.get(key));
  }

  /**
   * Trims surrounding whitespace from a value, treating {@code null} and blank values as absent.
   *
   * @param value The value to normalize, or {@code null}.
   * @return An {@link Optional} containing the trimmed value, or empty if null or blank.
   */
  public static Optional<String> trimToOptional(String value) {
    return Optional.ofNullable(value).map(String::trim).filter(trimmed -> !trimmed.isEmpty());
  }
}
