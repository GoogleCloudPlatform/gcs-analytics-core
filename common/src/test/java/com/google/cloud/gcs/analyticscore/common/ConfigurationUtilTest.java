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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ConfigurationUtilTest {

  @Test
  void safeParseInteger_validString_returnsInteger() {
    int actual = ConfigurationUtil.safeParseInteger("key", "12345");

    assertThat(actual).isEqualTo(12345);
  }

  @Test
  void safeParseInteger_integerMinValue_returnsMinValue() {
    String minValue = String.valueOf(Integer.MIN_VALUE);

    int actual = ConfigurationUtil.safeParseInteger("my.key", minValue);

    assertThat(actual).isEqualTo(Integer.MIN_VALUE);
  }

  @Test
  void safeParseInteger_integerMaxValue_returnsMaxValue() {
    String maxValue = String.valueOf(Integer.MAX_VALUE);

    int actual = ConfigurationUtil.safeParseInteger("my.key", maxValue);

    assertThat(actual).isEqualTo(Integer.MAX_VALUE);
  }

  @Test
  void safeParseInteger_overflowValue_throwsIllegalArgumentException() {
    String overflow = String.valueOf((long) Integer.MAX_VALUE + 1);

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> ConfigurationUtil.safeParseInteger("my.key", overflow));

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("my.key=2147483648 cannot be greater than Integer.MAX_VALUE (2147483647)");
  }

  @Test
  void safeParseInteger_underflowValue_throwsIllegalArgumentException() {
    String underflow = String.valueOf((long) Integer.MIN_VALUE - 1);

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> ConfigurationUtil.safeParseInteger("my.key", underflow));

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("my.key=-2147483649 cannot be less than Integer.MIN_VALUE (-2147483648)");
  }

  @Test
  void safeParseInteger_underflowValue_preservesArithmeticExceptionCause() {
    String underflow = String.valueOf((long) Integer.MIN_VALUE - 1);

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> ConfigurationUtil.safeParseInteger("my.key", underflow));

    assertThat(exception).hasCauseThat().isInstanceOf(ArithmeticException.class);
  }

  @ParameterizedTest
  @ValueSource(strings = {"not-a-number", "99999999999999999999", "-99999999999999999999"})
  void safeParseInteger_unparseableValue_throwsNumberFormatException(String value) {
    assertThrows(
        NumberFormatException.class, () -> ConfigurationUtil.safeParseInteger("my.key", value));
  }

  @Test
  void safeParseInteger_fromMap_returnsInteger() {
    Map<String, String> options = ImmutableMap.of("my.key", "42");

    int actual = ConfigurationUtil.safeParseInteger(options, "my.key");

    assertThat(actual).isEqualTo(42);
  }

  @Test
  void safeParseInteger_nullKey_throwsNullPointerException() {
    NullPointerException exception =
        assertThrows(
            NullPointerException.class,
            () -> ConfigurationUtil.safeParseInteger((String) null, "42"));

    assertThat(exception).hasMessageThat().isEqualTo("key cannot be null");
  }

  @Test
  void safeParseInteger_nullValue_throwsNullPointerException() {
    NullPointerException exception =
        assertThrows(
            NullPointerException.class, () -> ConfigurationUtil.safeParseInteger("my.key", null));

    assertThat(exception).hasMessageThat().isEqualTo("value for key my.key cannot be null");
  }

  @Test
  void safeParseInteger_fromMapNullOptions_throwsNullPointerException() {
    NullPointerException exception =
        assertThrows(
            NullPointerException.class,
            () -> ConfigurationUtil.safeParseInteger((Map<String, String>) null, "my.key"));

    assertThat(exception).hasMessageThat().isEqualTo("options cannot be null");
  }

  @Test
  void safeParseInteger_fromMapNullKey_throwsNullPointerException() {
    Map<String, String> options = Map.of("my.key", "42");

    NullPointerException exception =
        assertThrows(
            NullPointerException.class, () -> ConfigurationUtil.safeParseInteger(options, null));

    assertThat(exception).hasMessageThat().isEqualTo("key cannot be null");
  }

  @Test
  void safeParseInteger_fromMapMissingKey_throwsNullPointerException() {
    Map<String, String> options = ImmutableMap.of();

    NullPointerException exception =
        assertThrows(
            NullPointerException.class,
            () -> ConfigurationUtil.safeParseInteger(options, "missing.key"));

    assertThat(exception).hasMessageThat().isEqualTo("value for key missing.key cannot be null");
  }

  @Test
  void getTrimmedValue_presentNonEmptyValue_returnsTrimmedValue() {
    Map<String, String> options = ImmutableMap.of("my.key", "  value  ");

    Optional<String> actual = ConfigurationUtil.getTrimmedValue(options, "my.key");

    assertThat(actual).hasValue("value");
  }

  @Test
  void getTrimmedValue_missingKey_returnsEmptyOptional() {
    Map<String, String> options = ImmutableMap.of();

    Optional<String> actual = ConfigurationUtil.getTrimmedValue(options, "missing.key");

    assertThat(actual).isEmpty();
  }

  @Test
  void getTrimmedValue_emptyValue_returnsEmptyOptional() {
    Map<String, String> options = ImmutableMap.of("my.key", "");

    Optional<String> actual = ConfigurationUtil.getTrimmedValue(options, "my.key");

    assertThat(actual).isEmpty();
  }

  @Test
  void getTrimmedValue_whitespaceValue_returnsEmptyOptional() {
    Map<String, String> options = ImmutableMap.of("my.key", "   ");

    Optional<String> actual = ConfigurationUtil.getTrimmedValue(options, "my.key");

    assertThat(actual).isEmpty();
  }

  @Test
  void getTrimmedValue_nullOptions_throwsNullPointerException() {
    assertThrows(
        NullPointerException.class, () -> ConfigurationUtil.getTrimmedValue(null, "my.key"));
  }

  @Test
  void getTrimmedValue_nullKey_throwsNullPointerException() {
    Map<String, String> options = ImmutableMap.of();

    assertThrows(
        NullPointerException.class, () -> ConfigurationUtil.getTrimmedValue(options, null));
  }

  @Test
  void trimToOptional_paddedValue_returnsTrimmedValue() {
    Optional<String> actual = ConfigurationUtil.trimToOptional("  value  ");

    assertThat(actual).hasValue("value");
  }

  @Test
  void trimToOptional_whitespaceValue_returnsEmptyOptional() {
    Optional<String> actual = ConfigurationUtil.trimToOptional("   ");

    assertThat(actual).isEmpty();
  }

  @Test
  void trimToOptional_nullValue_returnsEmptyOptional() {
    Optional<String> actual = ConfigurationUtil.trimToOptional(null);

    assertThat(actual).isEmpty();
  }
}
