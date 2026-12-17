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
package com.google.cloud.gcs.analyticscore.common;

import static com.google.common.truth.Truth.assertThat;

import com.google.cloud.gcs.analyticscore.common.telemetry.Metric;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class GcsAnalyticsCoreTelemetryConstantsTest {

  @Test
  void metrics_allValues_haveUniqueNonEmptyNames() {
    List<String> names =
        Arrays.stream(GcsAnalyticsCoreTelemetryConstants.Metric.values())
            .map(GcsAnalyticsCoreTelemetryConstants.Metric::getName)
            .collect(Collectors.toList());

    assertThat(names).containsNoDuplicates();
    for (String name : names) {
      assertThat(name).isNotEmpty();
    }
  }

  private static Stream<Arguments> directoryOperationMetrics() {
    return Stream.of(
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Metric.GET_FILE_INFO_DURATION,
            "gcs.analytics-core.client.get.file.info.duration"),
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Metric.GET_FILE_INFO_OBJECT_DURATION,
            "gcs.analytics-core.client.get.file.info.object.duration"),
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Metric.LIST_FILE_INFO_DURATION,
            "gcs.analytics-core.client.list.file.info.duration"),
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Metric.MKDIRS_DURATION,
            "gcs.analytics-core.client.mkdirs.duration"),
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Metric.DELETE_DURATION,
            "gcs.analytics-core.client.delete.duration"),
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Metric.RENAME_DURATION,
            "gcs.analytics-core.client.rename.duration"),
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Metric.RENAME_FOLDER_DURATION,
            "gcs.analytics-core.client.rename.folder.duration"),
        Arguments.of(
            GcsAnalyticsCoreTelemetryConstants.Metric.DELETE_FOLDER_RECURSIVE_DURATION,
            "gcs.analytics-core.client.delete.folder.recursive.duration"));
  }

  @ParameterizedTest
  @MethodSource("directoryOperationMetrics")
  void directoryOperationMetrics_haveExpectedNamesAndDurationType(
      GcsAnalyticsCoreTelemetryConstants.Metric metric, String expectedName) {
    assertThat(metric.getName()).isEqualTo(expectedName);
    assertThat(metric.getType()).isEqualTo(Metric.MetricType.DURATION);
  }

  @Test
  void directoryOperations_exist() {
    assertThat(GcsAnalyticsCoreTelemetryConstants.Operation.values())
        .asList()
        .containsAtLeast(
            GcsAnalyticsCoreTelemetryConstants.Operation.GET_FILE_INFO,
            GcsAnalyticsCoreTelemetryConstants.Operation.GET_FILE_INFO_OBJECT,
            GcsAnalyticsCoreTelemetryConstants.Operation.LIST_FILE_INFO,
            GcsAnalyticsCoreTelemetryConstants.Operation.MKDIRS,
            GcsAnalyticsCoreTelemetryConstants.Operation.DELETE,
            GcsAnalyticsCoreTelemetryConstants.Operation.RENAME,
            GcsAnalyticsCoreTelemetryConstants.Operation.RENAME_FOLDER,
            GcsAnalyticsCoreTelemetryConstants.Operation.DELETE_FOLDER_RECURSIVE);
  }
}
