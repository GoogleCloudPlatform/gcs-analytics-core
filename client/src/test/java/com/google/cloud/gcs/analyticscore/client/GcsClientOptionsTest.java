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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class GcsClientOptionsTest {

  private static final int MB = 1024 * 1024;

  @Test
  void builder_withDefaultValues_returnsExpectedDefaults() {
    GcsClientOptions options = GcsClientOptions.builder().build();

    assertThat(options.getProjectId().isPresent()).isFalse();
    assertThat(options.getClientLibToken().isPresent()).isFalse();
    assertThat(options.getServiceHost().isPresent()).isFalse();
    assertThat(options.getUniverseDomain()).isEmpty();
    assertThat(options.getUserAgent().isPresent()).isFalse();
    assertThat(options.getProtocol()).isEqualTo(GcsClientOptions.Protocol.HTTP);
    assertThat(options.isBidiEnabled()).isFalse();
    assertThat(options.isGrpcEnabled()).isFalse();
    assertThat(options.getGcsReadOptions()).isNotNull();
    assertThat(options.getGcsWriteOptions()).isNotNull();

    assertThat(options.getUploadChunkSize()).isEqualTo(24 * MB);
    assertThat(options.getUploadType()).isEqualTo(GcsClientOptions.UploadType.CHUNK_UPLOAD);
    assertThat(options.getPcuBufferCount()).isEqualTo(1);
    assertThat(options.getPcuBufferCapacity()).isEqualTo(32 * MB);
    assertThat(options.getPcuPartFileCleanupType())
        .isEqualTo(GcsClientOptions.PartFileCleanupType.ALWAYS);
    assertThat(options.getPcuPartFileNamePrefix()).isEmpty();
    assertThat(options.getTemporaryPaths()).isEmpty();
    assertThat(options.getBatchThreads()).isEqualTo(15);
    assertThat(options.getMaxRequestsPerBatch()).isEqualTo(15);
    assertThat(options.getBidiSessionIdleTimeout()).isEqualTo(Duration.ofSeconds(60));
    assertThat(options.getBidiSessionMaxIdleCount()).isEqualTo(64);
  }

  @Test
  void builder_withCustomValues_setsAllProperties() {
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setProjectId("test-project")
            .setClientLibToken("test-token")
            .setServiceHost("test-host")
            .setUniverseDomain("test-universe.goog")
            .setUserAgent("test-agent")
            .setUploadChunkSize(1024)
            .setUploadType(GcsClientOptions.UploadType.PARALLEL_COMPOSITE_UPLOAD)
            .setPcuBufferCount(4)
            .setPcuBufferCapacity(64 * MB)
            .setPcuPartFileCleanupType(GcsClientOptions.PartFileCleanupType.ON_SUCCESS)
            .setPcuPartFileNamePrefix("temp-prefix-")
            .setTemporaryPaths(ImmutableList.of("/tmp/path1", "/tmp/path2"))
            .setBatchThreads(8)
            .setMaxRequestsPerBatch(30)
            .setBidiSessionIdleTimeout(Duration.ofSeconds(120))
            .setBidiSessionMaxIdleCount(32)
            .build();

    assertThat(options.getProjectId()).hasValue("test-project");
    assertThat(options.getClientLibToken()).hasValue("test-token");
    assertThat(options.getServiceHost()).hasValue("test-host");
    assertThat(options.getUniverseDomain()).hasValue("test-universe.goog");
    assertThat(options.getUserAgent()).hasValue("test-agent");
    assertThat(options.getUploadChunkSize()).isEqualTo(1024);
    assertThat(options.getUploadType())
        .isEqualTo(GcsClientOptions.UploadType.PARALLEL_COMPOSITE_UPLOAD);
    assertThat(options.getPcuBufferCount()).isEqualTo(4);
    assertThat(options.getPcuBufferCapacity()).isEqualTo(64 * MB);
    assertThat(options.getPcuPartFileCleanupType())
        .isEqualTo(GcsClientOptions.PartFileCleanupType.ON_SUCCESS);
    assertThat(options.getPcuPartFileNamePrefix()).isEqualTo("temp-prefix-");
    assertThat(options.getTemporaryPaths()).containsExactly("/tmp/path1", "/tmp/path2").inOrder();
    assertThat(options.getBatchThreads()).isEqualTo(8);
    assertThat(options.getMaxRequestsPerBatch()).isEqualTo(30);
    assertThat(options.getBidiSessionIdleTimeout()).isEqualTo(Duration.ofSeconds(120));
    assertThat(options.getBidiSessionMaxIdleCount()).isEqualTo(32);
  }

  @Test
  void createFromOptions_withValidProperties_parsesCorrectly() {
    Map<String, String> rawOptions =
        ImmutableMap.<String, String>builder()
            .put("gcs.project-id", "test-project")
            .put("gcs.client-lib-token", "test-token")
            .put("gcs.service.host", "test-host")
            .put("gcs.universe-domain", "  test-universe.goog  ")
            .put("gcs.user-agent", "test-agent")
            .put("gcs.channel.write.chunk-size-bytes", "1024")
            .put("gcs.channel.write.upload-type", "parallel_composite_upload")
            .put("gcs.channel.write.pcu.buffer.count", "4")
            .put("gcs.channel.write.pcu.buffer.capacity-bytes", "67108864")
            .put("gcs.channel.write.pcu.part-file.cleanup-type", "on_success")
            .put("gcs.channel.write.pcu.part-file.name-prefix", "temp-prefix-")
            .put("gcs.channel.write.temporary-paths", "/tmp/path1, /tmp/path2")
            .put("gcs.batch.threads", "8")
            .put("gcs.max.requests.per.batch", "30")
            .put("gcs.analytics-core.read.bidi.session.idle-timeout-seconds", "90")
            .put("gcs.analytics-core.read.bidi.session.max-idle-count", "16")
            .build();

    GcsClientOptions options = GcsClientOptions.createFromOptions(rawOptions, "gcs.");

    assertThat(options.getProjectId()).hasValue("test-project");
    assertThat(options.getClientLibToken()).hasValue("test-token");
    assertThat(options.getServiceHost()).hasValue("test-host");
    assertThat(options.getUniverseDomain()).hasValue("test-universe.goog");
    assertThat(options.getUserAgent()).hasValue("test-agent");
    assertThat(options.getUploadChunkSize()).isEqualTo(1024);
    assertThat(options.getUploadType())
        .isEqualTo(GcsClientOptions.UploadType.PARALLEL_COMPOSITE_UPLOAD);
    assertThat(options.getPcuBufferCount()).isEqualTo(4);
    assertThat(options.getPcuBufferCapacity()).isEqualTo(64 * MB);
    assertThat(options.getPcuPartFileCleanupType())
        .isEqualTo(GcsClientOptions.PartFileCleanupType.ON_SUCCESS);
    assertThat(options.getPcuPartFileNamePrefix()).isEqualTo("temp-prefix-");
    assertThat(options.getTemporaryPaths()).containsExactly("/tmp/path1", "/tmp/path2").inOrder();
    assertThat(options.getBatchThreads()).isEqualTo(8);
    assertThat(options.getMaxRequestsPerBatch()).isEqualTo(30);
    assertThat(options.getBidiSessionIdleTimeout()).isEqualTo(Duration.ofSeconds(90));
    assertThat(options.getBidiSessionMaxIdleCount()).isEqualTo(16);
  }

  @Test
  void builder_negativeBidiSessionOptions_throwsIllegalArgumentException() {
    assertThrows(
        IllegalArgumentException.class,
        () -> GcsClientOptions.builder().setBidiSessionIdleTimeout(Duration.ofSeconds(-1)).build());
    assertThrows(
        IllegalArgumentException.class,
        () -> GcsClientOptions.builder().setBidiSessionMaxIdleCount(-1).build());
  }

  @Test
  void builder_zeroBidiSessionOptions_buildsSuccessfully() {
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setBidiSessionIdleTimeout(Duration.ZERO)
            .setBidiSessionMaxIdleCount(0)
            .build();
    assertThat(options.getBidiSessionIdleTimeout()).isEqualTo(Duration.ZERO);
    assertThat(options.getBidiSessionMaxIdleCount()).isEqualTo(0);
  }

  @Test
  void createFromOptions_withWhitespaceAndEmptyPaths_filtersThemOut() {
    Map<String, String> rawOptions =
        ImmutableMap.of("gcs.channel.write.temporary-paths", "  , /tmp/path1 , , /tmp/path2 ");
    GcsClientOptions options = GcsClientOptions.createFromOptions(rawOptions, "gcs.");
    assertThat(options.getTemporaryPaths()).containsExactly("/tmp/path1", "/tmp/path2").inOrder();
  }

  @Test
  void createFromOptions_withHyphenatedEnums_normalizesAndParsesCorrectly() {
    Map<String, String> rawOptions =
        ImmutableMap.<String, String>builder()
            .put("gcs.channel.write.upload-type", "parallel-composite-upload")
            .put("gcs.channel.write.pcu.part-file.cleanup-type", "on-success")
            .build();

    GcsClientOptions options = GcsClientOptions.createFromOptions(rawOptions, "gcs.");

    assertThat(options.getUploadType())
        .isEqualTo(GcsClientOptions.UploadType.PARALLEL_COMPOSITE_UPLOAD);
    assertThat(options.getPcuPartFileCleanupType())
        .isEqualTo(GcsClientOptions.PartFileCleanupType.ON_SUCCESS);
  }

  @Test
  void createFromOptions_withOverflowingUploadChunkSize_throwsIllegalArgumentException() {
    assertOverflowThrows("gcs.channel.write.chunk-size-bytes");
  }

  @Test
  void createFromOptions_withOverflowingPcuBufferCount_throwsIllegalArgumentException() {
    assertOverflowThrows("gcs.channel.write.pcu.buffer.count");
  }

  @Test
  void createFromOptions_withOverflowingPcuBufferCapacity_throwsIllegalArgumentException() {
    assertOverflowThrows("gcs.channel.write.pcu.buffer.capacity-bytes");
  }

  @Test
  void createFromOptions_withOverflowingBatchThreads_throwsIllegalArgumentException() {
    assertOverflowThrows("gcs.batch.threads");
  }

  @Test
  void createFromOptions_withZeroBatchThreads_allowsDirectExecutorMode() {
    GcsClientOptions options =
        GcsClientOptions.createFromOptions(ImmutableMap.of("gcs.batch.threads", "0"), "gcs.");

    assertThat(options.getBatchThreads()).isEqualTo(0);
  }

  @Test
  void createFromOptions_withWhitespaceBatchThreads_parsesCorrectly() {
    GcsClientOptions options =
        GcsClientOptions.createFromOptions(ImmutableMap.of("gcs.batch.threads", "  12  "), "gcs.");

    assertThat(options.getBatchThreads()).isEqualTo(12);
  }

  @Test
  void createFromOptions_withEmptyOrBlankBatchThreads_retainsDefault() {
    GcsClientOptions emptyOptions =
        GcsClientOptions.createFromOptions(ImmutableMap.of("gcs.batch.threads", ""), "gcs.");
    GcsClientOptions blankOptions =
        GcsClientOptions.createFromOptions(ImmutableMap.of("gcs.batch.threads", "   "), "gcs.");

    assertThat(emptyOptions.getBatchThreads()).isEqualTo(15);
    assertThat(blankOptions.getBatchThreads()).isEqualTo(15);
  }

  @Test
  void createFromOptions_withExcessiveBatchThreads_throwsIllegalArgumentException() {
    Map<String, String> rawOptions =
        ImmutableMap.of(
            "gcs.batch.threads", String.valueOf(GcsClientOptions.MAX_BATCH_THREADS + 1));

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> GcsClientOptions.createFromOptions(rawOptions, "gcs."));

    assertThat(exception).hasMessageThat().contains("batch.threads must be at most");
  }

  @Test
  void builder_withZeroBatchThreads_buildsSuccessfully() {
    GcsClientOptions options = GcsClientOptions.builder().setBatchThreads(0).build();

    assertThat(options.getBatchThreads()).isEqualTo(0);
  }

  @Test
  void builder_withMaxBatchThreads_buildsSuccessfully() {
    GcsClientOptions options =
        GcsClientOptions.builder().setBatchThreads(GcsClientOptions.MAX_BATCH_THREADS).build();

    assertThat(options.getBatchThreads()).isEqualTo(GcsClientOptions.MAX_BATCH_THREADS);
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 0})
  void builder_withNonPositiveMaxRequestsPerBatch_throwsIllegalArgumentException(int value) {
    GcsClientOptions.Builder builder = GcsClientOptions.builder().setMaxRequestsPerBatch(value);

    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, builder::build);

    assertThat(exception).hasMessageThat().contains("max.requests.per.batch must be positive");
  }

  @ParameterizedTest
  @ValueSource(ints = {101, 1000})
  void maxRequestsPerBatch_aboveLimit_clampsTo100(int value) {
    assertThat(
            GcsClientOptions.builder()
                .setMaxRequestsPerBatch(value)
                .build()
                .getMaxRequestsPerBatch())
        .isEqualTo(100);
    GcsClientOptions fromConfig =
        GcsClientOptions.createFromOptions(
            ImmutableMap.of("fs.gs.max.requests.per.batch", String.valueOf(value)), "fs.gs.");
    assertThat(fromConfig.getMaxRequestsPerBatch()).isEqualTo(100);
  }

  @Test
  void builder_withNegativeBatchThreads_throwsIllegalArgumentException() {
    GcsClientOptions.Builder builder = GcsClientOptions.builder().setBatchThreads(-1);

    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, builder::build);

    assertThat(exception).hasMessageThat().contains("batch.threads must be non-negative");
  }

  @Test
  void createFromOptions_withNegativeBatchThreads_throwsIllegalArgumentException() {
    Map<String, String> rawOptions = ImmutableMap.of("gcs.batch.threads", "-1");

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> GcsClientOptions.createFromOptions(rawOptions, "gcs."));

    assertThat(exception).hasMessageThat().contains("batch.threads must be non-negative");
  }

  @Test
  void builder_withExcessiveBatchThreads_throwsIllegalArgumentException() {
    GcsClientOptions.Builder builder =
        GcsClientOptions.builder().setBatchThreads(GcsClientOptions.MAX_BATCH_THREADS + 1);

    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, builder::build);

    assertThat(exception).hasMessageThat().contains("batch.threads must be at most");
  }

  @Test
  void createFromOptions_withNonNumericBatchThreads_throwsIllegalArgumentException() {
    Map<String, String> rawOptions = ImmutableMap.of("gcs.batch.threads", "not-a-number");

    assertThrows(
        IllegalArgumentException.class,
        () -> GcsClientOptions.createFromOptions(rawOptions, "gcs."));
  }

  private void assertOverflowThrows(String key) {
    Map<String, String> rawOptions =
        ImmutableMap.of(key, String.valueOf((long) Integer.MAX_VALUE + 1L));
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> GcsClientOptions.createFromOptions(rawOptions, "gcs."));
    assertThat(exception.getMessage()).contains(key);
    assertThat(exception.getMessage()).contains("cannot be greater than Integer.MAX_VALUE");
  }

  @Test
  void createFromOptions_withOnlyWhitespacePaths_doesNotSetPaths() {
    Map<String, String> rawOptions = ImmutableMap.of("gcs.channel.write.temporary-paths", "   ");
    GcsClientOptions options = GcsClientOptions.createFromOptions(rawOptions, "gcs.");
    assertThat(options.getTemporaryPaths()).isEmpty();
  }

  @Test
  void createFromOptions_withProtocol_parsesAllValues() {
    assertThat(protocolFor("HTTP")).isEqualTo(GcsClientOptions.Protocol.HTTP);
    assertThat(protocolFor("GRPC")).isEqualTo(GcsClientOptions.Protocol.GRPC);
    assertThat(protocolFor("BIDI")).isEqualTo(GcsClientOptions.Protocol.BIDI);
  }

  @Test
  void createFromOptions_withMixedCaseAndWhitespaceProtocol_parsesCorrectly() {
    assertThat(protocolFor("  BiDi  ")).isEqualTo(GcsClientOptions.Protocol.BIDI);
  }

  @Test
  void createFromOptions_withGrpcProtocol_enablesGrpcButNotBidi() {
    GcsClientOptions options =
        GcsClientOptions.createFromOptions(ImmutableMap.of("gcs.client.protocol", "GRPC"), "gcs.");

    assertThat(options.isGrpcEnabled()).isTrue();
    assertThat(options.isBidiEnabled()).isFalse();
  }

  @Test
  void createFromOptions_withBidiProtocol_enablesGrpcAndBidi() {
    GcsClientOptions options =
        GcsClientOptions.createFromOptions(ImmutableMap.of("gcs.client.protocol", "BIDI"), "gcs.");

    assertThat(options.isGrpcEnabled()).isTrue();
    assertThat(options.isBidiEnabled()).isTrue();
  }

  @Test
  void createFromOptions_withUnknownProtocol_throwsIllegalArgumentException() {
    Map<String, String> rawOptions = ImmutableMap.of("gcs.client.protocol", "quic");

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> GcsClientOptions.createFromOptions(rawOptions, "gcs."));

    assertThat(exception).hasMessageThat().contains("QUIC");
  }

  @Test
  void createFromOptions_withBidiWriteWithoutBidiProtocol_throwsIllegalArgumentException() {
    Map<String, String> rawOptions = ImmutableMap.of("gcs.channel.write.bidi.enabled", "true");

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> GcsClientOptions.createFromOptions(rawOptions, "gcs."));

    assertThat(exception).hasMessageThat().contains("client.protocol");
  }

  @Test
  void builder_withBidiWriteAndBidiProtocol_buildsSuccessfully() {
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setProtocol(GcsClientOptions.Protocol.BIDI)
            .setGcsWriteOptions(GcsWriteOptions.builder().setBidiWriteEnabled(true).build())
            .build();

    assertThat(options.getGcsWriteOptions().isBidiWriteEnabled()).isTrue();
  }

  @Test
  void builder_withBidiWriteAndGrpcProtocol_throwsIllegalArgumentException() {
    GcsClientOptions.Builder builder =
        GcsClientOptions.builder()
            .setProtocol(GcsClientOptions.Protocol.GRPC)
            .setGcsWriteOptions(GcsWriteOptions.builder().setBidiWriteEnabled(true).build());

    assertThrows(IllegalArgumentException.class, builder::build);
  }

  @Test
  void builder_withDefaultValues_hasNoRetryOverrides() {
    GcsClientOptions options = GcsClientOptions.builder().build();

    assertThat(options.getGcsRetryOptions().hasOverrides()).isFalse();
  }

  @Test
  void createFromOptions_withRetryProperties_populatesRetryOptions() {
    Map<String, String> rawOptions =
        ImmutableMap.of(
            "gcs.analytics-core.retry.max-attempts", "11",
            "gcs.analytics-core.retry.total-timeout-ms", "60000");

    GcsClientOptions options = GcsClientOptions.createFromOptions(rawOptions, "gcs.");

    assertThat(options.getGcsRetryOptions())
        .isEqualTo(
            GcsRetryOptions.builder()
                .setMaxAttempts(11)
                .setTotalTimeout(Duration.ofMinutes(1))
                .build());
  }

  @Test
  void createFromOptions_withWhitespaceAndMixedCaseEnums_parsesCorrectly() {
    Map<String, String> rawOptions =
        ImmutableMap.of(
            "gcs.channel.write.upload-type", "  Parallel-Composite-Upload  ",
            "gcs.channel.write.pcu.part-file.cleanup-type", "\tOn-Success\n");

    GcsClientOptions options = GcsClientOptions.createFromOptions(rawOptions, "gcs.");

    assertThat(options.getUploadType())
        .isEqualTo(GcsClientOptions.UploadType.PARALLEL_COMPOSITE_UPLOAD);
    assertThat(options.getPcuPartFileCleanupType())
        .isEqualTo(GcsClientOptions.PartFileCleanupType.ON_SUCCESS);
  }

  @Test
  void createFromOptions_withUnknownUploadType_throwsIllegalArgumentException() {
    Map<String, String> rawOptions =
        ImmutableMap.of("gcs.channel.write.upload-type", "invalid-upload");

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> GcsClientOptions.createFromOptions(rawOptions, "gcs."));

    assertThat(exception).hasMessageThat().contains("INVALID_UPLOAD");
  }

  @Test
  void createFromOptions_withBlankCleanupType_retainsDefault() {
    Map<String, String> rawOptions =
        ImmutableMap.of("gcs.channel.write.pcu.part-file.cleanup-type", "   ");

    GcsClientOptions options = GcsClientOptions.createFromOptions(rawOptions, "gcs.");

    assertThat(options.getPcuPartFileCleanupType())
        .isEqualTo(GcsClientOptions.PartFileCleanupType.ALWAYS);
  }

  @Test
  void createFromOptions_withBlankUploadType_retainsDefault() {
    Map<String, String> rawOptions = ImmutableMap.of("gcs.channel.write.upload-type", "   ");

    GcsClientOptions options = GcsClientOptions.createFromOptions(rawOptions, "gcs.");

    assertThat(options.getUploadType()).isEqualTo(GcsClientOptions.UploadType.CHUNK_UPLOAD);
  }

  @Test
  @ResourceLock(Resources.LOCALE)
  void createFromOptions_withTurkishDefaultLocale_parsesEnumsCorrectly() {
    Map<String, String> rawOptions =
        ImmutableMap.of(
            "gcs.client.protocol", "bidi",
            "gcs.channel.write.upload-type", "parallel-composite-upload",
            "gcs.channel.write.pcu.part-file.cleanup-type", "on-success");
    Locale previousLocale = Locale.getDefault();
    GcsClientOptions options;
    try {
      Locale.setDefault(new Locale("tr", "TR"));
      options = GcsClientOptions.createFromOptions(rawOptions, "gcs.");
    } finally {
      Locale.setDefault(previousLocale);
    }

    assertThat(options.getProtocol()).isEqualTo(GcsClientOptions.Protocol.BIDI);
    assertThat(options.getUploadType())
        .isEqualTo(GcsClientOptions.UploadType.PARALLEL_COMPOSITE_UPLOAD);
    assertThat(options.getPcuPartFileCleanupType())
        .isEqualTo(GcsClientOptions.PartFileCleanupType.ON_SUCCESS);
  }

  @Test
  void createFromOptions_withWhitespaceNumericWriteOptions_parsesCorrectly() {
    Map<String, String> rawOptions =
        ImmutableMap.of(
            "gcs.channel.write.chunk-size-bytes", "  " + MB + "  ",
            "gcs.channel.write.pcu.buffer.count", "\t4\n",
            "gcs.channel.write.pcu.buffer.capacity-bytes", "  " + (64 * MB) + "  ");

    GcsClientOptions options = GcsClientOptions.createFromOptions(rawOptions, "gcs.");

    assertThat(options.getUploadChunkSize()).isEqualTo(MB);
    assertThat(options.getPcuBufferCount()).isEqualTo(4);
    assertThat(options.getPcuBufferCapacity()).isEqualTo(64 * MB);
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "   "})
  void createFromOptions_withEmptyOrBlankOptions_retainsDefaults(String blankValue) {
    Map<String, String> rawOptions =
        ImmutableMap.<String, String>builder()
            .put("gcs.client.protocol", blankValue)
            .put("gcs.channel.write.chunk-size-bytes", blankValue)
            .put("gcs.channel.write.upload-type", blankValue)
            .put("gcs.channel.write.pcu.buffer.count", blankValue)
            .put("gcs.channel.write.pcu.buffer.capacity-bytes", blankValue)
            .put("gcs.channel.write.pcu.part-file.cleanup-type", blankValue)
            .build();

    GcsClientOptions options = GcsClientOptions.createFromOptions(rawOptions, "gcs.");

    assertThat(options).isEqualTo(GcsClientOptions.builder().build());
  }

  private static GcsClientOptions.Protocol protocolFor(String value) {
    return GcsClientOptions.createFromOptions(ImmutableMap.of("gcs.client.protocol", value), "gcs.")
        .getProtocol();
  }
}
