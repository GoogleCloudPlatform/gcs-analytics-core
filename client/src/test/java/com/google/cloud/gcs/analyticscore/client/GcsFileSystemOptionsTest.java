/*
 * Copyright 2025 Google LLC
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

package com.google.cloud.gcs.analyticscore.client;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.common.collect.ImmutableMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

class GcsFileSystemOptionsTest {

  private static final String MARKER_FILE_PATTERN_KEY = "fs.gs.analytics-core.marker.file.pattern";

  private static final long KB = 1024L;
  private static final long MB = 1024L * KB;
  private static final String TEST_CSEK = "MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=";

  @Test
  void createFromOptions_withValidProperties_shouldCreateCorrectOptions() {
    ImmutableMap<String, String> properties =
        ImmutableMap.of(
            "fs.gs.project-id", "test-project",
            "fs.gs.client.protocol", "GRPC",
            "fs.gs.analytics-core.read.thread.count", "32",
            "fs.gs.analytics-core.hierarchical.namespace.enable", "true",
            "fs.gs.analytics-core.create.items.conflict.check.enable", "false");

    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(properties, "fs.gs.");

    assertThat(options.getGcsClientOptions().getProjectId().get()).isEqualTo("test-project");
    assertThat(options.getGcsClientOptions().getProtocol())
        .isEqualTo(GcsClientOptions.Protocol.GRPC);
    assertThat(options.getReadThreadCount()).isEqualTo(32);
    assertThat(options.isHnsApiEnabled()).isTrue();
    assertThat(options.isCreateItemsConflictCheckEnabled()).isFalse();
  }

  @Test
  void createFromOptions_cacheProperties_createsCorrectOptions() {
    ImmutableMap<String, String> properties =
        ImmutableMap.of(
            "fs.gs.analytics-core.footer.cache.enabled",
            "false",
            "fs.gs.analytics-core.footer.cache.max-size-bytes",
            String.valueOf(500 * MB),
            "fs.gs.analytics-core.small-file.cache.enabled",
            "true",
            "fs.gs.analytics-core.small-file.cache.max-size-bytes",
            String.valueOf(200 * MB));

    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(properties, "fs.gs.");

    GcsCacheOptions cacheOptions = options.getGcsCacheOptions();
    assertThat(cacheOptions.isFooterCacheEnabled()).isFalse();
    assertThat(cacheOptions.getFooterCacheMaxSizeBytes()).isEqualTo(500 * MB);
    assertThat(cacheOptions.isSmallObjectCacheEnabled()).isTrue();
    assertThat(cacheOptions.getSmallObjectCacheMaxSizeBytes()).isEqualTo(200 * MB);
  }

  @Test
  void createFromOptions_withDefaultProperties_shouldCreateCorrectOptions() {
    ImmutableMap<String, String> properties = ImmutableMap.of();

    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(properties, "fs.gs.");

    assertThat(options.getGcsClientOptions().getProjectId().isEmpty()).isTrue();
    assertThat(options.getGcsClientOptions().getProtocol())
        .isEqualTo(GcsClientOptions.Protocol.HTTP);
    assertThat(options.getReadThreadCount()).isEqualTo(16);
    assertThat(options.isHnsApiEnabled()).isTrue();
    assertThat(options.isCreateItemsConflictCheckEnabled()).isTrue();
    assertThat(options.isAutoRepairImplicitDirectoriesEnabled()).isTrue();
    assertThat(options.isBucketDeleteEnabled()).isFalse();
    assertThat(options.isHnsRecursiveDeleteEnabled()).isTrue();
    assertThat(options.getMarkerFilePattern()).isEmpty();

    GcsCacheOptions cacheOptions = options.getGcsCacheOptions();
    assertThat(cacheOptions.isFooterCacheEnabled()).isFalse();
    assertThat(cacheOptions.getFooterCacheMaxSizeBytes()).isEqualTo(100 * MB);
    assertThat(cacheOptions.isSmallObjectCacheEnabled()).isFalse();
    assertThat(cacheOptions.getSmallObjectCacheMaxSizeBytes()).isEqualTo(200 * MB);
    assertThat(options.getGcsPrefetchOptions()).isEqualTo(GcsPrefetchOptions.builder().build());
  }

  @Test
  void createFromOptions_prefetchProperties_createsCorrectOptions() {
    ImmutableMap<String, String> properties =
        ImmutableMap.of(
            "fs.gs.analytics-core.prefetch.enabled",
            "true",
            "fs.gs.analytics-core.prefetch.buffer.cache.max-size-bytes",
            String.valueOf(64 * MB),
            "fs.gs.analytics-core.prefetch.buffer.cache.ttl-seconds",
            "30");

    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(properties, "fs.gs.");

    assertThat(options.getGcsPrefetchOptions())
        .isEqualTo(
            GcsPrefetchOptions.builder()
                .setEnabled(true)
                .setBufferCacheMaxSizeBytes(64 * MB)
                .setBufferCacheTtlSeconds(30)
                .build());
  }

  @Test
  void build_prefetchEnabledWithZeroFooterCacheSize_throwsIllegalArgumentException() {
    GcsFileSystemOptions.Builder builder =
        GcsFileSystemOptions.builder()
            .setGcsCacheOptions(
                GcsCacheOptions.builder()
                    .setFooterCacheEnabled(false)
                    .setFooterCacheMaxSizeBytes(0)
                    .build())
            .setGcsPrefetchOptions(GcsPrefetchOptions.builder().setEnabled(true).build());

    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, builder::build);

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("footerCacheMaxSizeBytes must be positive when prefetch is enabled");
  }

  @Test
  void build_prefetchEnabledWithFooterPrefetchDisabled_throwsIllegalArgumentException() {
    GcsFileSystemOptions.Builder builder =
        GcsFileSystemOptions.builder()
            .setGcsClientOptions(
                GcsClientOptions.builder()
                    .setGcsReadOptions(
                        GcsReadOptions.builder().setFooterPrefetchEnabled(false).build())
                    .build())
            .setGcsPrefetchOptions(GcsPrefetchOptions.builder().setEnabled(true).build());

    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, builder::build);

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("footerPrefetchEnabled must be true when prefetch is enabled");
  }

  @Test
  void build_prefetchEnabledWithNonPositiveSmallFileFooterPrefetchSize_throwsIllegalArgument() {
    GcsFileSystemOptions.Builder builder =
        GcsFileSystemOptions.builder()
            .setGcsClientOptions(
                GcsClientOptions.builder()
                    .setGcsReadOptions(
                        GcsReadOptions.builder().setFooterPrefetchSizeSmallFile(0).build())
                    .build())
            .setGcsPrefetchOptions(GcsPrefetchOptions.builder().setEnabled(true).build());

    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, builder::build);

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("footerPrefetchSizeSmallFile must be positive when prefetch is enabled");
  }

  @Test
  void build_prefetchEnabledWithNonPositiveLargeFileFooterPrefetchSize_throwsIllegalArgument() {
    GcsFileSystemOptions.Builder builder =
        GcsFileSystemOptions.builder()
            .setGcsClientOptions(
                GcsClientOptions.builder()
                    .setGcsReadOptions(
                        GcsReadOptions.builder().setFooterPrefetchSizeLargeFile(0).build())
                    .build())
            .setGcsPrefetchOptions(GcsPrefetchOptions.builder().setEnabled(true).build());

    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, builder::build);

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("footerPrefetchSizeLargeFile must be positive when prefetch is enabled");
  }

  @Test
  void build_prefetchDisabledWithFooterPrefetchDisabledAndZeroSizes_succeeds() {
    GcsFileSystemOptions options =
        GcsFileSystemOptions.builder()
            .setGcsCacheOptions(
                GcsCacheOptions.builder()
                    .setFooterCacheEnabled(false)
                    .setFooterCacheMaxSizeBytes(0)
                    .build())
            .setGcsClientOptions(
                GcsClientOptions.builder()
                    .setGcsReadOptions(
                        GcsReadOptions.builder()
                            .setFooterPrefetchEnabled(false)
                            .setFooterPrefetchSizeSmallFile(0)
                            .setFooterPrefetchSizeLargeFile(0)
                            .build())
                    .build())
            .setGcsPrefetchOptions(GcsPrefetchOptions.builder().setEnabled(false).build())
            .build();

    assertThat(options.getGcsPrefetchOptions().isEnabled()).isFalse();
  }

  @Test
  void createFromOptions_withBidiProtocol_shouldParseCorrectly() {
    ImmutableMap<String, String> properties = ImmutableMap.of("fs.gs.client.protocol", "BIDI");

    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(properties, "fs.gs.");

    assertThat(options.getGcsClientOptions().getProtocol())
        .isEqualTo(GcsClientOptions.Protocol.BIDI);
  }

  @Test
  void createFromOptions_withMetadataLookupParallelEnabledFalse_createsCorrectOptions() {
    ImmutableMap<String, String> properties =
        ImmutableMap.of("fs.gs.analytics-core.metadata.lookup.parallel.enable", "false");

    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(properties, "fs.gs.");

    assertThat(options.isMetadataLookupParallelEnabled()).isFalse();
  }

  @Test
  @SuppressWarnings("deprecation")
  void createFromOptions_withClientType_setsClientType() {
    ImmutableMap<String, String> properties = ImmutableMap.of("fs.gs.client.type", "GRPC_CLIENT");

    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(properties, "fs.gs.");

    assertThat(options.getClientType()).isEqualTo(GcsFileSystemOptions.ClientType.GRPC_CLIENT);
  }

  @ParameterizedTest
  @ValueSource(strings = {"INVALID_CLIENT", "grpc_client", "GRPC-CLIENT"})
  void createFromOptions_withInvalidClientType_throwsIllegalArgumentException(
      String invalidClientType) {
    ImmutableMap<String, String> properties =
        ImmutableMap.of("fs.gs.client.type", invalidClientType);

    assertThrows(
        IllegalArgumentException.class,
        () -> GcsFileSystemOptions.createFromOptions(properties, "fs.gs."));
  }

  @Test
  void createFromOptions_readThreadCountOverflowsInt_throwsIllegalArgumentException() {
    ImmutableMap<String, String> properties =
        ImmutableMap.of("fs.gs.analytics-core.read.thread.count", "2147483648");

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> GcsFileSystemOptions.createFromOptions(properties, "fs.gs."));

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo(
            "fs.gs.analytics-core.read.thread.count=2147483648 cannot be greater than"
                + " Integer.MAX_VALUE (2147483647)");
  }

  @Test
  @SuppressWarnings("deprecation")
  void createFromOptions_withBlankAndNullValues_retainsDefaults() {
    // Arrange
    Map<String, String> properties = new HashMap<>();
    properties.put("fs.gs.analytics-core.read.thread.count", "   ");
    properties.put("fs.gs.client.type", "");
    properties.put("fs.gs.analytics-core.hierarchical.namespace.enable", null);
    properties.put("fs.gs.analytics-core.metadata.lookup.parallel.enable", "  ");
    properties.put("fs.gs.analytics-core.create.items.conflict.check.enable", "");
    properties.put("fs.gs.analytics-core.implicit.dir.repair.enable", "  ");
    properties.put("fs.gs.analytics-core.bucket.delete.enable", null);
    properties.put("fs.gs.analytics-core.hierarchical.namespace.recursive-delete.enable", "");

    // Act
    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(properties, "fs.gs.");

    // Assert
    assertThat(options.getReadThreadCount()).isEqualTo(16);
    assertThat(options.getClientType()).isEqualTo(GcsFileSystemOptions.ClientType.HTTP_CLIENT);
    assertThat(options.isHnsApiEnabled()).isTrue();
    assertThat(options.isMetadataLookupParallelEnabled()).isTrue();
    assertThat(options.isCreateItemsConflictCheckEnabled()).isTrue();
    assertThat(options.isAutoRepairImplicitDirectoriesEnabled()).isTrue();
    assertThat(options.isBucketDeleteEnabled()).isFalse();
    assertThat(options.isHnsRecursiveDeleteEnabled()).isTrue();
  }

  @Test
  void createFromOptions_withDeleteOptionsSet_parsesExplicitValues() {
    ImmutableMap<String, String> properties =
        ImmutableMap.of(
            "fs.gs.analytics-core.implicit.dir.repair.enable", " false ",
            "fs.gs.analytics-core.bucket.delete.enable", " TRUE ",
            "fs.gs.analytics-core.hierarchical.namespace.recursive-delete.enable", " false ");

    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(properties, "fs.gs.");

    assertThat(options.isAutoRepairImplicitDirectoriesEnabled()).isFalse();
    assertThat(options.isBucketDeleteEnabled()).isTrue();
    assertThat(options.isHnsRecursiveDeleteEnabled()).isFalse();
  }

  @Test
  void createFromOptions_withWhitespacePaddedTrueAndThreadCount_parsesTrimmedValues() {
    // Arrange
    ImmutableMap<String, String> properties =
        ImmutableMap.of(
            "fs.gs.analytics-core.read.thread.count", " 32 ",
            "fs.gs.analytics-core.hierarchical.namespace.enable", " true ",
            "fs.gs.analytics-core.metadata.lookup.parallel.enable", " TRUE ",
            "fs.gs.analytics-core.create.items.conflict.check.enable", " true ");

    // Act
    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(properties, "fs.gs.");

    // Assert
    assertThat(options.getReadThreadCount()).isEqualTo(32);
    assertThat(options.isHnsApiEnabled()).isTrue();
    assertThat(options.isMetadataLookupParallelEnabled()).isTrue();
    assertThat(options.isCreateItemsConflictCheckEnabled()).isTrue();
  }

  @Test
  void createFromOptions_withWhitespacePaddedFalseBooleans_disablesFeatures() {
    // Arrange
    ImmutableMap<String, String> properties =
        ImmutableMap.of(
            "fs.gs.analytics-core.hierarchical.namespace.enable", " false ",
            "fs.gs.analytics-core.metadata.lookup.parallel.enable", " FALSE ",
            "fs.gs.analytics-core.create.items.conflict.check.enable", " false ");

    // Act
    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(properties, "fs.gs.");

    // Assert
    assertThat(options.isHnsApiEnabled()).isFalse();
    assertThat(options.isMetadataLookupParallelEnabled()).isFalse();
    assertThat(options.isCreateItemsConflictCheckEnabled()).isFalse();
  }

  @Test
  @SuppressWarnings("deprecation")
  void createFromOptions_withWhitespacePaddedClientType_setsClientType() {
    ImmutableMap<String, String> properties = ImmutableMap.of("fs.gs.client.type", " GRPC_CLIENT ");

    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(properties, "fs.gs.");

    assertThat(options.getClientType()).isEqualTo(GcsFileSystemOptions.ClientType.GRPC_CLIENT);
  }

  @Test
  @SuppressWarnings("deprecation")
  void createFromOptions_withBlankClientType_retainsDefault() {
    // Arrange
    ImmutableMap<String, String> properties = ImmutableMap.of("fs.gs.client.type", "   ");

    // Act
    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(properties, "fs.gs.");

    // Assert
    assertThat(options.getClientType()).isEqualTo(GcsFileSystemOptions.ClientType.HTTP_CLIENT);
  }

  @Test
  void createFromOptions_markerFilePattern_trimsAndAnchorsPattern() {
    GcsFileSystemOptions options =
        GcsFileSystemOptions.createFromOptions(
            ImmutableMap.of(MARKER_FILE_PATTERN_KEY, " _SUCCESS "), "fs.gs.");

    assertThat(options.getMarkerFilePattern().orElseThrow().pattern())
        .isEqualTo("^(?:.+/)?(?:_SUCCESS)$");
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(strings = {"   "})
  void createFromOptions_nullOrBlankMarkerFilePattern_hasNoPattern(String value) {
    Map<String, String> properties = new HashMap<>();
    properties.put(MARKER_FILE_PATTERN_KEY, value);

    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(properties, "fs.gs.");

    assertThat(options.getMarkerFilePattern()).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(strings = {"[unclosed", "_SUCCESS)(_DONE", "(?x)_SUCCESS # comment", "\\Q_SUCCESS"})
  void createFromOptions_invalidMarkerFilePattern_throwsIllegalArgumentExceptionNamingKey(
      String invalidPattern) {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                GcsFileSystemOptions.createFromOptions(
                    ImmutableMap.of(MARKER_FILE_PATTERN_KEY, invalidPattern), "fs.gs."));

    assertThat(e).hasMessageThat().contains(MARKER_FILE_PATTERN_KEY);
    assertThat(e).hasCauseThat().isInstanceOf(PatternSyntaxException.class);
  }

  @ParameterizedTest
  @CsvSource({
    "_SUCCESS, true",
    "sub/dir/_SUCCESS, true",
    "_SUCCESS_extra, false",
    "sub/x_SUCCESS, false"
  })
  void getMarkerFilePattern_fileName_matchesWholeNameAtAnyDepth(
      String relativePath, boolean expectedMatch) {
    Pattern pattern =
        GcsFileSystemOptions.builder()
            .setMarkerFilePattern("_SUCCESS")
            .build()
            .getMarkerFilePattern()
            .orElseThrow();

    assertThat(pattern.matcher(relativePath).matches()).isEqualTo(expectedMatch);
  }

  @Test
  void getMarkerFilePattern_alternation_groupsAlternativesInsideAnchors() {
    GcsFileSystemOptions options =
        GcsFileSystemOptions.builder().setMarkerFilePattern("_SUCCESS|\\.done").build();

    assertThat(options.getMarkerFilePattern().orElseThrow().pattern())
        .isEqualTo("^(?:.+/)?(?:_SUCCESS|\\.done)$");
  }

  @ParameterizedTest
  @CsvSource({"_OK_OK, true", "sub/dir/_OK_OK, true", "_OK_NO, false", "sub/dir/_OK_NO, false"})
  void getMarkerFilePattern_numberedBackreference_preservesUserGroupNumbering(
      String relativePath, boolean expectedMatch) {
    Pattern pattern =
        GcsFileSystemOptions.builder()
            .setMarkerFilePattern("(_[A-Z]+)\\1")
            .build()
            .getMarkerFilePattern()
            .orElseThrow();

    assertThat(pattern.matcher(relativePath).matches()).isEqualTo(expectedMatch);
  }

  @ParameterizedTest
  @CsvSource({
    "a/b/_SUCCESS, true",
    ".done, true",
    "a/b/.done, true",
    "a/b/file.done, false",
    "_SUCCESS.done, false"
  })
  void getMarkerFilePattern_alternation_anchorsEveryAlternative(
      String relativePath, boolean expectedMatch) {
    Pattern pattern =
        GcsFileSystemOptions.builder()
            .setMarkerFilePattern("_SUCCESS|\\.done")
            .build()
            .getMarkerFilePattern()
            .orElseThrow();

    assertThat(pattern.matcher(relativePath).matches()).isEqualTo(expectedMatch);
  }

  @Test
  void getMarkerFilePattern_calledTwice_returnsSameCompiledPattern() {
    GcsFileSystemOptions options =
        GcsFileSystemOptions.builder().setMarkerFilePattern("_SUCCESS").build();

    assertThat(options.getMarkerFilePattern().orElseThrow())
        .isSameInstanceAs(options.getMarkerFilePattern().orElseThrow());
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(strings = {"   "})
  void toBuilder_setMarkerFilePatternToNullOrBlank_clearsPattern(String value) {
    GcsFileSystemOptions options =
        GcsFileSystemOptions.builder().setMarkerFilePattern("_SUCCESS").build();

    GcsFileSystemOptions cleared = options.toBuilder().setMarkerFilePattern(value).build();

    assertThat(cleared.getMarkerFilePattern()).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(strings = {"[unclosed", "_SUCCESS)(_DONE", "(?x)_SUCCESS # comment", "\\Q_SUCCESS"})
  void builder_invalidMarkerFilePattern_throwsPatternSyntaxExceptionOnBuild(String invalidPattern) {
    GcsFileSystemOptions.Builder builder =
        GcsFileSystemOptions.builder().setMarkerFilePattern(invalidPattern);

    assertThrows(PatternSyntaxException.class, builder::build);
  }

  @Test
  void equals_sameMarkerFilePatternFromMapAndPaddedBuilder_areEqual() {
    GcsFileSystemOptions fromMap =
        GcsFileSystemOptions.createFromOptions(
            ImmutableMap.of(MARKER_FILE_PATTERN_KEY, "_SUCCESS"), "fs.gs.");
    GcsFileSystemOptions fromBuilder =
        GcsFileSystemOptions.builder().setMarkerFilePattern("  _SUCCESS  ").build();

    assertThat(fromMap).isEqualTo(fromBuilder);
    assertThat(fromMap.hashCode()).isEqualTo(fromBuilder.hashCode());
    Set<GcsFileSystemOptions> set = new HashSet<>();
    set.add(fromMap);
    assertThat(set).contains(fromBuilder);
  }

  @Test
  void equals_differentMarkerFilePatterns_areNotEqual() {
    GcsFileSystemOptions success =
        GcsFileSystemOptions.builder().setMarkerFilePattern("_SUCCESS").build();
    GcsFileSystemOptions done =
        GcsFileSystemOptions.builder().setMarkerFilePattern("_DONE").build();

    assertThat(success).isNotEqualTo(done);
  }

  @Test
  void signatures_doNotExposeGuavaTypes() {
    GcsFileSystemOptions built = GcsFileSystemOptions.builder().build();
    ApiSignatureTestUtils.assertNoGuavaTypesInSignatures(
        GcsFileSystem.class,
        GcsFileSystemOptions.class,
        GcsFileSystemOptions.Builder.class,
        built.getClass(),
        built.getClass().getSuperclass(),
        GcsFileSystemOptions.builder().getClass());
  }

  @ParameterizedTest
  @ValueSource(strings = {"0", "-1", " -5 ", "-2147483648"})
  void createFromOptions_withNonPositiveReadThreadCount_throwsIllegalArgumentException(
      String readThreadCount) {
    // Arrange
    ImmutableMap<String, String> properties =
        ImmutableMap.of("fs.gs.analytics-core.read.thread.count", readThreadCount);

    // Act
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> GcsFileSystemOptions.createFromOptions(properties, "fs.gs."));

    // Assert
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo(
            "fs.gs.analytics-core.read.thread.count="
                + readThreadCount.trim()
                + " must be positive");
  }

  @ParameterizedTest
  @ValueSource(ints = {0, -1, Integer.MIN_VALUE})
  void build_withNonPositiveReadThreadCount_throwsIllegalArgumentException(int readThreadCount) {
    // Arrange
    GcsFileSystemOptions.Builder builder =
        GcsFileSystemOptions.builder().setReadThreadCount(readThreadCount);

    // Act
    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, builder::build);

    // Assert
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("analytics-core.read.thread.count=" + readThreadCount + " must be positive");
  }

  @Test
  void toBuilder_withNonPositiveReadThreadCount_throwsIllegalArgumentException() {
    // Arrange
    GcsFileSystemOptions.Builder builder =
        GcsFileSystemOptions.builder().build().toBuilder().setReadThreadCount(0);

    // Act
    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, builder::build);

    // Assert
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("analytics-core.read.thread.count=0 must be positive");
  }

  @Test
  void build_withMinimumReadThreadCount_returnsOptions() {
    // Arrange
    GcsFileSystemOptions.Builder builder = GcsFileSystemOptions.builder().setReadThreadCount(1);

    // Act
    GcsFileSystemOptions options = builder.build();

    // Assert
    assertThat(options.getReadThreadCount()).isEqualTo(1);
  }

  @Test
  void createFromOptions_withMinimumReadThreadCount_returnsOptions() {
    // Arrange
    ImmutableMap<String, String> properties =
        ImmutableMap.of("fs.gs.analytics-core.read.thread.count", "1");

    // Act
    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(properties, "fs.gs.");

    // Assert
    assertThat(options.getReadThreadCount()).isEqualTo(1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"fs.gs.decryption-key", "fs.gs.encryption-key"})
  void toString_withCustomerSuppliedKey_doesNotContainKey(String keyProperty) {
    GcsFileSystemOptions options =
        GcsFileSystemOptions.createFromOptions(ImmutableMap.of(keyProperty, TEST_CSEK), "fs.gs.");

    assertThat(options.toString()).doesNotContain(TEST_CSEK);
  }
}
