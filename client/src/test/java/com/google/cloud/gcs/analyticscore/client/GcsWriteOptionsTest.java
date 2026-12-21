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

import com.google.cloud.gcs.analyticscore.common.RedactedString;
import com.google.cloud.storage.Storage.BlobTargetOption;
import com.google.cloud.storage.Storage.BlobWriteOption;
import com.google.common.collect.ImmutableMap;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class GcsWriteOptionsTest {

  private static final String TEST_ENCRYPTION_KEY = "MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=";

  @Test
  void builder_withDefaultValues_returnsExpectedDefaults() {
    GcsWriteOptions options = GcsWriteOptions.builder().build();

    assertThat(options.isChecksumValidationEnabled()).isFalse();
    assertThat(options.isDisableGzipContent()).isTrue();
    assertThat(options.isOverwriteExisting()).isTrue();
    assertThat(options.getKmsKeyName().isPresent()).isFalse();
    assertThat(options.getUserProject().isPresent()).isFalse();
    assertThat(options.getEncryptionKey().isPresent()).isFalse();
    assertThat(options.getContentType()).hasValue("application/octet-stream");
    assertThat(options.getContentEncoding().isPresent()).isFalse();
    assertThat(options.getMetadata()).isEmpty();
    assertThat(options.isBidiWriteEnabled()).isFalse();
    assertThat(options.isBidiFinalizeOnClose()).isFalse();
  }

  @Test
  void builder_withNullMetadata_buildsSuccessfully() {
    GcsWriteOptions options = GcsWriteOptions.builder().setMetadata(null).build();

    assertThat(options.getMetadata()).isEmpty();
  }

  @Test
  void builder_withCustomValues_setsAllProperties() {
    GcsWriteOptions options =
        GcsWriteOptions.builder()
            .setChecksumValidationEnabled(true)
            .setDisableGzipContent(false)
            .setOverwriteExisting(false)
            .setKmsKeyName("kms-key")
            .setUserProject("project-123")
            .setEncryptionKey(RedactedString.create("enc-key"))
            .setContentType("text/plain")
            .setContentEncoding("gzip")
            .setMetadata(ImmutableMap.of("custom-key", new byte[] {1, 2, 3}))
            .setBidiWriteEnabled(true)
            .setBidiFinalizeOnClose(true)
            .build();

    assertThat(options.isChecksumValidationEnabled()).isTrue();
    assertThat(options.isDisableGzipContent()).isFalse();
    assertThat(options.isOverwriteExisting()).isFalse();
    assertThat(options.getKmsKeyName()).hasValue("kms-key");
    assertThat(options.getUserProject()).hasValue("project-123");
    assertThat(options.getEncryptionKey()).hasValue(RedactedString.create("enc-key"));
    assertThat(options.getContentType()).hasValue("text/plain");
    assertThat(options.getContentEncoding()).hasValue("gzip");
    assertThat(options.getMetadata()).containsKey("custom-key");
    assertThat(options.getMetadata().get("custom-key")).isEqualTo(new byte[] {1, 2, 3});
    assertThat(options.isBidiWriteEnabled()).isTrue();
    assertThat(options.isBidiFinalizeOnClose()).isTrue();
  }

  @Test
  void createFromOptions_withValidProperties_parsesCorrectly() {
    Map<String, String> rawOptions =
        ImmutableMap.<String, String>builder()
            .put("gcs.channel.write.checksum-validation.enabled", "true")
            .put("gcs.channel.write.disable-gzip-content", "false")
            .put("gcs.channel.write.overwrite-existing", "false")
            .put("gcs.kms-key-name", "kms-key")
            .put("gcs.user-project", "project-123")
            .put("gcs.encryption-key", "enc-key")
            .put("gcs.channel.write.bidi.enabled", "true")
            .put("gcs.channel.write.bidi.finalize-on-close", "true")
            .build();

    GcsWriteOptions options = GcsWriteOptions.createFromOptions(rawOptions, "gcs.");

    assertThat(options.isChecksumValidationEnabled()).isTrue();
    assertThat(options.isDisableGzipContent()).isFalse();
    assertThat(options.isOverwriteExisting()).isFalse();
    assertThat(options.getKmsKeyName()).hasValue("kms-key");
    assertThat(options.getUserProject()).hasValue("project-123");
    assertThat(options.getEncryptionKey()).hasValue(RedactedString.create("enc-key"));
    assertThat(options.isBidiWriteEnabled()).isTrue();
    assertThat(options.isBidiFinalizeOnClose()).isTrue();
  }

  @Test
  void createFromOptions_withWhitespacePaddedValues_trimsAndParsesCorrectly() {
    Map<String, String> rawOptions =
        ImmutableMap.<String, String>builder()
            .put("gcs.channel.write.checksum-validation.enabled", "  true  ")
            .put("gcs.channel.write.disable-gzip-content", " TRUE\n")
            .put("gcs.channel.write.overwrite-existing", "  true  ")
            .put("gcs.kms-key-name", "  kms-key  ")
            .put("gcs.user-project", "  project-123  ")
            .put("gcs.encryption-key", "  " + TEST_ENCRYPTION_KEY + "\n")
            .put("gcs.channel.write.bidi.enabled", "  true  ")
            .put("gcs.channel.write.bidi.finalize-on-close", " TRUE\n")
            .build();

    GcsWriteOptions options = GcsWriteOptions.createFromOptions(rawOptions, "gcs.");

    assertThat(options.isChecksumValidationEnabled()).isTrue();
    assertThat(options.isDisableGzipContent()).isTrue();
    assertThat(options.isOverwriteExisting()).isTrue();
    assertThat(options.isBidiWriteEnabled()).isTrue();
    assertThat(options.isBidiFinalizeOnClose()).isTrue();
    assertThat(options.getKmsKeyName()).hasValue("kms-key");
    assertThat(options.getUserProject()).hasValue("project-123");
    assertThat(options.getEncryptionKey()).hasValue(RedactedString.create(TEST_ENCRYPTION_KEY));
  }

  @Test
  void createFromOptions_withBlankValues_retainsDefaults() {
    Map<String, String> rawOptions =
        ImmutableMap.<String, String>builder()
            .put("gcs.channel.write.checksum-validation.enabled", "")
            .put("gcs.channel.write.disable-gzip-content", "   ")
            .put("gcs.channel.write.overwrite-existing", "\t\n")
            .put("gcs.kms-key-name", "")
            .put("gcs.user-project", "   ")
            .put("gcs.encryption-key", "\t\n")
            .put("gcs.channel.write.bidi.enabled", "")
            .put("gcs.channel.write.bidi.finalize-on-close", "   ")
            .build();

    GcsWriteOptions options = GcsWriteOptions.createFromOptions(rawOptions, "gcs.");

    assertThat(options.isChecksumValidationEnabled()).isFalse();
    assertThat(options.isDisableGzipContent()).isTrue();
    assertThat(options.isOverwriteExisting()).isTrue();
    assertThat(options.isBidiWriteEnabled()).isFalse();
    assertThat(options.isBidiFinalizeOnClose()).isFalse();
    assertThat(options.getKmsKeyName()).isEmpty();
    assertThat(options.getUserProject()).isEmpty();
    assertThat(options.getEncryptionKey()).isEmpty();
  }

  @Test
  void builder_withContentTypeInMetadata_throwsIllegalArgumentException() {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                GcsWriteOptions.builder()
                    .setMetadata(ImmutableMap.of("Content-Type", new byte[] {}))
                    .build());
    assertThat(exception).hasMessageThat().contains("explicitly via the 'contentType' parameter");
  }

  @Test
  void builder_withContentEncodingInMetadata_throwsIllegalArgumentException() {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                GcsWriteOptions.builder()
                    .setMetadata(ImmutableMap.of("Content-Encoding", new byte[] {}))
                    .build());
    assertThat(exception)
        .hasMessageThat()
        .contains("explicitly via the 'contentEncoding' parameter");
  }

  @Test
  void generateWriteOptions_whenOverwriteExistingIsFalse_addsDoesNotExistOption() {
    GcsWriteOptions options = GcsWriteOptions.builder().setOverwriteExisting(false).build();
    GcsItemId itemId = GcsItemId.builder().setBucketName("bucket").setObjectName("object").build();

    BlobWriteOption[] sdkOptions = options.generateWriteOptions(itemId);

    List<BlobWriteOption> optionList = Arrays.asList(sdkOptions);
    assertThat(optionList).contains(BlobWriteOption.doesNotExist());
  }

  @Test
  void
      generateWriteOptions_whenOverwriteExistingIsFalseWithGeneration_addsDoesNotExistOptionAndIgnoresGeneration() {
    GcsWriteOptions options = GcsWriteOptions.builder().setOverwriteExisting(false).build();
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName("bucket")
            .setObjectName("object")
            .setContentGeneration(12345L)
            .build();

    BlobWriteOption[] sdkOptions = options.generateWriteOptions(itemId);

    List<BlobWriteOption> optionList = Arrays.asList(sdkOptions);
    assertThat(optionList).contains(BlobWriteOption.doesNotExist());
    assertThat(optionList).doesNotContain(BlobWriteOption.generationMatch(12345L));
  }

  @Test
  void generateWriteOptions_whenOverwriteExistingIsTrueWithGeneration_addsGenerationMatchOption() {
    GcsWriteOptions options = GcsWriteOptions.builder().setOverwriteExisting(true).build();
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName("bucket")
            .setObjectName("object")
            .setContentGeneration(12345L)
            .build();

    BlobWriteOption[] sdkOptions = options.generateWriteOptions(itemId);

    List<BlobWriteOption> optionList = Arrays.asList(sdkOptions);
    assertThat(optionList).contains(BlobWriteOption.generationMatch(12345L));
    assertThat(optionList).doesNotContain(BlobWriteOption.doesNotExist());
  }

  @Test
  void generateWriteOptions_withEncryptionKey_passesKeyToStorageOption() {
    GcsWriteOptions options =
        GcsWriteOptions.builder()
            .setEncryptionKey(RedactedString.create(TEST_ENCRYPTION_KEY))
            .build();
    GcsItemId itemId = GcsItemId.builder().setBucketName("bucket").setObjectName("object").build();

    BlobWriteOption[] sdkOptions = options.generateWriteOptions(itemId);

    assertThat(Arrays.asList(sdkOptions))
        .contains(BlobWriteOption.encryptionKey(TEST_ENCRYPTION_KEY));
  }

  @Test
  void generateTargetOptions_whenOverwriteExistingIsFalse_addsDoesNotExistOption() {
    GcsWriteOptions options = GcsWriteOptions.builder().setOverwriteExisting(false).build();
    GcsItemId itemId = GcsItemId.builder().setBucketName("bucket").setObjectName("object").build();

    BlobTargetOption[] sdkOptions = options.generateTargetOptions(itemId);

    List<BlobTargetOption> optionList = Arrays.asList(sdkOptions);
    assertThat(optionList).contains(BlobTargetOption.doesNotExist());
  }

  @Test
  void
      generateTargetOptions_whenOverwriteExistingIsFalseWithGeneration_addsDoesNotExistOptionAndIgnoresGeneration() {
    GcsWriteOptions options = GcsWriteOptions.builder().setOverwriteExisting(false).build();
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName("bucket")
            .setObjectName("object")
            .setContentGeneration(12345L)
            .build();

    BlobTargetOption[] sdkOptions = options.generateTargetOptions(itemId);

    List<BlobTargetOption> optionList = Arrays.asList(sdkOptions);
    assertThat(optionList).contains(BlobTargetOption.doesNotExist());
    assertThat(optionList).doesNotContain(BlobTargetOption.generationMatch(12345L));
  }

  @Test
  void generateTargetOptions_whenOverwriteExistingIsTrueWithGeneration_addsGenerationMatchOption() {
    String base64Key = "dGVzdC1lbmNyeXB0aW9uLWtleQ==";
    GcsWriteOptions options =
        GcsWriteOptions.builder()
            .setOverwriteExisting(true)
            .setDisableGzipContent(true)
            .setKmsKeyName("kms-key")
            .setEncryptionKey(RedactedString.create(base64Key))
            .setUserProject("user-proj")
            .build();
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName("bucket")
            .setObjectName("object")
            .setContentGeneration(12345L)
            .build();

    BlobTargetOption[] sdkOptions = options.generateTargetOptions(itemId);

    assertThat(Arrays.asList(sdkOptions))
        .containsExactly(
            BlobTargetOption.disableGzipContent(),
            BlobTargetOption.generationMatch(12345L),
            BlobTargetOption.kmsKeyName("kms-key"),
            BlobTargetOption.encryptionKey(base64Key),
            BlobTargetOption.userProject("user-proj"))
        .inOrder();
  }

  @Test
  void toString_withEncryptionKey_doesNotContainKey() {
    GcsWriteOptions options =
        GcsWriteOptions.createFromOptions(
            ImmutableMap.of("gcs.encryption-key", TEST_ENCRYPTION_KEY), "gcs.");

    assertThat(options.toString()).doesNotContain(TEST_ENCRYPTION_KEY);
  }

  @Test
  void generateTargetOptions_whenDisableGzipIsFalse_returnsEmptyOptions() {
    GcsWriteOptions options = GcsWriteOptions.builder().setDisableGzipContent(false).build();
    GcsItemId itemId = GcsItemId.builder().setBucketName("bucket").setObjectName("object").build();

    BlobTargetOption[] sdkOptions = options.generateTargetOptions(itemId);

    assertThat(sdkOptions).isEmpty();
  }
}
