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

import com.google.cloud.storage.StorageException;
import com.google.common.base.Throwables;
import java.io.IOException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class UploadIdRedactorTest {

  private static final String UPLOAD_ID = "FAKE_Upload-Id_123";
  private static final String UPLOAD_ID_DIGEST = "sha256:83ed9a486b7a5b29";

  @ParameterizedTest
  @ValueSource(
      strings = {"upload_id=", "upload_id: ", "x-guploader-uploadid: ", "X-GUploader-UploadID: "})
  void redact_textWithUploadId_replacesUploadIdWithDigest(String prefix) {
    String redacted = UploadIdRedactor.redact("before " + prefix + UPLOAD_ID + "\nafter");

    assertThat(redacted).isEqualTo("before " + prefix + UPLOAD_ID_DIGEST + "\nafter");
  }

  @Test
  void redact_uploadIdFollowedByQueryParameter_keepsQueryParameter() {
    String redacted =
        UploadIdRedactor.redact("PUT https://example.test/o?upload_id=" + UPLOAD_ID + "&name=o");

    assertThat(redacted)
        .isEqualTo("PUT https://example.test/o?upload_id=" + UPLOAD_ID_DIGEST + "&name=o");
  }

  @Test
  void redact_textWithoutUploadId_returnsSameText() {
    String redacted = UploadIdRedactor.redact("PUT https://example.test/o?name=o");

    assertThat(redacted).isEqualTo("PUT https://example.test/o?name=o");
  }

  @Test
  void redact_exceptionWithoutUploadId_returnsSameException() {
    StorageException exception = new StorageException(503, "Service Unavailable");

    Exception redacted = UploadIdRedactor.redact(exception);

    assertThat(redacted).isSameInstanceAs(exception);
  }

  @Test
  void redact_storageExceptionWithUploadId_keepsCauseWithoutUploadId() {
    RuntimeException cause = new RuntimeException("stream reset");
    StorageException exception = new StorageException(503, "upload_id: " + UPLOAD_ID, cause);

    Exception redacted = UploadIdRedactor.redact(exception);

    assertThat(redacted).hasCauseThat().isSameInstanceAs(cause);
  }

  @Test
  void redact_cyclicCauseChainWithUploadId_returnsExceptionWithoutRawUploadId() {
    IOException cause = new IOException("stream reset");
    StorageException exception = new StorageException(503, "upload_id: " + UPLOAD_ID, cause);
    cause.initCause(exception);

    Exception redacted = UploadIdRedactor.redact(exception);

    assertThat(Throwables.getStackTraceAsString(redacted)).doesNotContain(UPLOAD_ID);
  }

  @Test
  void redact_otherExceptionWithUploadId_namesOriginalClassInMessage() {
    IllegalStateException exception = new IllegalStateException("upload_id=" + UPLOAD_ID);

    Exception redacted = UploadIdRedactor.redact(exception);

    assertThat(redacted)
        .hasMessageThat()
        .isEqualTo("java.lang.IllegalStateException: upload_id=" + UPLOAD_ID_DIGEST);
  }
}
