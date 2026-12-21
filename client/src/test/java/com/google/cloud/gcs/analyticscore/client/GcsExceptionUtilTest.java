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

import static com.google.cloud.gcs.analyticscore.client.GcsExceptionUtil.ErrorType;
import static com.google.common.truth.Truth.assertThat;

import com.google.api.client.http.HttpHeaders;
import com.google.api.client.http.HttpResponseException;
import com.google.api.gax.rpc.AlreadyExistsException;
import com.google.api.gax.rpc.FailedPreconditionException;
import com.google.api.gax.rpc.NotFoundException;
import com.google.api.gax.rpc.PermissionDeniedException;
import com.google.api.gax.rpc.UnauthenticatedException;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.StorageException;
import com.google.common.base.Throwables;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Modifier;
import java.nio.file.AccessDeniedException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mockito;

class GcsExceptionUtilTest {

  private static final String CONTEXT = "write";
  private static final String BUCKET = "test-bucket";
  private static final String NAME = "test-object";
  private static final long POSITION = 100L;
  private static final String UPLOAD_ID = "FAKE_Upload-Id_123";
  private static final String UPLOAD_ID_DIGEST = "sha256:83ed9a486b7a5b29";
  private static final String UPLOAD_SESSION_URL =
      "https://storage.googleapis.com/upload/storage/v1/b/test-bucket/o?name=test-object"
          + "&uploadType=resumable&upload_id="
          + UPLOAD_ID;

  @Test
  void getErrorType_404_returnsNotFound() {
    StorageException se = new StorageException(404, "Not Found");
    ErrorType errorType = GcsExceptionUtil.getErrorType(se);
    assertThat(errorType).isEqualTo(ErrorType.NOT_FOUND);
  }

  @Test
  void getErrorType_409_returnsAlreadyExists() {
    StorageException se = new StorageException(409, "Conflict");
    ErrorType errorType = GcsExceptionUtil.getErrorType(se);
    assertThat(errorType).isEqualTo(ErrorType.ALREADY_EXISTS);
  }

  @Test
  void getErrorType_412_returnsPreconditionFailed() {
    StorageException se = new StorageException(412, "Precondition Failed");
    ErrorType errorType = GcsExceptionUtil.getErrorType(se);
    assertThat(errorType).isEqualTo(ErrorType.PRECONDITION_FAILED);
  }

  @Test
  void getErrorType_403_returnsAccessDenied() {
    StorageException se = new StorageException(403, "Forbidden");
    ErrorType errorType = GcsExceptionUtil.getErrorType(se);
    assertThat(errorType).isEqualTo(ErrorType.ACCESS_DENIED);
  }

  @Test
  void getErrorType_401_returnsAccessDenied() {
    StorageException se = new StorageException(401, "Unauthorized");
    ErrorType errorType = GcsExceptionUtil.getErrorType(se);
    assertThat(errorType).isEqualTo(ErrorType.ACCESS_DENIED);
  }

  @Test
  void getErrorType_500_returnsUnknown() {
    StorageException se = new StorageException(500, "Internal Error");
    ErrorType errorType = GcsExceptionUtil.getErrorType(se);
    assertThat(errorType).isEqualTo(ErrorType.UNKNOWN);
  }

  @Test
  void translateException_when404_throwsFileNotFound() {
    StorageException se = new StorageException(404, "Not Found");

    IOException exception =
        GcsExceptionUtil.translateException(se, CONTEXT, BlobId.of(BUCKET, NAME), POSITION);

    assertThat(exception).isInstanceOf(FileNotFoundException.class);
    assertThat(exception.getMessage())
        .contains(
            String.format(
                "Location does not exist or generation not found: gs://%s/%s", BUCKET, NAME));
  }

  @Test
  void translateException_when403_throwsAccessDenied() {
    StorageException se = new StorageException(403, "Forbidden");

    IOException exception =
        GcsExceptionUtil.translateException(se, CONTEXT, BlobId.of(BUCKET, NAME), POSITION);

    assertThat(exception).isInstanceOf(AccessDeniedException.class);
    assertThat(exception.getMessage())
        .contains(String.format("Access denied to object during %s", CONTEXT));
  }

  @Test
  void translateException_when412WithoutOverwrite_throwsFileAlreadyExists() {
    StorageException se = new StorageException(412, "Precondition Failed");

    IOException exception =
        GcsExceptionUtil.translateException(se, CONTEXT, BlobId.of(BUCKET, NAME), POSITION);

    assertThat(exception).isInstanceOf(IOException.class);
    assertThat(exception.getCause()).isInstanceOf(StorageException.class);
    assertThat(exception.getMessage())
        .contains(
            String.format(
                "Error during %s to GCS for gs://%s/%s at position %d",
                CONTEXT, BUCKET, NAME, POSITION));
  }

  @Test
  void translateException_when412NoOverwriteAndGen_throwsGenerationMismatch() {
    StorageException se = new StorageException(412, "Precondition Failed");

    IOException exception =
        GcsExceptionUtil.translateException(se, CONTEXT, BlobId.of(BUCKET, NAME, 12345L), POSITION);

    assertThat(exception).isNotInstanceOf(FileAlreadyExistsException.class);
    assertThat(exception.getMessage())
        .isEqualTo(
            String.format(
                "Generation mismatch for object gs://%s/%s. Concurrent modification detected.",
                BUCKET, NAME));
  }

  @Test
  void translateException_when412AndZeroGeneration_returnsGenericError() {
    StorageException se = new StorageException(412, "Precondition Failed");

    IOException exception =
        GcsExceptionUtil.translateException(se, CONTEXT, BlobId.of(BUCKET, NAME, 0L), POSITION);

    assertThat(exception).isNotInstanceOf(FileAlreadyExistsException.class);
    assertThat(exception.getMessage())
        .isEqualTo(
            String.format(
                "Error during %s to GCS for gs://%s/%s at position %d",
                CONTEXT, BUCKET, NAME, POSITION));
  }

  @Test
  void
      translateWriteException_when412WithoutOverwriteAndNoGeneration_throwsFileAlreadyExistsException() {
    StorageException se = new StorageException(412, "Precondition Failed");

    IOException exception =
        GcsExceptionUtil.translateWriteException(
            se,
            CONTEXT,
            BlobId.of(BUCKET, NAME),
            POSITION,
            GcsWriteOptions.builder().setOverwriteExisting(false).build());

    assertThat(exception).isInstanceOf(FileAlreadyExistsException.class);
    FileAlreadyExistsException alreadyExists = (FileAlreadyExistsException) exception;
    assertThat(alreadyExists.getFile()).isEqualTo(String.format("gs://%s/%s", BUCKET, NAME));
    assertThat(alreadyExists.getOtherFile()).isNull();
    assertThat(alreadyExists.getReason()).isEqualTo("Precondition Failed");
    assertThat(alreadyExists).hasCauseThat().isSameInstanceAs(se);
  }

  @Test
  void
      translateWriteException_when412WithoutOverwriteAndZeroGeneration_throwsFileAlreadyExistsException() {
    StorageException se = new StorageException(412, "Precondition Failed");

    IOException exception =
        GcsExceptionUtil.translateWriteException(
            se,
            CONTEXT,
            BlobId.of(BUCKET, NAME, 0L),
            POSITION,
            GcsWriteOptions.builder().setOverwriteExisting(false).build());

    assertThat(exception).isInstanceOf(FileAlreadyExistsException.class);
    FileAlreadyExistsException alreadyExists = (FileAlreadyExistsException) exception;
    assertThat(alreadyExists.getFile()).isEqualTo(String.format("gs://%s/%s", BUCKET, NAME));
    assertThat(alreadyExists.getOtherFile()).isNull();
    assertThat(alreadyExists.getReason()).isEqualTo("Precondition Failed");
    assertThat(alreadyExists).hasCauseThat().isSameInstanceAs(se);
  }

  @Test
  void
      translateWriteException_when412WithOverwriteAndGeneration_throwsIOExceptionWithGenerationMismatch() {
    StorageException se = new StorageException(412, "Precondition Failed");

    IOException exception =
        GcsExceptionUtil.translateWriteException(
            se,
            CONTEXT,
            BlobId.of(BUCKET, NAME, 12345L),
            POSITION,
            GcsWriteOptions.builder().build());

    assertThat(exception).isNotInstanceOf(FileAlreadyExistsException.class);
    assertThat(exception.getMessage())
        .isEqualTo(
            String.format(
                "Generation mismatch for object gs://%s/%s. Concurrent modification detected.",
                BUCKET, NAME));
  }

  @Test
  void translateException_when500_throwsGenericIOException() {
    StorageException se = new StorageException(500, "Internal Server Error");

    IOException exception =
        GcsExceptionUtil.translateException(se, CONTEXT, BlobId.of(BUCKET, NAME), POSITION);

    assertThat(exception).isInstanceOf(IOException.class);
    assertThat(exception.getMessage())
        .contains(
            String.format(
                "Error during %s to GCS for gs://%s/%s at position %d",
                CONTEXT, BUCKET, NAME, POSITION));
  }

  @Test
  void getStorageException_withStorageException_returnsItself() {
    StorageException se = new StorageException(404, "Not Found");
    Optional<StorageException> result = GcsExceptionUtil.getStorageException(se);
    assertThat(result).hasValue(se);
  }

  @Test
  void getStorageException_withWrappedStorageExceptionInIOException_returnsCause() {
    StorageException se = new StorageException(404, "Not Found");
    IOException ioe = new IOException("Wrapped", se);

    Optional<StorageException> result = GcsExceptionUtil.getStorageException(ioe);

    assertThat(result).hasValue(se);
  }

  @Test
  void getStorageException_withOtherException_returnsNull() {
    IOException ioe = new IOException("Generic I/O error");
    Optional<StorageException> result = GcsExceptionUtil.getStorageException(ioe);
    assertThat(result).isEmpty();
  }

  @Test
  void translateException_withUpcastedStorageException_translatesStorageException() {
    Exception se = new StorageException(404, "Not Found");

    IOException exception =
        GcsExceptionUtil.translateException(se, CONTEXT, BlobId.of(BUCKET, NAME), POSITION);

    assertThat(exception).isInstanceOf(FileNotFoundException.class);
  }

  @Test
  void translateException_withWrappedStorageExceptionInIOException_translatesStorageException() {
    StorageException se = new StorageException(404, "Not Found");
    Exception ioe = new IOException("Wrapped exception", se);

    IOException exception =
        GcsExceptionUtil.translateException(ioe, CONTEXT, BlobId.of(BUCKET, NAME), POSITION);

    assertThat(exception).isInstanceOf(FileNotFoundException.class);
  }

  @Test
  void translateException_withGenericIOException_returnsSameIOException() {
    Exception genericIoe = new IOException("Generic Connection Error");

    IOException exception =
        GcsExceptionUtil.translateException(genericIoe, CONTEXT, BlobId.of(BUCKET, NAME), POSITION);

    assertThat(exception).isSameInstanceAs(genericIoe);
  }

  @Test
  void translateException_withGenericException_returnsWrappedIOException() {
    Exception genericException = new RuntimeException("Something went wrong");

    IOException exception =
        GcsExceptionUtil.translateException(
            genericException, CONTEXT, BlobId.of(BUCKET, NAME), POSITION);

    assertThat(exception).hasCauseThat().isSameInstanceAs(genericException);
    assertThat(exception.getMessage())
        .contains(
            String.format(
                "Error during %s to GCS for gs://%s/%s at position %d",
                CONTEXT, BUCKET, NAME, POSITION));
  }

  @Test
  void translateWriteException_withGenericIOException_returnsSameIOException() {
    Exception genericIoe = new IOException("Generic Connection Error");

    IOException exception =
        GcsExceptionUtil.translateWriteException(
            genericIoe,
            CONTEXT,
            BlobId.of(BUCKET, NAME),
            POSITION,
            GcsWriteOptions.builder().build());

    assertThat(exception).isSameInstanceAs(genericIoe);
  }

  @Test
  void translateWriteException_withGenericException_returnsWrappedIOException() {
    Exception genericException = new RuntimeException("Something went wrong");

    IOException exception =
        GcsExceptionUtil.translateWriteException(
            genericException,
            CONTEXT,
            BlobId.of(BUCKET, NAME),
            POSITION,
            GcsWriteOptions.builder().build());

    assertThat(exception).hasCauseThat().isSameInstanceAs(genericException);
    assertThat(exception.getMessage())
        .contains(
            String.format(
                "Error during %s to GCS for gs://%s/%s at position %d",
                CONTEXT, BUCKET, NAME, POSITION));
  }

  @Test
  void translateWriteException_when404WithoutOverwrite_throwsFileNotFoundException() {
    StorageException se = new StorageException(404, "Not Found");

    IOException exception =
        GcsExceptionUtil.translateWriteException(
            se,
            CONTEXT,
            BlobId.of(BUCKET, NAME),
            POSITION,
            GcsWriteOptions.builder().setOverwriteExisting(false).build());

    assertThat(exception).isInstanceOf(FileNotFoundException.class);
  }

  @Test
  void
      translateWriteException_when412WithoutOverwriteAndPositiveGeneration_throwsGenerationMismatch() {
    StorageException se = new StorageException(412, "Precondition Failed");

    IOException exception =
        GcsExceptionUtil.translateWriteException(
            se,
            CONTEXT,
            BlobId.of(BUCKET, NAME, 12345L),
            POSITION,
            GcsWriteOptions.builder().setOverwriteExisting(false).build());

    assertThat(exception).isNotInstanceOf(FileAlreadyExistsException.class);
    assertThat(exception).isInstanceOf(IOException.class);
    assertThat(exception.getMessage())
        .isEqualTo(
            String.format(
                "Generation mismatch for object gs://%s/%s. Concurrent modification detected.",
                BUCKET, NAME));
  }

  @Test
  void translateWriteException_whenWriteOptionsIsNullAnd412_returnsGenericError() {
    StorageException se = new StorageException(412, "Precondition Failed");

    IOException exception =
        GcsExceptionUtil.translateWriteException(
            se, CONTEXT, BlobId.of(BUCKET, NAME), POSITION, null);

    assertThat(exception).isNotInstanceOf(FileAlreadyExistsException.class);
    assertThat(exception).isInstanceOf(IOException.class);
    assertThat(exception.getMessage())
        .contains(
            String.format(
                "Error during %s to GCS for gs://%s/%s at position %d",
                CONTEXT, BUCKET, NAME, POSITION));
  }

  @ParameterizedTest
  @MethodSource("uploadFailuresWithUploadId")
  void translateWriteException_uploadFailure_hasNoRawUploadIdInExceptionChain(
      StorageException uploadFailure) {
    IOException exception = translateWriteException(uploadFailure);

    assertThat(Throwables.getStackTraceAsString(exception)).doesNotContain(UPLOAD_ID);
  }

  @ParameterizedTest
  @MethodSource("uploadFailuresWithUploadId")
  void translateWriteException_uploadFailure_reportsUploadIdDigest(StorageException uploadFailure) {
    IOException exception = translateWriteException(uploadFailure);

    assertThat(Throwables.getStackTraceAsString(exception)).contains(UPLOAD_ID_DIGEST);
  }

  @ParameterizedTest
  @MethodSource("uploadFailuresWithUploadId")
  void translateWriteException_uploadFailure_keepsStorageExceptionCauseWithSameCode(
      StorageException uploadFailure) {
    IOException exception = translateWriteException(uploadFailure);

    assertThat(GcsExceptionUtil.getStorageException(exception).map(StorageException::getCode))
        .hasValue(uploadFailure.getCode());
  }

  @ParameterizedTest
  @MethodSource("uploadFailuresWithUploadId")
  void translateWriteException_uploadFailure_keepsStorageExceptionReason(
      StorageException uploadFailure) {
    IOException exception = translateWriteException(uploadFailure);

    assertThat(GcsExceptionUtil.getStorageException(exception).map(StorageException::getReason))
        .isEqualTo(Optional.ofNullable(uploadFailure.getReason()));
  }

  @ParameterizedTest
  @MethodSource("uploadFailuresWithUploadId")
  void translateWriteException_uploadFailure_keepsStorageExceptionStackTrace(
      StorageException uploadFailure) {
    IOException exception = translateWriteException(uploadFailure);

    assertThat(GcsExceptionUtil.getStorageException(exception).get().getStackTrace())
        .isEqualTo(uploadFailure.getStackTrace());
  }

  @Test
  void translateWriteException_accessDeniedUploadFailure_reportsUploadIdDigestInReason() {
    IOException exception = translateWriteException(httpUploadFailure());

    assertThat(((AccessDeniedException) exception).getReason())
        .contains("upload_id=" + UPLOAD_ID_DIGEST);
  }

  @Test
  void translateWriteException_uploadIdInSuppressedException_hasNoRawUploadIdInExceptionChain() {
    StorageException uploadFailure = new StorageException(503, "Service Unavailable");
    uploadFailure.addSuppressed(new IOException("PUT " + UPLOAD_SESSION_URL));

    IOException exception = translateWriteException(uploadFailure);

    assertThat(Throwables.getStackTraceAsString(exception)).doesNotContain(UPLOAD_ID);
  }

  @Test
  void translateWriteException_ioExceptionWrappingUploadFailure_hasNoRawUploadIdInExceptionChain() {
    IOException wrappedUploadFailure = new IOException("write failed", httpUploadFailure());

    IOException exception = translateWriteException(wrappedUploadFailure);

    assertThat(Throwables.getStackTraceAsString(exception)).doesNotContain(UPLOAD_ID);
  }

  @Test
  void translateWriteException_ioExceptionWithUploadId_hasNoRawUploadIdInExceptionChain() {
    IOException uploadFailure = new IOException("PUT " + UPLOAD_SESSION_URL);

    IOException exception = translateWriteException(uploadFailure);

    assertThat(Throwables.getStackTraceAsString(exception)).doesNotContain(UPLOAD_ID);
  }

  @Test
  void translateWriteException_withoutUploadId_keepsOriginalStorageExceptionAsCause() {
    StorageException se = new StorageException(503, "Service Unavailable");

    IOException exception = translateWriteException(se);

    assertThat(exception).hasCauseThat().isSameInstanceAs(se);
  }

  private static IOException translateWriteException(Exception e) {
    return GcsExceptionUtil.translateWriteException(
        e, CONTEXT, BlobId.of(BUCKET, NAME), POSITION, GcsWriteOptions.builder().build());
  }

  private static Stream<StorageException> uploadFailuresWithUploadId() {
    return Stream.of(httpUploadFailure(), grpcUploadFailure());
  }

  /** Has the message layout that java-storage 2.69.0 builds for a failed HTTP resumable upload. */
  private static StorageException httpUploadFailure() {
    HttpResponseException cause =
        new HttpResponseException.Builder(403, "Forbidden", new HttpHeaders())
            .setMessage("403\nPUT " + UPLOAD_SESSION_URL + "\n{}")
            .build();
    return new StorageException(
        403,
        "403 \n\t|> PUT "
            + UPLOAD_SESSION_URL
            + "\n\t|> content-range: bytes 0-2/*\n\t|  \n\t|< HTTP/1.1 403"
            + "\n\t|< x-guploader-uploadid: "
            + UPLOAD_ID
            + "\n\t|  ",
        cause);
  }

  /** Has the message layout that java-storage 2.69.0 builds for a failed gRPC resumable upload. */
  private static StorageException grpcUploadFailure() {
    return new StorageException(
        0,
        "Client side data loss detected. Attempt to append to a upload session with an offset"
            + " higher than the backend has\n\t|> [\n\t|> \tcom.google.storage.v2.WriteObjectRequest{"
            + "\n\t|> \t\tupload_id: "
            + UPLOAD_ID
            + "\n\t|> \t\twrite_offset: 5\n\t|> \t}\n\t|> ]\n\t|  ",
        "dataLoss",
        null);
  }

  @Test
  void createFileNotFoundException_withGcsItemId_returnsFileNotFoundExceptionWith404Cause() {
    GcsItemId itemId = GcsItemId.builder().setBucketName(BUCKET).setObjectName(NAME).build();

    FileNotFoundException exception = GcsExceptionUtil.createFileNotFoundException(itemId);

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("Location does not exist or generation not found: gs://" + BUCKET + "/" + NAME);
    assertThat(exception.getCause()).isInstanceOf(StorageException.class);
    StorageException se = (StorageException) exception.getCause();
    assertThat(se.getCode()).isEqualTo(404);
    assertThat(se.getMessage()).isEqualTo("Object gs://" + BUCKET + "/" + NAME + " not found");
  }

  @Test
  void createFileNotFoundException_withBucketItemId_returnsFileNotFoundExceptionWith404Cause() {
    GcsItemId itemId = GcsItemId.builder().setBucketName(BUCKET).build();

    FileNotFoundException exception = GcsExceptionUtil.createFileNotFoundException(itemId);

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("Location does not exist or generation not found: gs://" + BUCKET);
    assertThat(exception.getCause()).isInstanceOf(StorageException.class);
    StorageException se = (StorageException) exception.getCause();
    assertThat(se.getCode()).isEqualTo(404);
  }

  @Test
  void createFileNotFoundException_withRootItemId_returnsFileNotFoundExceptionWith404Cause() {
    FileNotFoundException exception = GcsExceptionUtil.createFileNotFoundException(GcsItemId.ROOT);

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("Location does not exist or generation not found: gs:/");
    assertThat(exception.getCause()).isInstanceOf(StorageException.class);
    StorageException se = (StorageException) exception.getCause();
    assertThat(se.getCode()).isEqualTo(404);
  }

  @Test
  void createFileNotFoundException_withGeneration_includesGenerationInMessage() {
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName(BUCKET)
            .setObjectName(NAME)
            .setContentGeneration(1234L)
            .build();

    FileNotFoundException exception = GcsExceptionUtil.createFileNotFoundException(itemId);

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo(
            "Location does not exist or generation not found: gs://"
                + BUCKET
                + "/"
                + NAME
                + "#1234");
  }

  @Test
  void translateException_when404WithGeneration_includesGenerationInMessage() {
    StorageException se = new StorageException(404, "Not Found");

    IOException exception =
        GcsExceptionUtil.translateException(se, CONTEXT, BlobId.of(BUCKET, NAME, 1234L), POSITION);

    assertThat(exception).isInstanceOf(FileNotFoundException.class);
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo(
            "Location does not exist or generation not found: gs://"
                + BUCKET
                + "/"
                + NAME
                + "#1234");
  }

  @Test
  void translateException_when404WithZeroGeneration_omitsGeneration() {
    StorageException se = new StorageException(404, "Not Found");

    IOException exception =
        GcsExceptionUtil.translateException(se, CONTEXT, BlobId.of(BUCKET, NAME, 0L), POSITION);

    assertThat(exception).isInstanceOf(FileNotFoundException.class);
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("Location does not exist or generation not found: gs://" + BUCKET + "/" + NAME);
  }

  @Test
  void createFileNotFoundException_matchesTranslated404Exception() {
    GcsItemId itemId = GcsItemId.builder().setBucketName(BUCKET).setObjectName(NAME).build();

    FileNotFoundException created = GcsExceptionUtil.createFileNotFoundException(itemId);
    IOException translated =
        GcsExceptionUtil.translateException(
            new StorageException(404, "Not Found"), CONTEXT, BlobId.of(BUCKET, NAME), POSITION);

    assertThat(translated).isInstanceOf(FileNotFoundException.class);
    assertThat(translated).hasMessageThat().isEqualTo(created.getMessage());
    assertThat(GcsExceptionUtil.getStorageException(created).get().getCode())
        .isEqualTo(GcsExceptionUtil.getStorageException(translated).get().getCode());
  }

  @Test
  void translateStorageException_mapsStatusCodesCorrectly() {
    GcsItemId itemId = GcsItemId.builder().setBucketName(BUCKET).setObjectName(NAME).build();

    IOException notFound =
        GcsExceptionUtil.translateStorageException(
            new StorageException(404, "Not Found"), itemId, "fallback");
    assertThat(notFound).isInstanceOf(FileNotFoundException.class);

    IOException forbidden =
        GcsExceptionUtil.translateStorageException(
            new StorageException(403, "Forbidden"), itemId, "fallback");
    assertThat(forbidden).isInstanceOf(AccessDeniedException.class);

    IOException unauthorized =
        GcsExceptionUtil.translateStorageException(
            new StorageException(401, "Unauthorized"), itemId, "fallback");
    assertThat(unauthorized).isInstanceOf(AccessDeniedException.class);

    IOException conflict =
        GcsExceptionUtil.translateStorageException(
            new StorageException(409, "Conflict"), itemId, "fallback");
    assertThat(conflict).isInstanceOf(FileAlreadyExistsException.class);
    assertThat(((FileAlreadyExistsException) conflict).getFile())
        .isEqualTo("gs://" + BUCKET + "/" + NAME);

    IOException preconditionFailed =
        GcsExceptionUtil.translateStorageException(
            new StorageException(412, "Precondition Failed"), itemId, "fallback");
    assertThat(preconditionFailed).isNotInstanceOf(FileAlreadyExistsException.class);
    assertThat(preconditionFailed).hasMessageThat().isEqualTo("fallback");

    IOException internalError =
        GcsExceptionUtil.translateStorageException(
            new StorageException(500, "Internal Error"), itemId, "fallback");
    assertThat(internalError).hasMessageThat().isEqualTo("fallback");
  }

  @Test
  void translateControlException_mapsExceptionsCorrectly() {
    GcsItemId itemId = GcsItemId.builder().setBucketName(BUCKET).setObjectName(NAME).build();

    IOException directIoe = new IOException("direct");
    assertThat(GcsExceptionUtil.translateControlException(directIoe, itemId, "fallback"))
        .isSameInstanceAs(directIoe);

    IOException alreadyExists =
        GcsExceptionUtil.translateControlException(
            Mockito.mock(AlreadyExistsException.class), itemId, "fallback");
    assertThat(alreadyExists).isInstanceOf(FileAlreadyExistsException.class);
    assertThat(((FileAlreadyExistsException) alreadyExists).getFile())
        .isEqualTo("gs://" + BUCKET + "/" + NAME);

    IOException notFound =
        GcsExceptionUtil.translateControlException(
            Mockito.mock(NotFoundException.class), itemId, "fallback");
    assertThat(notFound).isInstanceOf(FileNotFoundException.class);

    IOException permissionDenied =
        GcsExceptionUtil.translateControlException(
            Mockito.mock(PermissionDeniedException.class), itemId, "fallback");
    assertThat(permissionDenied).isInstanceOf(AccessDeniedException.class);

    IOException unauthenticated =
        GcsExceptionUtil.translateControlException(
            Mockito.mock(UnauthenticatedException.class), itemId, "fallback");
    assertThat(unauthenticated).isInstanceOf(AccessDeniedException.class);

    IOException generic =
        GcsExceptionUtil.translateControlException(
            new RuntimeException("boom"), itemId, "fallback");
    assertThat(generic).hasMessageThat().isEqualTo("fallback");
  }

  @Test
  void translateDeleteFolderException_nonEmptyPrecondition_returnsDirectoryNotEmptyException() {
    GcsItemId folderId = GcsItemId.builder().setBucketName(BUCKET).setObjectName("dir/").build();
    FailedPreconditionException nonEmptyCause = Mockito.mock(FailedPreconditionException.class);
    Mockito.when(nonEmptyCause.getMessage())
        .thenReturn("The folder you tried to delete is not empty.");

    IOException e = GcsExceptionUtil.translateDeleteFolderException(nonEmptyCause, folderId);

    assertThat(e).isInstanceOf(DirectoryNotEmptyException.class);
    assertThat(((DirectoryNotEmptyException) e).getFile()).isEqualTo("gs://" + BUCKET + "/dir/");
    assertThat(e).hasCauseThat().isSameInstanceAs(nonEmptyCause);
  }

  @Test
  void translateDeleteFolderException_otherPrecondition_returnsGenericIOException() {
    GcsItemId folderId = GcsItemId.builder().setBucketName(BUCKET).setObjectName("dir/").build();
    FailedPreconditionException otherPrecondition = Mockito.mock(FailedPreconditionException.class);
    Mockito.when(otherPrecondition.getMessage()).thenReturn("Hierarchical namespace not enabled");

    IOException e = GcsExceptionUtil.translateDeleteFolderException(otherPrecondition, folderId);

    assertThat(e).isNotInstanceOf(DirectoryNotEmptyException.class);
    assertThat(e).hasMessageThat().isEqualTo("Failed to delete folder: gs://" + BUCKET + "/dir/");
    assertThat(e).hasCauseThat().isSameInstanceAs(otherPrecondition);
  }

  @Test
  void translateDeleteFolderException_preconditionWithNullMessage_returnsGenericIOException() {
    GcsItemId folderId = GcsItemId.builder().setBucketName(BUCKET).setObjectName("dir/").build();
    FailedPreconditionException nullMessageCause = Mockito.mock(FailedPreconditionException.class);

    IOException e = GcsExceptionUtil.translateDeleteFolderException(nullMessageCause, folderId);

    assertThat(e).isNotInstanceOf(DirectoryNotEmptyException.class);
    assertThat(e).hasMessageThat().isEqualTo("Failed to delete folder: gs://" + BUCKET + "/dir/");
    assertThat(e).hasCauseThat().isSameInstanceAs(nullMessageCause);
  }

  @Test
  void translateDeleteFolderRecursiveException_notFound_returnsFileNotFoundException() {
    GcsItemId folderId = GcsItemId.builder().setBucketName(BUCKET).setObjectName("dir/").build();

    IOException exception =
        GcsExceptionUtil.translateDeleteFolderRecursiveException(
            Mockito.mock(NotFoundException.class), folderId);

    assertThat(exception).isInstanceOf(FileNotFoundException.class);
    assertThat(exception).hasMessageThat().endsWith(": gs://" + BUCKET + "/dir/");
  }

  @Test
  void translateDeleteFolderRecursiveException_permissionDenied_returnsAccessDeniedException() {
    GcsItemId folderId = GcsItemId.builder().setBucketName(BUCKET).setObjectName("dir/").build();
    PermissionDeniedException permissionDenied = Mockito.mock(PermissionDeniedException.class);

    IOException exception =
        GcsExceptionUtil.translateDeleteFolderRecursiveException(permissionDenied, folderId);

    assertThat(exception).isInstanceOf(AccessDeniedException.class);
    assertThat(((AccessDeniedException) exception).getFile()).isEqualTo("gs://" + BUCKET + "/dir/");
    assertThat(exception).hasCauseThat().isSameInstanceAs(permissionDenied);
  }

  @Test
  void translateDeleteFolderRecursiveException_unauthenticated_returnsAccessDeniedException() {
    GcsItemId folderId = GcsItemId.builder().setBucketName(BUCKET).setObjectName("dir/").build();

    IOException exception =
        GcsExceptionUtil.translateDeleteFolderRecursiveException(
            Mockito.mock(UnauthenticatedException.class), folderId);

    assertThat(exception).isInstanceOf(AccessDeniedException.class);
    assertThat(((AccessDeniedException) exception).getFile()).isEqualTo("gs://" + BUCKET + "/dir/");
  }

  @Test
  void translateDeleteFolderRecursiveException_otherException_returnsIOExceptionNamingFolder() {
    GcsItemId folderId = GcsItemId.builder().setBucketName(BUCKET).setObjectName("dir/").build();
    RuntimeException failure = new RuntimeException("RPC error");

    IOException exception =
        GcsExceptionUtil.translateDeleteFolderRecursiveException(failure, folderId);

    assertThat(exception.getClass()).isEqualTo(IOException.class);
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("Failed to delete folder recursively: gs://" + BUCKET + "/dir/");
    assertThat(exception).hasCauseThat().isSameInstanceAs(failure);
  }

  @Test
  void translateDeleteFolderRecursiveException_nonExceptionCause_returnsIOExceptionWithCause() {
    GcsItemId folderId = GcsItemId.builder().setBucketName(BUCKET).setObjectName("dir/").build();
    Throwable cause = new Throwable("fatal");

    IOException exception =
        GcsExceptionUtil.translateDeleteFolderRecursiveException(cause, folderId);

    assertThat(exception.getClass()).isEqualTo(IOException.class);
    assertThat(exception).hasCauseThat().isSameInstanceAs(cause);
  }

  @Test
  void translateDeleteFolderRecursiveException_nullCause_returnsIOExceptionWithoutCause() {
    GcsItemId folderId = GcsItemId.builder().setBucketName(BUCKET).setObjectName("dir/").build();

    IOException exception =
        GcsExceptionUtil.translateDeleteFolderRecursiveException(null, folderId);

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("Failed to delete folder recursively: gs://" + BUCKET + "/dir/");
    assertThat(exception).hasCauseThat().isNull();
  }

  @Test
  void translateDeleteFolderRecursiveException_folderWithGeneration_reportsItWithoutGeneration() {
    GcsItemId folderIdWithGeneration =
        GcsItemId.builder()
            .setBucketName(BUCKET)
            .setObjectName("dir/")
            .setContentGeneration(7L)
            .build();

    IOException exception =
        GcsExceptionUtil.translateDeleteFolderRecursiveException(
            Mockito.mock(NotFoundException.class), folderIdWithGeneration);

    assertThat(exception).hasMessageThat().endsWith(": gs://" + BUCKET + "/dir/");
  }

  @Test
  void translateDeleteFolderRecursivePollingException_notFound_returnsGenericIOException() {
    GcsItemId folderId = GcsItemId.builder().setBucketName(BUCKET).setObjectName("dir/").build();
    NotFoundException notFound = Mockito.mock(NotFoundException.class);

    IOException exception =
        GcsExceptionUtil.translateDeleteFolderRecursivePollingException(
            notFound, folderId, /* operationName= */ null);

    assertThat(exception.getClass()).isEqualTo(IOException.class);
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo(
            "Failed while polling recursive deletion of folder gs://"
                + BUCKET
                + "/dir/; the delete may still complete on the server");
    assertThat(exception).hasCauseThat().isSameInstanceAs(notFound);
  }

  @Test
  void translateDeleteFolderRecursivePollingException_permissionDenied_returnsAccessDenied() {
    GcsItemId folderId = GcsItemId.builder().setBucketName(BUCKET).setObjectName("dir/").build();
    PermissionDeniedException permissionDenied = Mockito.mock(PermissionDeniedException.class);
    Mockito.when(permissionDenied.getMessage()).thenReturn("Permission denied");

    IOException exception =
        GcsExceptionUtil.translateDeleteFolderRecursivePollingException(
            permissionDenied, folderId, /* operationName= */ null);

    assertThat(exception).isInstanceOf(AccessDeniedException.class);
    assertThat(((AccessDeniedException) exception).getFile()).isEqualTo("gs://" + BUCKET + "/dir/");
    assertThat(exception)
        .hasMessageThat()
        .contains("polling recursive deletion of folder gs://" + BUCKET + "/dir/");
    assertThat(exception).hasMessageThat().contains("the delete may still complete on the server");
    assertThat(exception).hasCauseThat().isSameInstanceAs(permissionDenied);
  }

  @Test
  void translateDeleteFolderRecursivePollingException_unauthenticated_returnsAccessDenied() {
    GcsItemId folderId = GcsItemId.builder().setBucketName(BUCKET).setObjectName("dir/").build();
    UnauthenticatedException unauthenticated = Mockito.mock(UnauthenticatedException.class);

    IOException exception =
        GcsExceptionUtil.translateDeleteFolderRecursivePollingException(
            unauthenticated, folderId, /* operationName= */ null);

    assertThat(exception).isInstanceOf(AccessDeniedException.class);
    assertThat(((AccessDeniedException) exception).getFile()).isEqualTo("gs://" + BUCKET + "/dir/");
    assertThat(exception).hasCauseThat().isSameInstanceAs(unauthenticated);
  }

  @Test
  void
      translateDeleteFolderRecursivePollingException_folderWithGeneration_reportsWithoutGeneration() {
    GcsItemId folderIdWithGeneration =
        GcsItemId.builder()
            .setBucketName(BUCKET)
            .setObjectName("dir/")
            .setContentGeneration(7L)
            .build();

    IOException exception =
        GcsExceptionUtil.translateDeleteFolderRecursivePollingException(
            Mockito.mock(PermissionDeniedException.class),
            folderIdWithGeneration,
            /* operationName= */ null);

    assertThat(((AccessDeniedException) exception).getFile()).isEqualTo("gs://" + BUCKET + "/dir/");
    assertThat(exception).hasMessageThat().doesNotContain("#7");
  }

  @Test
  void translateDeleteFolderRecursivePollingException_nullCause_returnsGenericIOException() {
    GcsItemId folderId = GcsItemId.builder().setBucketName(BUCKET).setObjectName("dir/").build();

    IOException exception =
        GcsExceptionUtil.translateDeleteFolderRecursivePollingException(
            /* cause= */ null, folderId, /* operationName= */ null);

    assertThat(exception.getClass()).isEqualTo(IOException.class);
    assertThat(exception).hasCauseThat().isNull();
  }

  @Test
  void translateDeleteFolderRecursivePollingException_operationName_namesOperationInMessage() {
    GcsItemId folderId = GcsItemId.builder().setBucketName(BUCKET).setObjectName("dir/").build();
    String operationName = "projects/_/buckets/" + BUCKET + "/operations/delete-1";

    IOException exception =
        GcsExceptionUtil.translateDeleteFolderRecursivePollingException(
            Mockito.mock(NotFoundException.class), folderId, operationName);

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo(
            "Failed while polling recursive deletion of folder gs://"
                + BUCKET
                + "/dir/; the delete may still complete on the server (operation: "
                + operationName
                + ")");
  }

  @Test
  void translateDeleteFolderRecursivePollingException_deniedWithOperationName_namesOperation() {
    GcsItemId folderId = GcsItemId.builder().setBucketName(BUCKET).setObjectName("dir/").build();
    String operationName = "projects/_/buckets/" + BUCKET + "/operations/delete-1";
    PermissionDeniedException permissionDenied = Mockito.mock(PermissionDeniedException.class);
    Mockito.when(permissionDenied.getMessage()).thenReturn("Permission denied");

    IOException exception =
        GcsExceptionUtil.translateDeleteFolderRecursivePollingException(
            permissionDenied, folderId, operationName);

    assertThat(exception)
        .hasMessageThat()
        .contains(
            "(the delete may still complete on the server) (operation: "
                + operationName
                + "): Permission denied");
  }

  @Test
  void createFileAlreadyExistsException_setsFormattedLocationAndCause() {
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName(BUCKET)
            .setObjectName(NAME)
            .setContentGeneration(1234L)
            .build();
    StorageException cause = new StorageException(412, "Precondition Failed");

    FileAlreadyExistsException exception =
        GcsExceptionUtil.createFileAlreadyExistsException(itemId, cause);

    assertThat(exception.getFile()).isEqualTo("gs://" + BUCKET + "/" + NAME + "#1234");
    assertThat(exception.getReason()).isEqualTo("Precondition Failed");
    assertThat(exception).hasCauseThat().isSameInstanceAs(cause);
  }

  @Test
  void createFileAlreadyExistsException_withConflictingItem_setsFileAndOtherFile() {
    GcsItemId dirItemId =
        GcsItemId.builder().setBucketName(BUCKET).setObjectName("dir/subdir/").build();
    GcsItemId conflictingItemId =
        GcsItemId.builder()
            .setBucketName(BUCKET)
            .setObjectName("dir")
            .setContentGeneration(99L)
            .build();

    FileAlreadyExistsException exception =
        GcsExceptionUtil.createFileAlreadyExistsException(
            dirItemId, conflictingItemId, "Cannot create directory because of existing file");

    assertThat(exception.getFile()).isEqualTo("gs://" + BUCKET + "/dir/subdir/");
    assertThat(exception.getOtherFile()).isEqualTo("gs://" + BUCKET + "/dir");
    assertThat(exception.getReason()).isEqualTo("Cannot create directory because of existing file");
  }

  @Test
  void createFileAlreadyExistsException_withReason_setsFileReasonAndCause() {
    GcsItemId dirItemId = GcsItemId.builder().setBucketName(BUCKET).setObjectName("dir/").build();
    StorageException cause = new StorageException(412, "Precondition Failed");

    FileAlreadyExistsException exception =
        GcsExceptionUtil.createFileAlreadyExistsException(
            dirItemId, "A non-empty object already exists at the directory marker path", cause);

    assertThat(exception.getFile()).isEqualTo("gs://" + BUCKET + "/dir/");
    assertThat(exception.getOtherFile()).isNull();
    assertThat(exception.getReason())
        .isEqualTo("A non-empty object already exists at the directory marker path");
    assertThat(exception).hasCauseThat().isSameInstanceAs(cause);
  }

  @Test
  void createBucketNotFoundException_returnsBucketNotFoundMessage() {
    StorageException cause = new StorageException(404, "The specified bucket does not exist.");

    FileNotFoundException exception = GcsExceptionUtil.createBucketNotFoundException(BUCKET, cause);

    assertThat(exception).hasMessageThat().isEqualTo("Bucket not found: " + BUCKET);
  }

  @Test
  void createBucketNotFoundException_keepsGivenStorageExceptionAsCause() {
    StorageException cause = new StorageException(404, "The specified bucket does not exist.");

    FileNotFoundException exception = GcsExceptionUtil.createBucketNotFoundException(BUCKET, cause);

    assertThat(exception).hasCauseThat().isSameInstanceAs(cause);
  }

  @Test
  void createBucketNotFoundException_isClassifiedAsNotFound() {
    StorageException cause = new StorageException(404, "The specified bucket does not exist.");

    FileNotFoundException exception = GcsExceptionUtil.createBucketNotFoundException(BUCKET, cause);
    ErrorType errorType =
        GcsExceptionUtil.getErrorType(GcsExceptionUtil.getStorageException(exception).get());

    assertThat(errorType).isEqualTo(ErrorType.NOT_FOUND);
  }

  @Test
  void createBucketNotFoundException_fromNotFoundException_returnsBucketNotFoundMessage() {
    NotFoundException cause = Mockito.mock(NotFoundException.class);

    FileNotFoundException exception = GcsExceptionUtil.createBucketNotFoundException(BUCKET, cause);

    assertThat(exception).hasMessageThat().isEqualTo("Bucket not found: " + BUCKET);
    assertThat(exception.getCause()).isInstanceOf(StorageException.class);
    assertThat(((StorageException) exception.getCause()).getCode()).isEqualTo(404);
    assertThat(exception.getCause().getCause()).isSameInstanceAs(cause);
  }

  @Test
  void createBucketNotFoundException_fromNotFoundException_isClassifiedAsNotFound() {
    NotFoundException cause = Mockito.mock(NotFoundException.class);

    FileNotFoundException exception = GcsExceptionUtil.createBucketNotFoundException(BUCKET, cause);
    ErrorType errorType =
        GcsExceptionUtil.getErrorType(GcsExceptionUtil.getStorageException(exception).get());

    assertThat(errorType).isEqualTo(ErrorType.NOT_FOUND);
  }

  @Test
  void createAccessDeniedException_keepsGivenErrorAsCause() {
    StorageException cause = new StorageException(403, "Forbidden");

    AccessDeniedException exception =
        GcsExceptionUtil.createAccessDeniedException("gs://" + BUCKET, "bucket lookup", cause);

    assertThat(exception).hasCauseThat().isSameInstanceAs(cause);
  }

  @Test
  void createAccessDeniedException_setsFileToLocation() {
    StorageException cause = new StorageException(403, "Forbidden");

    AccessDeniedException exception =
        GcsExceptionUtil.createAccessDeniedException("gs://" + BUCKET, "bucket lookup", cause);

    assertThat(exception.getFile()).isEqualTo("gs://" + BUCKET);
  }

  @Test
  void createAccessDeniedException_messageNamesTheDeniedOperation() {
    StorageException cause = new StorageException(403, "Forbidden");

    AccessDeniedException exception =
        GcsExceptionUtil.createAccessDeniedException("gs://" + BUCKET, "bucket lookup", cause);

    assertThat(exception)
        .hasMessageThat()
        .contains("Access denied during bucket lookup: Forbidden");
  }

  @Test
  void createAccessDeniedException_withStorageExceptionCause_isClassifiedAsAccessDenied() {
    StorageException cause = new StorageException(403, "Forbidden");

    AccessDeniedException exception =
        GcsExceptionUtil.createAccessDeniedException("gs://" + BUCKET, "bucket lookup", cause);
    ErrorType errorType =
        GcsExceptionUtil.getErrorType(GcsExceptionUtil.getStorageException(exception).get());

    assertThat(errorType).isEqualTo(ErrorType.ACCESS_DENIED);
  }

  @Test
  void translateMoveObjectException_notFound_returnsFileNotFoundExceptionForSource() {
    StorageException notFound = new StorageException(404, "Not Found");

    IOException exception =
        GcsExceptionUtil.translateMoveObjectException(
            notFound, moveObjectId("src"), moveObjectId("dst"));

    assertThat(exception).isInstanceOf(FileNotFoundException.class);
    assertThat(exception).hasMessageThat().contains("gs://" + BUCKET + "/src");
    assertThat(exception).hasCauseThat().isSameInstanceAs(notFound);
  }

  @Test
  void translateMoveObjectException_forbidden_returnsAccessDeniedExceptionForSource() {
    StorageException forbidden = new StorageException(403, "Forbidden");

    IOException exception =
        GcsExceptionUtil.translateMoveObjectException(
            forbidden, moveObjectId("src"), moveObjectId("dst"));

    assertThat(exception).isInstanceOf(AccessDeniedException.class);
    assertThat(((AccessDeniedException) exception).getFile()).isEqualTo("gs://" + BUCKET + "/src");
    assertThat(exception).hasMessageThat().contains("Access denied during object move: Forbidden");
    assertThat(exception).hasCauseThat().isSameInstanceAs(forbidden);
  }

  @Test
  void translateMoveObjectException_unauthorized_returnsAccessDeniedException() {
    StorageException unauthorized = new StorageException(401, "Unauthorized");

    IOException exception =
        GcsExceptionUtil.translateMoveObjectException(
            unauthorized, moveObjectId("src"), moveObjectId("dst"));

    assertThat(exception).isInstanceOf(AccessDeniedException.class);
    assertThat(exception).hasCauseThat().isSameInstanceAs(unauthorized);
  }

  @Test
  void translateMoveObjectException_forbiddenWithSourceGeneration_fileHasNoGeneration() {
    StorageException forbidden = new StorageException(403, "Forbidden");

    IOException exception =
        GcsExceptionUtil.translateMoveObjectException(
            forbidden, moveObjectId("src", 7L), moveObjectId("dst"));

    assertThat(((AccessDeniedException) exception).getFile()).isEqualTo("gs://" + BUCKET + "/src");
  }

  @Test
  void
      translateMoveObjectException_preconditionFailedWithOnlyZeroDestinationGeneration_returnsFileAlreadyExists() {
    StorageException preconditionFailed = new StorageException(412, "Precondition Failed");

    IOException exception =
        GcsExceptionUtil.translateMoveObjectException(
            preconditionFailed, moveObjectId("src"), moveObjectId("dst", 0L));

    assertThat(exception).isInstanceOf(FileAlreadyExistsException.class);
    assertThat(((FileAlreadyExistsException) exception).getFile())
        .isEqualTo("gs://" + BUCKET + "/dst");
    assertThat(((FileAlreadyExistsException) exception).getReason())
        .isEqualTo("Move destination already exists");
    assertThat(exception).hasCauseThat().isSameInstanceAs(preconditionFailed);
  }

  @Test
  void translateMoveObjectException_preconditionFailedWithSourceGeneration_returnsIOException() {
    StorageException preconditionFailed = new StorageException(412, "Precondition Failed");

    IOException exception =
        GcsExceptionUtil.translateMoveObjectException(
            preconditionFailed, moveObjectId("src", 7L), moveObjectId("dst", 0L));

    assertThat(exception.getClass()).isEqualTo(IOException.class);
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo(
            "Failed to move gs://"
                + BUCKET
                + "/src to gs://"
                + BUCKET
                + "/dst: generation precondition failed");
    assertThat(exception).hasCauseThat().isSameInstanceAs(preconditionFailed);
  }

  @Test
  void
      translateMoveObjectException_preconditionFailedWithPositiveDestinationGeneration_returnsIOException() {
    StorageException preconditionFailed = new StorageException(412, "Precondition Failed");

    IOException exception =
        GcsExceptionUtil.translateMoveObjectException(
            preconditionFailed, moveObjectId("src"), moveObjectId("dst", 5L));

    assertThat(exception.getClass()).isEqualTo(IOException.class);
    assertThat(exception).hasMessageThat().endsWith(": generation precondition failed");
    assertThat(exception).hasCauseThat().isSameInstanceAs(preconditionFailed);
  }

  @Test
  void translateMoveObjectException_conflict_returnsIOExceptionNotFileAlreadyExists() {
    StorageException conflict = new StorageException(409, "Conflict");

    IOException exception =
        GcsExceptionUtil.translateMoveObjectException(
            conflict, moveObjectId("src"), moveObjectId("dst", 0L));

    assertThat(exception.getClass()).isEqualTo(IOException.class);
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("Failed to move gs://" + BUCKET + "/src to gs://" + BUCKET + "/dst");
    assertThat(exception).hasCauseThat().isSameInstanceAs(conflict);
  }

  @Test
  void translateMoveObjectException_serverError_returnsIOExceptionWithCause() {
    StorageException serverError = new StorageException(500, "Internal Error");

    IOException exception =
        GcsExceptionUtil.translateMoveObjectException(
            serverError, moveObjectId("src"), moveObjectId("dst"));

    assertThat(exception.getClass()).isEqualTo(IOException.class);
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("Failed to move gs://" + BUCKET + "/src to gs://" + BUCKET + "/dst");
    assertThat(exception).hasCauseThat().isSameInstanceAs(serverError);
  }

  private static GcsItemId moveObjectId(String objectName) {
    return GcsItemId.builder().setBucketName(BUCKET).setObjectName(objectName).build();
  }

  private static GcsItemId moveObjectId(String objectName, long generation) {
    return GcsItemId.builder()
        .setBucketName(BUCKET)
        .setObjectName(objectName)
        .setContentGeneration(generation)
        .build();
  }

  @Test
  void translateRenameFolderException_alreadyExists_returnsFileAlreadyExistsForDestination() {
    AlreadyExistsException alreadyExists = Mockito.mock(AlreadyExistsException.class);

    IOException exception =
        GcsExceptionUtil.translateRenameFolderException(
            alreadyExists, renameFolderId("src/"), renameFolderId("dst/"));

    assertThat(exception).isInstanceOf(FileAlreadyExistsException.class);
    assertThat(((FileAlreadyExistsException) exception).getFile())
        .isEqualTo("gs://" + BUCKET + "/dst/");
    assertThat(exception).hasCauseThat().isSameInstanceAs(alreadyExists);
  }

  @Test
  void translateRenameFolderException_notFound_returnsFileNotFoundExceptionForSource() {
    IOException exception =
        GcsExceptionUtil.translateRenameFolderException(
            Mockito.mock(NotFoundException.class), renameFolderId("src/"), renameFolderId("dst/"));

    assertThat(exception).isInstanceOf(FileNotFoundException.class);
    assertThat(exception).hasMessageThat().endsWith(": gs://" + BUCKET + "/src/");
  }

  @Test
  void translateRenameFolderException_permissionDenied_returnsAccessDeniedExceptionForSource() {
    PermissionDeniedException permissionDenied = Mockito.mock(PermissionDeniedException.class);

    IOException exception =
        GcsExceptionUtil.translateRenameFolderException(
            permissionDenied, renameFolderId("src/"), renameFolderId("dst/"));

    assertThat(exception).isInstanceOf(AccessDeniedException.class);
    assertThat(((AccessDeniedException) exception).getFile()).isEqualTo("gs://" + BUCKET + "/src/");
    assertThat(exception).hasCauseThat().isSameInstanceAs(permissionDenied);
  }

  @Test
  void translateRenameFolderException_unauthenticated_returnsAccessDeniedExceptionForSource() {
    IOException exception =
        GcsExceptionUtil.translateRenameFolderException(
            Mockito.mock(UnauthenticatedException.class),
            renameFolderId("src/"),
            renameFolderId("dst/"));

    assertThat(exception).isInstanceOf(AccessDeniedException.class);
    assertThat(((AccessDeniedException) exception).getFile()).isEqualTo("gs://" + BUCKET + "/src/");
  }

  @Test
  void translateRenameFolderException_otherException_returnsIOExceptionNamingBothFolders() {
    RuntimeException failure = new RuntimeException("RPC error");

    IOException exception =
        GcsExceptionUtil.translateRenameFolderException(
            failure, renameFolderId("src/"), renameFolderId("dst/"));

    assertThat(exception.getClass()).isEqualTo(IOException.class);
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("Failed to rename folder gs://" + BUCKET + "/src/ to gs://" + BUCKET + "/dst/");
    assertThat(exception).hasCauseThat().isSameInstanceAs(failure);
  }

  @Test
  void translateRenameFolderException_nonExceptionCause_returnsIOExceptionWithCause() {
    Throwable cause = new Throwable("fatal");

    IOException exception =
        GcsExceptionUtil.translateRenameFolderException(
            cause, renameFolderId("src/"), renameFolderId("dst/"));

    assertThat(exception.getClass()).isEqualTo(IOException.class);
    assertThat(exception).hasCauseThat().isSameInstanceAs(cause);
  }

  @Test
  void translateRenameFolderException_nullCause_returnsIOExceptionWithoutCause() {
    IOException exception =
        GcsExceptionUtil.translateRenameFolderException(
            null, renameFolderId("src/"), renameFolderId("dst/"));

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("Failed to rename folder gs://" + BUCKET + "/src/ to gs://" + BUCKET + "/dst/");
    assertThat(exception).hasCauseThat().isNull();
  }

  @Test
  void translateRenameFolderException_sourceWithGeneration_reportsSourceWithoutGeneration() {
    GcsItemId srcFolderId =
        GcsItemId.builder()
            .setBucketName(BUCKET)
            .setObjectName("src/")
            .setContentGeneration(7L)
            .build();

    IOException exception =
        GcsExceptionUtil.translateRenameFolderException(
            Mockito.mock(PermissionDeniedException.class), srcFolderId, renameFolderId("dst/"));

    assertThat(((AccessDeniedException) exception).getFile()).isEqualTo("gs://" + BUCKET + "/src/");
  }

  @Test
  void translateRenameFolderException_destinationWithGeneration_reportsItWithoutGeneration() {
    GcsItemId dstFolderId =
        GcsItemId.builder()
            .setBucketName(BUCKET)
            .setObjectName("dst/")
            .setContentGeneration(7L)
            .build();

    IOException exception =
        GcsExceptionUtil.translateRenameFolderException(
            Mockito.mock(AlreadyExistsException.class), renameFolderId("src/"), dstFolderId);

    assertThat(((FileAlreadyExistsException) exception).getFile())
        .isEqualTo("gs://" + BUCKET + "/dst/");
  }

  @Test
  void translateRenameFolderPollingException_notFound_returnsGenericIOException() {
    NotFoundException notFound = Mockito.mock(NotFoundException.class);

    IOException exception =
        GcsExceptionUtil.translateRenameFolderPollingException(
            notFound, renameFolderId("src/"), renameFolderId("dst/"), /* operationName= */ null);

    assertThat(exception.getClass()).isEqualTo(IOException.class);
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo(
            "Failed while polling rename of folder gs://"
                + BUCKET
                + "/src/ to gs://"
                + BUCKET
                + "/dst/; the rename may still complete on the server");
    assertThat(exception).hasCauseThat().isSameInstanceAs(notFound);
  }

  @Test
  void translateRenameFolderPollingException_permissionDenied_returnsAccessDeniedForSource() {
    PermissionDeniedException permissionDenied = Mockito.mock(PermissionDeniedException.class);
    Mockito.when(permissionDenied.getMessage()).thenReturn("Permission denied");

    IOException exception =
        GcsExceptionUtil.translateRenameFolderPollingException(
            permissionDenied,
            renameFolderId("src/"),
            renameFolderId("dst/"),
            /* operationName= */ null);

    assertThat(exception).isInstanceOf(AccessDeniedException.class);
    assertThat(((AccessDeniedException) exception).getFile()).isEqualTo("gs://" + BUCKET + "/src/");
    assertThat(exception)
        .hasMessageThat()
        .contains("polling rename of folder gs://" + BUCKET + "/src/ to gs://" + BUCKET + "/dst/");
    assertThat(exception).hasMessageThat().contains("the rename may still complete on the server");
    assertThat(exception).hasCauseThat().isSameInstanceAs(permissionDenied);
  }

  @Test
  void translateRenameFolderPollingException_unauthenticated_returnsAccessDeniedForSource() {
    UnauthenticatedException unauthenticated = Mockito.mock(UnauthenticatedException.class);

    IOException exception =
        GcsExceptionUtil.translateRenameFolderPollingException(
            unauthenticated,
            renameFolderId("src/"),
            renameFolderId("dst/"),
            /* operationName= */ null);

    assertThat(exception).isInstanceOf(AccessDeniedException.class);
    assertThat(((AccessDeniedException) exception).getFile()).isEqualTo("gs://" + BUCKET + "/src/");
    assertThat(exception).hasCauseThat().isSameInstanceAs(unauthenticated);
  }

  @Test
  void translateRenameFolderPollingException_sourceWithGeneration_reportsWithoutGeneration() {
    GcsItemId srcFolderId =
        GcsItemId.builder()
            .setBucketName(BUCKET)
            .setObjectName("src/")
            .setContentGeneration(7L)
            .build();

    IOException exception =
        GcsExceptionUtil.translateRenameFolderPollingException(
            Mockito.mock(PermissionDeniedException.class),
            srcFolderId,
            renameFolderId("dst/"),
            /* operationName= */ null);

    assertThat(((AccessDeniedException) exception).getFile()).isEqualTo("gs://" + BUCKET + "/src/");
    assertThat(exception).hasMessageThat().doesNotContain("#7");
  }

  @Test
  void translateRenameFolderPollingException_nullCause_returnsGenericIOExceptionWithoutCause() {
    IOException exception =
        GcsExceptionUtil.translateRenameFolderPollingException(
            /* cause= */ null,
            renameFolderId("src/"),
            renameFolderId("dst/"),
            /* operationName= */ null);

    assertThat(exception.getClass()).isEqualTo(IOException.class);
    assertThat(exception).hasCauseThat().isNull();
  }

  @Test
  void translateRenameFolderPollingException_operationName_namesOperationInMessage() {
    String operationName = "projects/_/buckets/" + BUCKET + "/operations/rename-1";

    IOException exception =
        GcsExceptionUtil.translateRenameFolderPollingException(
            Mockito.mock(NotFoundException.class),
            renameFolderId("src/"),
            renameFolderId("dst/"),
            operationName);

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo(
            "Failed while polling rename of folder gs://"
                + BUCKET
                + "/src/ to gs://"
                + BUCKET
                + "/dst/; the rename may still complete on the server (operation: "
                + operationName
                + ")");
  }

  @Test
  void translateRenameFolderPollingException_permissionDeniedWithOperationName_namesOperation() {
    String operationName = "projects/_/buckets/" + BUCKET + "/operations/rename-1";
    PermissionDeniedException permissionDenied = Mockito.mock(PermissionDeniedException.class);
    Mockito.when(permissionDenied.getMessage()).thenReturn("Permission denied");

    IOException exception =
        GcsExceptionUtil.translateRenameFolderPollingException(
            permissionDenied, renameFolderId("src/"), renameFolderId("dst/"), operationName);

    assertThat(exception)
        .hasMessageThat()
        .contains(
            "(the rename may still complete on the server) (operation: "
                + operationName
                + "): Permission denied");
  }

  private static GcsItemId renameFolderId(String objectName) {
    return GcsItemId.builder().setBucketName(BUCKET).setObjectName(objectName).build();
  }

  @Test
  void constructor_isPrivate() throws Exception {
    Constructor<GcsExceptionUtil> constructor = GcsExceptionUtil.class.getDeclaredConstructor();

    assertThat(Modifier.isPrivate(constructor.getModifiers())).isTrue();
  }

  @Test
  void operationNameSuffix_operationName_returnsNameInParentheses() {
    String suffix = GcsExceptionUtil.operationNameSuffix("projects/_/buckets/b/operations/op-1");

    assertThat(suffix).isEqualTo(" (operation: projects/_/buckets/b/operations/op-1)");
  }

  @Test
  void operationNameSuffix_nullOperationName_returnsEmptyString() {
    String suffix = GcsExceptionUtil.operationNameSuffix(/* operationName= */ null);

    assertThat(suffix).isEmpty();
  }

  @Test
  void operationNameSuffix_emptyOperationName_returnsEmptyString() {
    String suffix = GcsExceptionUtil.operationNameSuffix("");

    assertThat(suffix).isEmpty();
  }

  private static GcsItemId objectId(Long generation) {
    GcsItemId.Builder b = GcsItemId.builder().setBucketName(BUCKET).setObjectName(NAME);
    return (generation == null ? b : b.setContentGeneration(generation)).build();
  }

  @Test
  void translateDeleteObjectException_unauthorized_returnsAccessDeniedException() {
    StorageException deniedCause = new StorageException(401, "Unauthorized");

    IOException e = GcsExceptionUtil.translateDeleteObjectException(deniedCause, objectId(null));

    assertThat(e).isInstanceOf(AccessDeniedException.class);
    assertThat(((AccessDeniedException) e).getFile()).isEqualTo("gs://test-bucket/test-object");
    assertThat(e).hasMessageThat().contains("Access denied during object deletion");
    assertThat(e).hasCauseThat().isSameInstanceAs(deniedCause);
  }

  @Test
  void translateDeleteObjectException_forbiddenWithGeneration_setsFileWithoutGeneration() {
    StorageException deniedCause = new StorageException(403, "Forbidden");

    IOException e = GcsExceptionUtil.translateDeleteObjectException(deniedCause, objectId(123L));

    assertThat(e).isInstanceOf(AccessDeniedException.class);
    assertThat(((AccessDeniedException) e).getFile()).isEqualTo("gs://test-bucket/test-object");
  }

  @Test
  void translateDeleteObjectException_preconditionFailedWithGeneration_reportsMismatch() {
    IOException e =
        GcsExceptionUtil.translateDeleteObjectException(
            new StorageException(412, "Precondition Failed"), objectId(1234L));

    assertThat(e).isNotInstanceOf(FileAlreadyExistsException.class);
    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Generation mismatch for object gs://test-bucket/test-object."
                + " Concurrent modification detected.");
  }

  private static Stream<Arguments> deleteObjectGenericFailures() {
    return Stream.of(
        Arguments.of(new StorageException(409, "Retention hold"), null),
        Arguments.of(new StorageException(412, "Precondition Failed"), null),
        Arguments.of(new StorageException(412, "Precondition Failed"), 0L),
        Arguments.of(new StorageException(500, "Internal Error"), null));
  }

  @ParameterizedTest
  @MethodSource("deleteObjectGenericFailures")
  void translateDeleteObjectException_otherFailure_returnsGenericIOException(
      StorageException cause, Long generation) {
    IOException e = GcsExceptionUtil.translateDeleteObjectException(cause, objectId(generation));

    assertThat(e).isNotInstanceOf(FileAlreadyExistsException.class);
    assertThat(e).hasMessageThat().startsWith("Failed to delete object: gs://test-bucket/");
    assertThat(e).hasCauseThat().isSameInstanceAs(cause);
  }

  @Test
  void translateDeleteBucketException_notFound_returnsBucketNotFoundException() {
    StorageException notFoundCause = new StorageException(404, "Bucket not found");

    IOException e = GcsExceptionUtil.translateDeleteBucketException(notFoundCause, BUCKET);

    assertThat(e).isInstanceOf(FileNotFoundException.class);
    assertThat(e).hasMessageThat().isEqualTo("Bucket not found: " + BUCKET);
    assertThat(e).hasCauseThat().isSameInstanceAs(notFoundCause);
  }

  @Test
  void translateDeleteBucketException_forbidden_returnsAccessDeniedException() {
    StorageException deniedCause = new StorageException(403, "Forbidden");

    IOException e = GcsExceptionUtil.translateDeleteBucketException(deniedCause, BUCKET);

    assertThat(e).isInstanceOf(AccessDeniedException.class);
    assertThat(((AccessDeniedException) e).getFile()).isEqualTo("gs://" + BUCKET);
    assertThat(e).hasMessageThat().contains("Access denied during bucket deletion");
    assertThat(e).hasCauseThat().isSameInstanceAs(deniedCause);
  }

  private static Stream<StorageException> deleteBucketNotEmptyFailures() {
    return Stream.of(
        new StorageException(409, "The bucket you tried to delete is not empty."),
        new StorageException(412, "Bucket is not empty"),
        new StorageException(
            400, "Bucket NOT EMPTY", Mockito.mock(FailedPreconditionException.class)));
  }

  @ParameterizedTest
  @MethodSource("deleteBucketNotEmptyFailures")
  void translateDeleteBucketException_bucketNotEmpty_returnsDirectoryNotEmptyException(
      StorageException cause) {
    IOException e = GcsExceptionUtil.translateDeleteBucketException(cause, BUCKET);

    assertThat(e).isInstanceOf(DirectoryNotEmptyException.class);
    assertThat(((DirectoryNotEmptyException) e).getFile()).isEqualTo("gs://" + BUCKET);
    assertThat(e).hasCauseThat().isSameInstanceAs(cause);
  }

  private static Stream<StorageException> deleteBucketGenericFailures() {
    return Stream.of(
        new StorageException(409, "Conflict"),
        new StorageException(409, null),
        new StorageException(400, "Failed", Mockito.mock(FailedPreconditionException.class)),
        new StorageException(500, "Internal error (not empty)"));
  }

  @ParameterizedTest
  @MethodSource("deleteBucketGenericFailures")
  void translateDeleteBucketException_otherFailure_returnsGenericIOException(
      StorageException cause) {
    IOException e = GcsExceptionUtil.translateDeleteBucketException(cause, BUCKET);

    assertThat(e).isNotInstanceOf(FileAlreadyExistsException.class);
    assertThat(e).isNotInstanceOf(DirectoryNotEmptyException.class);
    assertThat(e).hasMessageThat().isEqualTo("Failed to delete bucket: " + BUCKET);
    assertThat(e).hasCauseThat().isSameInstanceAs(cause);
  }
}
