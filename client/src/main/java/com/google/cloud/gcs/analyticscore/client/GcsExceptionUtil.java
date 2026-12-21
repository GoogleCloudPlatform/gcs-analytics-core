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

import static com.google.common.base.Preconditions.checkNotNull;

import com.google.api.gax.rpc.AlreadyExistsException;
import com.google.api.gax.rpc.FailedPreconditionException;
import com.google.api.gax.rpc.NotFoundException;
import com.google.api.gax.rpc.PermissionDeniedException;
import com.google.api.gax.rpc.UnauthenticatedException;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.StorageException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.nio.file.AccessDeniedException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.util.Locale;
import java.util.Optional;
import javax.annotation.Nullable;

/** Centralized utility for classifying GCS transport exceptions. */
class GcsExceptionUtil {

  /** Shared message format so all Not Found failures look identical to callers. */
  private static final String NOT_FOUND_MESSAGE_FORMAT =
      "Location does not exist or generation not found: %s";

  /** Message format for a bucket that does not exist. */
  private static final String BUCKET_NOT_FOUND_MESSAGE_FORMAT = "Bucket not found: %s";

  /** Separator introducing a versioned object's content generation. */
  private static final String GENERATION_SEPARATOR = "#";

  /**
   * Text that identifies a delete of a non-empty bucket in the GCS error message ("The bucket you
   * tried to delete is not empty."). GCS reports this case as JSON 409 with the generic reason
   * {@code conflict}, or as gRPC {@code FAILED_PRECONDITION} without an error reason, so the
   * message is the only signal that separates it from other conflicts. Integration tests guard this
   * match against changes to the server message.
   */
  private static final String BUCKET_NOT_EMPTY_MESSAGE_FRAGMENT = "not empty";

  /**
   * Text that identifies a delete of a non-empty folder in the Storage Control error message ("The
   * folder you tried to delete is not empty."). Storage Control reports this case as {@code
   * FAILED_PRECONDITION} without an error reason, and also uses {@code FAILED_PRECONDITION} for
   * other failures (for example a bucket without hierarchical namespace), so the message is the
   * only signal that separates them.
   */
  private static final String FOLDER_NOT_EMPTY_MESSAGE_FRAGMENT = "not empty";

  private GcsExceptionUtil() {}

  enum ErrorType {
    NOT_FOUND,
    ALREADY_EXISTS,
    PRECONDITION_FAILED,
    ACCESS_DENIED,
    UNKNOWN
  }

  /** Determines the logical error type from a StorageException. */
  static ErrorType getErrorType(StorageException e) {
    switch (e.getCode()) {
      case HttpURLConnection.HTTP_NOT_FOUND: // 404
        return ErrorType.NOT_FOUND;
      case HttpURLConnection.HTTP_CONFLICT: // 409
        return ErrorType.ALREADY_EXISTS;
      case HttpURLConnection.HTTP_PRECON_FAILED: // 412
        return ErrorType.PRECONDITION_FAILED;
      case HttpURLConnection.HTTP_FORBIDDEN: // 403
      case HttpURLConnection.HTTP_UNAUTHORIZED: // 401
        return ErrorType.ACCESS_DENIED;
      default:
        return ErrorType.UNKNOWN;
    }
  }

  /** Extracts a StorageException from a Throwable if present directly or as a cause. */
  static Optional<StorageException> getStorageException(Throwable t) {
    if (t instanceof StorageException) {
      return Optional.of((StorageException) t);
    }
    if (t instanceof IOException && t.getCause() instanceof StorageException) {
      return Optional.of((StorageException) t.getCause());
    }
    return Optional.empty();
  }

  /**
   * Translates a generic Exception, handling unwrapped StorageExceptions for no-overwrite
   * scenarios.
   */
  static IOException translateException(Exception e, String context, BlobId blobId, long position) {
    return getStorageException(e)
        .map(se -> translateCommon(se, context, blobId, position, getErrorType(se)))
        .orElseGet(() -> translateGenericException(e, context, blobId, position));
  }

  /**
   * Translates a generic Exception, deciding between overwrite and no-overwrite scenarios based on
   * the provided GcsWriteOptions.
   *
   * <p>The returned exception holds no resumable upload id: see {@link
   * UploadIdRedactor#redact(Exception)}.
   */
  static IOException translateWriteException(
      Exception e, String context, BlobId blobId, long position, GcsWriteOptions writeOptions) {
    Exception redacted = UploadIdRedactor.redact(e);
    boolean overwrite =
        Optional.ofNullable(writeOptions).map(GcsWriteOptions::isOverwriteExisting).orElse(true);
    return getStorageException(redacted)
        .map(
            se -> {
              ErrorType errorType = getErrorType(se);
              if (!overwrite && errorType == ErrorType.PRECONDITION_FAILED) {
                // If overwrite is disabled, a PRECONDITION_FAILED occurs because we enforced
                // a doesNotExist() (generation = 0L) constraint and the object already exists on
                // GCS.
                if (blobId.getGeneration() == null || blobId.getGeneration() <= 0L) {
                  return createFileAlreadyExistsException(formatLocation(blobId), se);
                }
              }
              return translateCommon(se, context, blobId, position, errorType);
            })
        .orElseGet(() -> translateGenericException(redacted, context, blobId, position));
  }

  /** Core helper containing shared translation logic. */
  private static IOException translateCommon(
      StorageException e, String context, BlobId blobId, long position, ErrorType errorType) {
    switch (errorType) {
      case NOT_FOUND:
        return createFileNotFoundException(formatLocation(blobId), e);

      case ACCESS_DENIED:
        return (AccessDeniedException)
            new AccessDeniedException(
                    String.format("gs://%s/%s", blobId.getBucket(), blobId.getName()),
                    null,
                    String.format("Access denied to object during %s: %s", context, e.getMessage()))
                .initCause(e);

      case PRECONDITION_FAILED:
        // A generation mismatch represents a concurrent modification ONLY if a specific,
        // positive target version (generation > 0L) was targeted and failed to match.
        if (blobId.getGeneration() != null && blobId.getGeneration() > 0L) {
          return new IOException(
              String.format(
                  "Generation mismatch for object gs://%s/%s. Concurrent modification detected.",
                  blobId.getBucket(), blobId.getName()),
              e);
        }
        break;

      default:
        break;
    }

    return new IOException(
        String.format(
            "Error during %s to GCS for gs://%s/%s at position %d",
            context, blobId.getBucket(), blobId.getName(), position),
        e);
  }

  private static IOException translateGenericException(
      Exception e, String context, BlobId blobId, long position) {
    if (e instanceof IOException) {
      return (IOException) e;
    }
    return new IOException(
        String.format(
            "Error during %s to GCS for gs://%s/%s at position %d",
            context, blobId.getBucket(), blobId.getName(), position),
        e);
  }

  /**
   * Translates a {@link StorageException} thrown during an item-level or bucket-level operation
   * into the appropriate {@link IOException} subtype ({@link FileNotFoundException}, {@link
   * AccessDeniedException}, {@link FileAlreadyExistsException}, or a generic {@link IOException}
   * with {@code fallbackMessage}).
   */
  static IOException translateStorageException(
      StorageException e, GcsItemId itemId, String fallbackMessage) {
    checkNotNull(e, "StorageException should not be null");
    checkNotNull(itemId, "itemId should not be null");
    String location = formatLocation(itemId);
    switch (getErrorType(e)) {
      case NOT_FOUND:
        return createFileNotFoundException(location, e);
      case ACCESS_DENIED:
        return (AccessDeniedException)
            new AccessDeniedException(location, null, e.getMessage()).initCause(e);
      case ALREADY_EXISTS:
        return createFileAlreadyExistsException(itemId, e);
      default:
        return new IOException(fallbackMessage, e);
    }
  }

  /**
   * Translates a {@link StorageException} thrown during object deletion.
   *
   * <p>Callers handle 404 before calling this method: deleting a missing object is a no-op.
   */
  static IOException translateDeleteObjectException(StorageException e, GcsItemId itemId) {
    checkNotNull(e, "StorageException should not be null");
    checkNotNull(itemId, "itemId should not be null");
    String location = formatLocation(itemId);
    switch (getErrorType(e)) {
      case ACCESS_DENIED:
        // Report the plain object path, without "#<generation>", as
        // AccessDeniedException#getFile().
        return createAccessDeniedException(UriUtil.getStringPath(itemId), "object deletion", e);
      case PRECONDITION_FAILED:
        if (itemId.getContentGeneration().filter(generation -> generation > 0L).isPresent()) {
          return new IOException(
              String.format(
                  "Generation mismatch for object %s. Concurrent modification detected.",
                  UriUtil.getStringPath(itemId)),
              e);
        }
        break;
      default:
        break;
    }
    return new IOException("Failed to delete object: " + location, e);
  }

  /** Translates a {@link StorageException} thrown during bucket deletion. */
  static IOException translateDeleteBucketException(StorageException e, String bucketName) {
    checkNotNull(e, "StorageException should not be null");
    checkNotNull(bucketName, "bucketName should not be null");
    String location = "gs://" + bucketName;
    switch (getErrorType(e)) {
      case NOT_FOUND:
        return createBucketNotFoundException(bucketName, e);
      case ACCESS_DENIED:
        return createAccessDeniedException(location, "bucket deletion", e);
      default:
        if (isBucketNotEmptyException(e)) {
          return (DirectoryNotEmptyException) new DirectoryNotEmptyException(location).initCause(e);
        }
        return new IOException("Failed to delete bucket: " + bucketName, e);
    }
  }

  private static boolean isBucketNotEmptyException(StorageException e) {
    return (e.getCode() == HttpURLConnection.HTTP_CONFLICT
            || e.getCode() == HttpURLConnection.HTTP_PRECON_FAILED
            || e.getCause() instanceof FailedPreconditionException)
        && e.getMessage() != null
        && e.getMessage().toLowerCase(Locale.ROOT).contains(BUCKET_NOT_EMPTY_MESSAGE_FRAGMENT);
  }

  /**
   * Translates a {@link StorageException} thrown while moving the object {@code srcId} to {@code
   * dstId}. Not-found and access-denied errors are reported for the source object.
   *
   * @param e the error returned by GCS
   * @param srcId the object that was being moved
   * @param dstId the new name of the object
   * @return a {@link FileNotFoundException} for a 404, an {@link AccessDeniedException} for a 401
   *     or 403, a {@link FileAlreadyExistsException} for a 412 when the only precondition sent was
   *     a {@code 0} destination generation, and a generic {@link IOException} otherwise
   */
  static IOException translateMoveObjectException(
      StorageException e, GcsItemId srcId, GcsItemId dstId) {
    checkNotNull(e, "StorageException should not be null");
    checkNotNull(srcId, "srcId should not be null");
    checkNotNull(dstId, "dstId should not be null");
    String failureMessage =
        String.format(
            "Failed to move %s to %s", UriUtil.getStringPath(srcId), UriUtil.getStringPath(dstId));
    switch (getErrorType(e)) {
      case NOT_FOUND:
        return createFileNotFoundException(formatLocation(srcId), e);
      case ACCESS_DENIED:
        // Report the plain object path, without "#<generation>", as AccessDeniedException#getFile.
        return createAccessDeniedException(UriUtil.getStringPath(srcId), "object move", e);
      case PRECONDITION_FAILED:
        // Without a source generation, a 0 destination generation is the only precondition sent.
        if (srcId.getContentGeneration().isEmpty()
            && dstId.getContentGeneration().equals(Optional.of(0L))) {
          return createFileAlreadyExistsException(dstId, "Move destination already exists", e);
        }
        return new IOException(failureMessage + ": generation precondition failed", e);
      default:
        // 409 also covers gRPC ABORTED, so it does not mean that the destination exists.
        return new IOException(failureMessage, e);
    }
  }

  /**
   * Translates an exception thrown by the Storage Control API during folder deletion, mapping
   * non-empty {@link FailedPreconditionException} failures to {@link DirectoryNotEmptyException}
   * with the original exception preserved as its cause.
   */
  static IOException translateDeleteFolderException(Exception e, GcsItemId itemId) {
    checkNotNull(e, "Exception should not be null");
    checkNotNull(itemId, "itemId should not be null");
    String location = formatLocation(itemId);
    if (e instanceof FailedPreconditionException && isFolderNotEmptyException(e)) {
      return (DirectoryNotEmptyException) new DirectoryNotEmptyException(location).initCause(e);
    }
    return translateControlException(e, itemId, "Failed to delete folder: " + location);
  }

  private static boolean isFolderNotEmptyException(Exception e) {
    String message = e.getMessage();
    return message != null
        && message.toLowerCase(Locale.ROOT).contains(FOLDER_NOT_EMPTY_MESSAGE_FRAGMENT);
  }

  /**
   * Translates a failure of a Storage Control recursive folder delete into the appropriate {@link
   * IOException}.
   *
   * <p>Callers handle {@link NotFoundException} before calling this method: deleting a missing
   * folder is a no-op. Folders have no content generation, so the folder is reported without one.
   *
   * @param cause the failure, thrown when the delete was started or carried by its long-running
   *     operation; {@code null} and non-{@link Exception} causes become a generic {@link
   *     IOException}
   * @param folderId the folder that was being deleted
   */
  static IOException translateDeleteFolderRecursiveException(
      @Nullable Throwable cause, GcsItemId folderId) {
    checkNotNull(folderId, "folderId should not be null");
    String failureMessage =
        "Failed to delete folder recursively: " + UriUtil.getStringPath(folderId);
    if (!(cause instanceof Exception)) {
      return new IOException(failureMessage, cause);
    }
    GcsItemId.Builder folderIdWithoutGeneration =
        GcsItemId.builder().setBucketName(folderId.getBucketName());
    folderId.getObjectName().ifPresent(folderIdWithoutGeneration::setObjectName);
    return translateControlException(
        (Exception) cause, folderIdWithoutGeneration.build(), failureMessage);
  }

  /**
   * Translates a failure while polling the long-running operation of a recursive folder delete.
   *
   * <p>Once the server accepts {@code DeleteFolderRecursive}, polling calls {@code
   * google.longrunning.Operations.GetOperation}. Per AIP-151, a {@code NOT_FOUND} from {@code
   * GetOperation} means the operation resource (or bucket) was not found rather than {@code
   * folderId} being missing (operation failures arrive in {@code Operation.error} on an {@code OK}
   * poll), so {@link NotFoundException} maps to a generic {@link IOException} rather than a no-op.
   *
   * @param cause the polling failure; {@code null} and non-{@link Exception} causes become a
   *     generic {@link IOException}
   * @param folderId the folder that was being deleted
   * @param operationName the name of the long-running operation, which the message then names, or
   *     {@code null} if it is not known
   */
  static IOException translateDeleteFolderRecursivePollingException(
      @Nullable Throwable cause, GcsItemId folderId, @Nullable String operationName) {
    checkNotNull(folderId, "folderId should not be null");
    String location = UriUtil.getStringPath(folderId);
    return translateFolderOperationPollingException(
        cause, location, "recursive deletion of folder " + location, "delete", operationName);
  }

  /**
   * Translates an exception thrown by the Storage Control API into the appropriate {@link
   * IOException} subtype ({@link FileAlreadyExistsException}, {@link FileNotFoundException}, {@link
   * AccessDeniedException}, or a generic {@link IOException} with {@code fallbackMessage}).
   */
  static IOException translateControlException(
      Exception e, GcsItemId itemId, String fallbackMessage) {
    checkNotNull(e, "Exception should not be null");
    checkNotNull(itemId, "itemId should not be null");
    if (e instanceof IOException) {
      return (IOException) e;
    }
    String location = formatLocation(itemId);
    if (e instanceof AlreadyExistsException) {
      return createFileAlreadyExistsException(itemId, e);
    }
    if (e instanceof NotFoundException) {
      return createFileNotFoundException(
          location,
          new StorageException(
              HttpURLConnection.HTTP_NOT_FOUND, String.format("Object %s not found", location), e));
    }
    if (e instanceof PermissionDeniedException || e instanceof UnauthenticatedException) {
      return (AccessDeniedException)
          new AccessDeniedException(location, null, e.getMessage()).initCause(e);
    }
    return new IOException(fallbackMessage, e);
  }

  /**
   * Translates a failure of a Storage Control folder rename into the appropriate {@link
   * IOException}.
   *
   * <p>An {@link AlreadyExistsException} is reported for the destination folder; every other
   * failure is reported for the source folder. Folders have no content generation, so both are
   * reported without one.
   *
   * @param cause the failure, thrown when the rename was started or carried by its long-running
   *     operation; {@code null} and non-{@link Exception} causes become a generic {@link
   *     IOException}
   * @param srcFolderId the folder that was being renamed
   * @param dstFolderId the new name of the folder
   */
  static IOException translateRenameFolderException(
      @Nullable Throwable cause, GcsItemId srcFolderId, GcsItemId dstFolderId) {
    checkNotNull(srcFolderId, "srcFolderId should not be null");
    checkNotNull(dstFolderId, "dstFolderId should not be null");
    String failureMessage =
        String.format(
            "Failed to rename folder %s to %s",
            UriUtil.getStringPath(srcFolderId), UriUtil.getStringPath(dstFolderId));
    if (!(cause instanceof Exception)) {
      return new IOException(failureMessage, cause);
    }
    // ALREADY_EXISTS refers to the destination; every other failure is reported for the source.
    GcsItemId folderId = cause instanceof AlreadyExistsException ? dstFolderId : srcFolderId;
    GcsItemId.Builder folderIdWithoutGeneration =
        GcsItemId.builder().setBucketName(folderId.getBucketName());
    folderId.getObjectName().ifPresent(folderIdWithoutGeneration::setObjectName);
    return translateControlException(
        (Exception) cause, folderIdWithoutGeneration.build(), failureMessage);
  }

  /**
   * Translates a failure while polling the long-running operation of a folder rename.
   *
   * <p>Once the server accepts {@code RenameFolder}, polling calls {@code
   * google.longrunning.Operations.GetOperation}. Per AIP-151, a {@code NOT_FOUND} from {@code
   * GetOperation} means the operation resource (or bucket) was not found rather than {@code
   * srcFolderId} being missing (operation failures arrive in {@code Operation.error} on an {@code
   * OK} poll), so {@link NotFoundException} maps to a generic {@link IOException} instead of {@link
   * FileNotFoundException}.
   *
   * @param cause the polling failure; {@code null} and non-{@link Exception} causes become a
   *     generic {@link IOException}
   * @param srcFolderId the folder that was being renamed
   * @param dstFolderId the new name of the folder
   * @param operationName the name of the long-running operation, which the message then names, or
   *     {@code null} if it is not known
   */
  static IOException translateRenameFolderPollingException(
      @Nullable Throwable cause,
      GcsItemId srcFolderId,
      GcsItemId dstFolderId,
      @Nullable String operationName) {
    checkNotNull(srcFolderId, "srcFolderId should not be null");
    checkNotNull(dstFolderId, "dstFolderId should not be null");
    String srcLocation = UriUtil.getStringPath(srcFolderId);
    String dstLocation = UriUtil.getStringPath(dstFolderId);
    return translateFolderOperationPollingException(
        cause,
        srcLocation,
        String.format("rename of folder %s to %s", srcLocation, dstLocation),
        "rename",
        operationName);
  }

  /**
   * Translates a failure while polling the long-running operation of a folder operation, for {@link
   * #translateRenameFolderPollingException} and {@link
   * #translateDeleteFolderRecursivePollingException}.
   *
   * <p>A permission error becomes an {@link AccessDeniedException} for {@code location}. Every
   * other failure, including {@link NotFoundException}, becomes a generic {@link IOException}. Both
   * messages say that the operation may still complete on the server.
   *
   * @param cause the polling failure, or {@code null} if it is not known
   * @param location the {@code gs://} path of the folder that a permission error is reported for
   * @param operation what was being polled, for example {@code "rename of folder gs://b/a/ to
   *     gs://b/c/"}
   * @param action the name of the action that may still complete, for example {@code "rename"}
   * @param operationName the name of the long-running operation, which the message then names, or
   *     {@code null} if it is not known
   */
  private static IOException translateFolderOperationPollingException(
      @Nullable Throwable cause,
      String location,
      String operation,
      String action,
      @Nullable String operationName) {
    String operationSuffix = operationNameSuffix(operationName);
    if (cause instanceof PermissionDeniedException || cause instanceof UnauthenticatedException) {
      return createAccessDeniedException(
          location,
          String.format(
              "polling %s (the %s may still complete on the server)%s",
              operation, action, operationSuffix),
          cause);
    }
    return new IOException(
        String.format(
            "Failed while polling %s; the %s may still complete on the server%s",
            operation, action, operationSuffix),
        cause);
  }

  /**
   * Creates a {@link FileAlreadyExistsException} for the given {@link GcsItemId}, setting {@link
   * FileAlreadyExistsException#getFile()} to the formatted {@code gs://} URI and attaching {@code
   * cause}.
   *
   * @param itemId the GCS item identifier that already exists
   * @param cause the underlying exception that triggered the conflict
   * @return a FileAlreadyExistsException with {@code getFile()} set to the formatted location
   */
  static FileAlreadyExistsException createFileAlreadyExistsException(
      GcsItemId itemId, Exception cause) {
    checkNotNull(itemId, "itemId should not be null");
    checkNotNull(cause, "cause should not be null");
    return createFileAlreadyExistsException(formatLocation(itemId), cause);
  }

  /**
   * Creates a {@link FileAlreadyExistsException} when creating {@code itemId} fails because {@code
   * conflictingItemId} already exists, setting {@link FileAlreadyExistsException#getFile()} and
   * {@link FileAlreadyExistsException#getOtherFile()} to their {@code gs://} URI strings.
   *
   * @param itemId the target GCS item identifier being created
   * @param conflictingItemId the existing GCS item identifier that conflicts with {@code itemId}
   * @param reason human-readable reason describing the conflict
   * @return a FileAlreadyExistsException with {@code getFile()} and {@code getOtherFile()}
   *     populated
   */
  static FileAlreadyExistsException createFileAlreadyExistsException(
      GcsItemId itemId, GcsItemId conflictingItemId, String reason) {
    checkNotNull(itemId, "itemId should not be null");
    checkNotNull(conflictingItemId, "conflictingItemId should not be null");
    return new FileAlreadyExistsException(
        UriUtil.getStringPath(itemId), UriUtil.getStringPath(conflictingItemId), reason);
  }

  /**
   * Creates a {@link FileAlreadyExistsException} for {@code itemId} with an explicit {@code
   * reason}, setting {@link FileAlreadyExistsException#getFile()} to its {@code gs://} URI string
   * and attaching {@code cause}.
   *
   * @param itemId the GCS item identifier that could not be created
   * @param reason human-readable reason describing the conflict
   * @param cause the underlying exception that triggered the conflict
   * @return a FileAlreadyExistsException with {@code getFile()}, {@code getReason()}, and the cause
   *     set
   */
  static FileAlreadyExistsException createFileAlreadyExistsException(
      GcsItemId itemId, String reason, Exception cause) {
    checkNotNull(itemId, "itemId should not be null");
    checkNotNull(cause, "cause should not be null");
    FileAlreadyExistsException exception =
        new FileAlreadyExistsException(UriUtil.getStringPath(itemId), null, reason);
    exception.initCause(cause);
    return exception;
  }

  private static FileAlreadyExistsException createFileAlreadyExistsException(
      String location, Exception cause) {
    FileAlreadyExistsException exception =
        new FileAlreadyExistsException(location, null, cause.getMessage());
    exception.initCause(cause);
    return exception;
  }

  /**
   * Creates a {@link FileNotFoundException} with an attached synthetic {@link StorageException}
   * with HTTP status code 404 as its cause.
   *
   * @param itemId the GCS item identifier that was not found
   * @return a FileNotFoundException wrapping a 404 StorageException
   */
  static FileNotFoundException createFileNotFoundException(GcsItemId itemId) {
    checkNotNull(itemId, "itemId should not be null");
    String location = formatLocation(itemId);
    // Callers classify Not Found failures by unwrapping the cause via
    // getStorageException()/getErrorType(), so attach a synthetic 404
    // StorageException.
    return createFileNotFoundException(
        location,
        new StorageException(
            HttpURLConnection.HTTP_NOT_FOUND, String.format("Object %s not found", location)));
  }

  /**
   * Creates a {@link FileNotFoundException} for the given location.
   *
   * @param location the location URI string that was not found
   * @return a FileNotFoundException wrapping a 404 StorageException
   */
  private static FileNotFoundException createFileNotFoundException(
      String location, StorageException cause) {
    return (FileNotFoundException)
        new FileNotFoundException(String.format(NOT_FOUND_MESSAGE_FORMAT, location))
            .initCause(cause);
  }

  /**
   * Creates a {@link FileNotFoundException} for a bucket that does not exist, attaching a synthetic
   * 404 {@link StorageException} as its cause.
   *
   * @param bucketName the name of the bucket that was not found
   * @return a FileNotFoundException wrapping a 404 StorageException
   */
  static FileNotFoundException createBucketNotFoundException(String bucketName) {
    checkNotNull(bucketName, "bucketName should not be null");
    return createBucketNotFoundException(
        bucketName,
        new StorageException(
            HttpURLConnection.HTTP_NOT_FOUND,
            String.format(BUCKET_NOT_FOUND_MESSAGE_FORMAT, bucketName)));
  }

  /**
   * Creates a {@link FileNotFoundException} for a bucket that does not exist, keeping the 404
   * {@link StorageException} returned by GCS as its cause.
   *
   * @param bucketName the name of the bucket that was not found
   * @param cause the 404 StorageException returned by GCS
   * @return a FileNotFoundException with the given StorageException as its cause
   */
  static FileNotFoundException createBucketNotFoundException(
      String bucketName, StorageException cause) {
    checkNotNull(bucketName, "bucketName should not be null");
    checkNotNull(cause, "cause should not be null");
    return (FileNotFoundException)
        new FileNotFoundException(String.format(BUCKET_NOT_FOUND_MESSAGE_FORMAT, bucketName))
            .initCause(cause);
  }

  /**
   * Creates a {@link FileNotFoundException} for a bucket that does not exist, wrapping a Storage
   * Control {@link NotFoundException} inside a synthetic 404 {@link StorageException} as its cause.
   *
   * @param bucketName the name of the bucket that was not found
   * @param cause the Storage Control NotFoundException returned by GCS
   * @return a FileNotFoundException whose cause is a 404 StorageException chaining to {@code cause}
   */
  static FileNotFoundException createBucketNotFoundException(
      String bucketName, NotFoundException cause) {
    checkNotNull(bucketName, "bucketName should not be null");
    checkNotNull(cause, "cause should not be null");
    return createBucketNotFoundException(
        bucketName,
        new StorageException(
            HttpURLConnection.HTTP_NOT_FOUND,
            String.format(BUCKET_NOT_FOUND_MESSAGE_FORMAT, bucketName),
            cause));
  }

  /**
   * Creates an {@link AccessDeniedException} for a 401 or 403 returned by GCS, keeping the original
   * error as its cause.
   *
   * @param location the {@code gs://} path that was being accessed
   * @param context the operation that was denied, for example {@code "bucket lookup"}
   * @param cause the 401 or 403 error returned by GCS
   * @return an AccessDeniedException with the given error as its cause
   */
  static AccessDeniedException createAccessDeniedException(
      String location, String context, Throwable cause) {
    checkNotNull(location, "location should not be null");
    checkNotNull(cause, "cause should not be null");
    return (AccessDeniedException)
        new AccessDeniedException(
                location,
                null,
                String.format("Access denied during %s: %s", context, cause.getMessage()))
            .initCause(cause);
  }

  /**
   * Returns the text that names a long-running operation at the end of an error message, so that an
   * operation that may still be running on the server can be looked up.
   *
   * @param operationName the name of the long-running operation, or {@code null} if it is not known
   * @return {@code " (operation: <operationName>)"}, or an empty string if {@code operationName} is
   *     {@code null} or empty
   */
  static String operationNameSuffix(@Nullable String operationName) {
    if (operationName == null || operationName.isEmpty()) {
      return "";
    }
    return " (operation: " + operationName + ")";
  }

  private static String formatLocation(GcsItemId itemId) {
    return UriUtil.getStringPath(itemId)
        + itemId
            .getContentGeneration()
            .map(generation -> GENERATION_SEPARATOR + generation)
            .orElse("");
  }

  private static String formatLocation(BlobId blobId) {
    GcsItemId.Builder itemId =
        GcsItemId.builder().setBucketName(blobId.getBucket()).setObjectName(blobId.getName());
    if (blobId.getGeneration() != null && blobId.getGeneration() > 0L) {
      itemId.setContentGeneration(blobId.getGeneration());
    }
    return formatLocation(itemId.build());
  }
}
