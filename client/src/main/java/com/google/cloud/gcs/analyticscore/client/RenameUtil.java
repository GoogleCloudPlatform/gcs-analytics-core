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

package com.google.cloud.gcs.analyticscore.client;

import static com.google.cloud.gcs.analyticscore.client.UriUtil.PATH_DELIMITER;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.base.Strings.isNullOrEmpty;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.Arrays;
import java.util.Optional;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Shared helpers for rename operations: validating the arguments of a directory rename, resolving
 * destination paths, and moving objects with lost-response retry recovery.
 */
final class RenameUtil {

  private static final Logger LOG = LoggerFactory.getLogger(RenameUtil.class);

  private RenameUtil() {}

  /** The source and destination of a directory rename, after validation and normalization. */
  static final class NormalizedDirectoryRename {
    private final GcsItemId srcDirId;
    private final GcsItemId dstDirId;

    private NormalizedDirectoryRename(GcsItemId srcDirId, GcsItemId dstDirId) {
      this.srcDirId = srcDirId;
      this.dstDirId = dstDirId;
    }

    /** Returns the source directory ID, without a content generation and ending with a slash. */
    GcsItemId getSrcDirId() {
      return srcDirId;
    }

    /** Returns the destination directory ID, without a content generation, ending with a slash. */
    GcsItemId getDstDirId() {
      return dstDirId;
    }
  }

  /**
   * Validates the arguments of {@link NamespaceStrategy#renameDirectory} and returns both IDs as
   * directory IDs without a content generation. Both namespace strategies call this method, so that
   * flat and hierarchical namespace buckets reject the same arguments.
   *
   * @param srcDirId the directory to rename, with or without a trailing slash
   * @param dstDirId the new name of the directory, with or without a trailing slash
   * @throws NullPointerException if either ID is {@code null}
   * @throws IllegalArgumentException if either ID is not a valid directory ID (see {@link
   *     UriUtil#validateDirectoryItemId}), if the IDs are in different buckets, if both name the
   *     same directory, or if one directory is inside the other
   * @throws IOException if either path has a {@code "."} or {@code ".."} segment
   */
  static NormalizedDirectoryRename validateAndNormalizeDirectoryRename(
      GcsItemId srcDirId, GcsItemId dstDirId) throws IOException {
    checkNotNull(srcDirId, "srcDirId must not be null");
    checkNotNull(dstDirId, "dstDirId must not be null");
    UriUtil.validateDirectoryItemId(srcDirId);
    UriUtil.validateDirectoryItemId(dstDirId);
    checkArgument(
        srcDirId.getBucketName().equals(dstDirId.getBucketName()),
        "Source and destination directories must be in the same bucket: %s, %s",
        srcDirId,
        dstDirId);

    GcsItemId normalizedSrcDir = UriUtil.withoutContentGeneration(srcDirId).toDirectoryId();
    GcsItemId normalizedDstDir = UriUtil.withoutContentGeneration(dstDirId).toDirectoryId();
    if (UriUtil.hasDotSegment(normalizedSrcDir.getObjectName().get())) {
      throw new IOException(
          String.format(
              "Refusing to rename '%s' to '%s': source contains '.' or '..' path segment",
              UriUtil.getStringPath(normalizedSrcDir), UriUtil.getStringPath(normalizedDstDir)));
    }
    if (UriUtil.hasDotSegment(normalizedDstDir.getObjectName().get())) {
      throw new IOException(
          String.format(
              "Refusing to rename '%s' to '%s': destination contains '.' or '..' path segment",
              UriUtil.getStringPath(normalizedSrcDir), UriUtil.getStringPath(normalizedDstDir)));
    }
    checkArgument(
        !normalizedSrcDir.equals(normalizedDstDir),
        "Source and destination directories must differ: %s",
        normalizedSrcDir);
    checkArgument(
        !UriUtil.isSubdirectory(normalizedSrcDir, normalizedDstDir),
        "Cannot rename a directory to a subdirectory of itself: %s -> %s",
        normalizedSrcDir,
        normalizedDstDir);
    // A parent of the source exists whenever the source does, so it can never be a new name. On
    // flat-namespace buckets such a rename would also move objects onto paths of other objects
    // that are still waiting to be moved.
    checkArgument(
        !UriUtil.isSubdirectory(normalizedDstDir, normalizedSrcDir),
        "Cannot rename a directory to one of its parent directories: %s -> %s",
        normalizedSrcDir,
        normalizedDstDir);
    return new NormalizedDirectoryRename(normalizedSrcDir, normalizedDstDir);
  }

  /**
   * Rejects empty, leading-{@code "/"}, consecutive-{@code "//"}, or {@code "."}/{@code ".."}
   * relative child paths when resolving a child under {@code dstDirId}.
   */
  static void validateRelativeChildPath(
      @Nullable String relativePath, GcsItemId srcId, GcsItemId dstDirId) throws IOException {
    if (isNullOrEmpty(relativePath)
        || relativePath.startsWith(PATH_DELIMITER)
        || relativePath.contains(PATH_DELIMITER + PATH_DELIMITER)
        || UriUtil.hasDotSegment(relativePath)) {
      throw new IOException(
          String.format(
              "Refusing to rename '%s': invalid relative path '%s' for destination '%s'",
              UriUtil.getStringPath(srcId), relativePath, UriUtil.getStringPath(dstDirId)));
    }
  }

  /**
   * Resolves a validated relative child path under {@code dstDirId}, appending a trailing {@code
   * "/"} when {@code isDirectory} is {@code true}.
   */
  static GcsItemId resolveChildId(
      GcsItemId dstDirId, String relativePath, GcsItemId srcId, boolean isDirectory)
      throws IOException {
    checkNotNull(dstDirId, "dstDirId should not be null");
    checkArgument(!dstDirId.isRoot(), "Destination directory must not be root: %s", dstDirId);
    validateRelativeChildPath(relativePath, srcId, dstDirId);
    String dstPrefix =
        dstDirId.isBucket() ? "" : UriUtil.toDirectoryPath(dstDirId.getObjectName().orElse(""));
    String targetObjectName = dstPrefix + relativePath;
    if (isDirectory) {
      targetObjectName = UriUtil.toDirectoryPath(targetObjectName);
    }
    return GcsItemId.builder()
        .setBucketName(dstDirId.getBucketName())
        .setObjectName(targetObjectName)
        .build();
  }

  /**
   * Moves {@code srcItemInfo} to {@code dstId} with {@code dstGen=0L} (enabling GCS SDK retries and
   * overwrite protection) and recovers from lost-response retries when destination checksum
   * verification proves the earlier attempt already moved the object.
   *
   * <p>Recovery compares checksums only. Objects with the same content have the same checksums, and
   * all 0-byte objects (such as directory placeholders and empty marker files) share one checksum.
   * Recovery therefore also accepts a destination that another writer created with the same content
   * as the source; the destination holds the same bytes either way.
   *
   * @throws IllegalArgumentException if the item of {@code srcItemInfo} or {@code dstId} is not an
   *     object in a bucket
   */
  static void moveObjectWithRetryRecovery(
      GcsClient gcsClient, GcsItemInfo srcItemInfo, GcsItemId dstId) throws IOException {
    checkNotNull(gcsClient, "gcsClient should not be null");
    checkNotNull(srcItemInfo, "srcItemInfo should not be null");
    checkNotNull(dstId, "dstId should not be null");
    checkArgument(
        srcItemInfo.getItemId().isGcsObject(),
        "Expected a GCS object as the source of a move, but got: %s",
        srcItemInfo.getItemId());
    checkArgument(
        dstId.isGcsObject(),
        "Expected a GCS object as the destination of a move, but got: %s",
        dstId);

    GcsItemId srcIdWithoutGen = UriUtil.withoutContentGeneration(srcItemInfo.getItemId());
    GcsItemId.Builder srcIdBuilder =
        GcsItemId.builder()
            .setBucketName(srcIdWithoutGen.getBucketName())
            .setObjectName(srcIdWithoutGen.getObjectName().get());
    positiveGeneration(srcItemInfo).ifPresent(srcIdBuilder::setContentGeneration);
    GcsItemId srcIdWithGen = srcIdBuilder.build();

    GcsItemId dstIdWithoutGen = UriUtil.withoutContentGeneration(dstId);
    GcsItemId dstIdWithGen0 =
        GcsItemId.builder()
            .setBucketName(dstIdWithoutGen.getBucketName())
            .setObjectName(dstIdWithoutGen.getObjectName().get())
            .setContentGeneration(0L)
            .build();

    if (Thread.currentThread().isInterrupted()) {
      throw new InterruptedIOException(
          "Interrupted before moving " + UriUtil.getStringPath(srcIdWithoutGen));
    }

    try {
      gcsClient.moveObject(srcIdWithGen, dstIdWithGen0);
    } catch (FileNotFoundException e) {
      recoverFromNotFound(gcsClient, srcItemInfo, srcIdWithoutGen, dstIdWithoutGen, e);
    } catch (IOException e) {
      if (!isPreconditionFailed(e)) {
        throw e;
      }
      recoverFromPreconditionFailed(gcsClient, srcItemInfo, srcIdWithoutGen, dstIdWithoutGen, e);
    }
  }

  /**
   * Returns the positive content generation of {@code itemInfo}, taken from its ID or else from the
   * item, as {@link DeleteUtil#itemIdWithPositiveGeneration} does. A generation that is not
   * positive counts as absent on either side, so that it never hides a positive generation on the
   * other side.
   */
  private static Optional<Long> positiveGeneration(GcsItemInfo itemInfo) {
    return DeleteUtil.itemIdWithPositiveGeneration(itemInfo).getContentGeneration();
  }

  /**
   * Handles a 404 from a move. Returns normally if the destination has the checksum of the source,
   * which shows that an earlier attempt of a retried move already moved the object; otherwise
   * rethrows {@code notFound}.
   */
  private static void recoverFromNotFound(
      GcsClient gcsClient,
      GcsItemInfo srcItemInfo,
      GcsItemId srcId,
      GcsItemId dstId,
      FileNotFoundException notFound)
      throws IOException {
    if (!hasChecksum(srcItemInfo) || Thread.currentThread().isInterrupted()) {
      throw notFound;
    }
    GcsItemInfo dstInfo = probeForMoveRecovery(gcsClient, dstId, notFound);
    if (!checksumsMatch(srcItemInfo, dstInfo)) {
      throw notFound;
    }
    LOG.debug(
        "Recovered from 404 on retried move {} -> {}: destination matches source checksum.",
        srcId,
        dstId);
  }

  /**
   * Handles a 412 from a move. Returns normally if the destination has the checksum of the source
   * and the source is gone or has a new generation, which shows that an earlier attempt of a
   * retried move already moved the object. Throws {@link java.nio.file.FileAlreadyExistsException}
   * if the source is unchanged, because the destination then already existed. Otherwise rethrows
   * {@code preconditionFailed}.
   */
  private static void recoverFromPreconditionFailed(
      GcsClient gcsClient,
      GcsItemInfo srcItemInfo,
      GcsItemId srcId,
      GcsItemId dstId,
      IOException preconditionFailed)
      throws IOException {
    if (Thread.currentThread().isInterrupted()) {
      throw preconditionFailed;
    }
    // Probe destination and live source even when srcItemInfo lacks checksums (for example CSEK
    // objects): if dst exists while src is unchanged, the 412 came from dst's ifGenerationMatch=0
    // precondition and must be reported as FileAlreadyExistsException. Recovery still requires a
    // verified checksum match when src vanished or changed generation.
    GcsItemInfo dstInfo = probeForMoveRecovery(gcsClient, dstId, preconditionFailed);
    if (Thread.currentThread().isInterrupted()) {
      throw preconditionFailed;
    }
    Optional<GcsItemInfo> liveSrcInfoOpt;
    try {
      liveSrcInfoOpt = Optional.of(gcsClient.getGcsItemInfo(srcId));
    } catch (FileNotFoundException ignored) {
      liveSrcInfoOpt = Optional.empty();
    } catch (IOException probeFailure) {
      throw failureOfMoveRecoveryProbe(probeFailure, preconditionFailed);
    }

    if (liveSrcInfoOpt.isEmpty()) {
      if (checksumsMatch(srcItemInfo, dstInfo)) {
        LOG.debug(
            "Recovered from 412 on retried move {} -> {}: destination matches source checksum and"
                + " source no longer exists.",
            srcId,
            dstId);
        return;
      }
      throw preconditionFailed;
    }

    Optional<Long> srcGeneration = positiveGeneration(srcItemInfo);
    Optional<Long> liveSrcGen = positiveGeneration(liveSrcInfoOpt.get());
    if (srcGeneration.isPresent() && liveSrcGen.equals(srcGeneration)) {
      throw GcsExceptionUtil.createFileAlreadyExistsException(
          dstId, "Move destination already exists", preconditionFailed);
    }
    if (srcGeneration.isPresent()
        && liveSrcGen.isPresent()
        && !srcGeneration.get().equals(liveSrcGen.get())
        && checksumsMatch(srcItemInfo, dstInfo)) {
      LOG.debug(
          "Recovered from 412 on retried move {} -> {}: destination matches source checksum"
              + " and source generation changed ({} -> {}).",
          srcId,
          dstId,
          srcGeneration.get(),
          liveSrcGen.get());
      return;
    }
    throw preconditionFailed;
  }

  /** Looks up the destination of a failed move. A missing destination is a lookup failure. */
  private static GcsItemInfo probeForMoveRecovery(
      GcsClient gcsClient, GcsItemId itemId, IOException originalFailure) throws IOException {
    try {
      return gcsClient.getGcsItemInfo(itemId);
    } catch (IOException probeFailure) {
      throw failureOfMoveRecoveryProbe(probeFailure, originalFailure);
    }
  }

  /**
   * Returns the exception to throw when a lookup made to recover from {@code originalFailure}
   * fails: {@code originalFailure}, with {@code probeFailure} suppressed. If the lookup was
   * interrupted on a thread that is now interrupted, {@code probeFailure} is returned instead, with
   * {@code originalFailure} suppressed, so that the caller sees the interrupt.
   */
  private static IOException failureOfMoveRecoveryProbe(
      IOException probeFailure, IOException originalFailure) {
    if (probeFailure instanceof InterruptedIOException && Thread.currentThread().isInterrupted()) {
      probeFailure.addSuppressed(originalFailure);
      return probeFailure;
    }
    originalFailure.addSuppressed(probeFailure);
    return originalFailure;
  }

  private static boolean isPreconditionFailed(IOException e) {
    return GcsExceptionUtil.getStorageException(e)
        .map(
            se ->
                GcsExceptionUtil.getErrorType(se) == GcsExceptionUtil.ErrorType.PRECONDITION_FAILED)
        .orElse(false);
  }

  private static boolean hasChecksum(GcsItemInfo itemInfo) {
    return itemInfo
        .getVerificationAttributes()
        .map(attrs -> isNonEmpty(attrs.getCrc32c()) || isNonEmpty(attrs.getMd5hash()))
        .orElse(false);
  }

  private static boolean checksumsMatch(GcsItemInfo srcInfo, GcsItemInfo dstInfo) {
    if (srcInfo.getVerificationAttributes().isEmpty()
        || dstInfo.getVerificationAttributes().isEmpty()) {
      return false;
    }
    VerificationAttributes src = srcInfo.getVerificationAttributes().get();
    VerificationAttributes dst = dstInfo.getVerificationAttributes().get();
    boolean srcHasCrc = isNonEmpty(src.getCrc32c());
    boolean dstHasCrc = isNonEmpty(dst.getCrc32c());
    boolean srcHasMd5 = isNonEmpty(src.getMd5hash());
    boolean dstHasMd5 = isNonEmpty(dst.getMd5hash());
    if (srcHasCrc != dstHasCrc || srcHasMd5 != dstHasMd5) {
      return false;
    }
    if (!srcHasCrc && !srcHasMd5) {
      return false;
    }
    if (srcHasCrc && !Arrays.equals(src.getCrc32c(), dst.getCrc32c())) {
      return false;
    }
    if (srcHasMd5 && !Arrays.equals(src.getMd5hash(), dst.getMd5hash())) {
      return false;
    }
    return true;
  }

  private static boolean isNonEmpty(@Nullable byte[] bytes) {
    return bytes != null && bytes.length > 0;
  }
}
