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

import static com.google.common.base.Preconditions.checkNotNull;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.Arrays;
import java.util.Optional;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Shared helpers for moving objects with lost-response retry recovery during rename operations. */
final class RenameUtil {

  private static final Logger LOG = LoggerFactory.getLogger(RenameUtil.class);

  private RenameUtil() {}

  /**
   * Moves {@code srcItemInfo} to {@code dstId} with {@code dstGen=0L} (enabling GCS SDK retries and
   * overwrite protection) and recovers from lost-response retries when destination checksum
   * verification proves the earlier attempt already moved the object.
   */
  static void moveObjectWithRetryRecovery(
      GcsClient gcsClient, GcsItemInfo srcItemInfo, GcsItemId dstId) throws IOException {
    checkNotNull(gcsClient, "gcsClient should not be null");
    checkNotNull(srcItemInfo, "srcItemInfo should not be null");
    checkNotNull(dstId, "dstId should not be null");

    GcsItemId srcIdWithoutGen = UriUtil.withoutContentGeneration(srcItemInfo.getItemId());
    Optional<Long> srcGeneration =
        srcItemInfo
            .getContentGeneration()
            .or(() -> srcItemInfo.getItemId().getContentGeneration())
            .filter(gen -> gen > 0L);
    GcsItemId.Builder srcIdBuilder =
        GcsItemId.builder()
            .setBucketName(srcIdWithoutGen.getBucketName())
            .setObjectName(srcIdWithoutGen.getObjectName().get());
    srcGeneration.ifPresent(srcIdBuilder::setContentGeneration);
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
      if (!hasChecksum(srcItemInfo) || Thread.currentThread().isInterrupted()) {
        throw e;
      }
      GcsItemInfo dstInfo = probeForMoveRecovery(gcsClient, dstIdWithoutGen, e);
      if (checksumsMatch(srcItemInfo, dstInfo)) {
        LOG.debug(
            "Recovered from 404 on retried move {} -> {}: destination matches source checksum.",
            srcIdWithoutGen,
            dstIdWithoutGen);
        return;
      }
      throw e;
    } catch (IOException e) {
      if (!isPreconditionFailed(e) || Thread.currentThread().isInterrupted()) {
        throw e;
      }
      // Probe destination and live source even when srcItemInfo lacks checksums (for example CSEK
      // objects): if dst exists while src is unchanged, the 412 came from dst's ifGenerationMatch=0
      // precondition and must be reported as FileAlreadyExistsException. Recovery still requires a
      // verified checksum match when src vanished or changed generation.
      GcsItemInfo dstInfo = probeForMoveRecovery(gcsClient, dstIdWithoutGen, e);
      if (Thread.currentThread().isInterrupted()) {
        throw e;
      }
      Optional<GcsItemInfo> liveSrcInfoOpt;
      try {
        liveSrcInfoOpt = Optional.of(gcsClient.getGcsItemInfo(srcIdWithoutGen));
      } catch (FileNotFoundException ignored) {
        liveSrcInfoOpt = Optional.empty();
      } catch (IOException probeFailure) {
        if (probeFailure instanceof InterruptedIOException
            && Thread.currentThread().isInterrupted()) {
          probeFailure.addSuppressed(e);
          throw probeFailure;
        }
        e.addSuppressed(probeFailure);
        throw e;
      }

      if (liveSrcInfoOpt.isEmpty()) {
        if (hasChecksum(srcItemInfo) && checksumsMatch(srcItemInfo, dstInfo)) {
          LOG.debug(
              "Recovered from 412 on retried move {} -> {}: destination matches source checksum and"
                  + " source no longer exists.",
              srcIdWithoutGen,
              dstIdWithoutGen);
          return;
        }
        throw e;
      }

      GcsItemInfo liveSrcInfo = liveSrcInfoOpt.get();
      Optional<Long> liveSrcGen =
          liveSrcInfo
              .getContentGeneration()
              .or(() -> liveSrcInfo.getItemId().getContentGeneration())
              .filter(gen -> gen > 0L);
      if (srcGeneration.isPresent() && liveSrcGen.equals(srcGeneration)) {
        throw GcsExceptionUtil.createFileAlreadyExistsException(
            dstIdWithoutGen, "Move destination already exists", e);
      }
      if (srcGeneration.isPresent()
          && liveSrcGen.isPresent()
          && !srcGeneration.get().equals(liveSrcGen.get())
          && hasChecksum(srcItemInfo)
          && checksumsMatch(srcItemInfo, dstInfo)) {
        LOG.debug(
            "Recovered from 412 on retried move {} -> {}: destination matches source checksum"
                + " and source generation changed ({} -> {}).",
            srcIdWithoutGen,
            dstIdWithoutGen,
            srcGeneration.get(),
            liveSrcGen.get());
        return;
      }
      throw e;
    }
  }

  private static GcsItemInfo probeForMoveRecovery(
      GcsClient gcsClient, GcsItemId itemId, IOException originalFailure) throws IOException {
    try {
      return gcsClient.getGcsItemInfo(itemId);
    } catch (IOException probeFailure) {
      if (probeFailure instanceof InterruptedIOException
          && Thread.currentThread().isInterrupted()) {
        probeFailure.addSuppressed(originalFailure);
        throw probeFailure;
      }
      originalFailure.addSuppressed(probeFailure);
      throw originalFailure;
    }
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
