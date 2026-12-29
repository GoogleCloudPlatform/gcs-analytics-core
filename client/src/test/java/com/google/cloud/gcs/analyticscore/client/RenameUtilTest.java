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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.google.cloud.storage.StorageException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.nio.file.FileAlreadyExistsException;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class RenameUtilTest {

  private static final String TEST_BUCKET = "test-bucket";
  private static final byte[] CRC_A = new byte[] {1, 2, 3, 4};
  private static final byte[] CRC_B = new byte[] {5, 6, 7, 8};
  private static final byte[] MD5_A = new byte[] {9, 10, 11, 12};
  private static final byte[] MD5_B = new byte[] {13, 14, 15, 16};

  private static final GcsItemId MOVE_SRC = itemId("src.txt");
  private static final GcsItemId MOVE_SRC_GEN = itemIdWithGen("src.txt", 10L);
  private static final GcsItemId MOVE_DST = itemId("dst.txt");
  private static final GcsItemId MOVE_DST_GEN_ZERO = itemIdWithGen("dst.txt", 0L);

  @Mock private GcsClient mockClient;

  @Test
  void moveObjectWithRetryRecovery_interruptedBeforeMove_throwsInterruptedIOException() {
    Thread.currentThread().interrupt();

    assertThrowsAndStaysInterrupted(
        InterruptedIOException.class, () -> moveWithRetryRecovery(moveSrcInfo()));

    verifyNoInteractions(mockClient);
  }

  @ParameterizedTest
  @MethodSource("moveFailuresFollowedByProbes")
  void moveObjectWithRetryRecovery_interruptedDuringFailedMove_rethrowsWithoutProbing(
      IOException moveFailure) throws IOException {
    doAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              throw moveFailure;
            })
        .when(mockClient)
        .moveObject(MOVE_SRC_GEN, MOVE_DST_GEN_ZERO);

    IOException thrown =
        assertThrowsAndStaysInterrupted(
            IOException.class, () -> moveWithRetryRecovery(moveSrcInfo()));

    assertThat(thrown).isSameInstanceAs(moveFailure);
    verify(mockClient, never()).getGcsItemInfo(any());
  }

  /** The move failures that recovery probes follow on a thread that is not interrupted. */
  private static Stream<IOException> moveFailuresFollowedByProbes() {
    return Stream.of(
        GcsExceptionUtil.createFileNotFoundException(MOVE_SRC_GEN),
        GcsExceptionUtil.translateMoveObjectException(
            new StorageException(412, "Precondition Failed"), MOVE_SRC_GEN, MOVE_DST_GEN_ZERO));
  }

  @Test
  void moveObjectWithRetryRecovery_serverError_rethrowsWithoutProbing() throws IOException {
    IOException serverError =
        GcsExceptionUtil.translateMoveObjectException(
            new StorageException(500, "Internal Error"), MOVE_SRC_GEN, MOVE_DST_GEN_ZERO);
    doThrow(serverError).when(mockClient).moveObject(MOVE_SRC_GEN, MOVE_DST_GEN_ZERO);

    IOException thrown =
        assertThrows(IOException.class, () -> moveWithRetryRecovery(moveSrcInfo()));

    assertThat(thrown).isSameInstanceAs(serverError);
    verify(mockClient, never()).getGcsItemInfo(any());
  }

  @ParameterizedTest
  @MethodSource("idsThatAreNotObjects")
  void moveObjectWithRetryRecovery_sourceOrDestinationNotAnObject_throwsIllegalArgumentException(
      GcsItemId notAnObject) {
    GcsItemInfo notAnObjectInfo = GcsItemInfo.builder().setItemId(notAnObject).setSize(0L).build();

    IllegalArgumentException srcFailure =
        assertThrows(
            IllegalArgumentException.class,
            () -> RenameUtil.moveObjectWithRetryRecovery(mockClient, notAnObjectInfo, MOVE_DST));
    IllegalArgumentException dstFailure =
        assertThrows(
            IllegalArgumentException.class,
            () -> RenameUtil.moveObjectWithRetryRecovery(mockClient, moveSrcInfo(), notAnObject));

    assertThat(srcFailure).hasMessageThat().contains("source of a move");
    assertThat(dstFailure).hasMessageThat().contains("destination of a move");
    verifyNoInteractions(mockClient);
  }

  /** A bucket ID, and an ID whose object name is present but empty. */
  private static Stream<GcsItemId> idsThatAreNotObjects() {
    return Stream.of(
        GcsItemId.builder().setBucketName(TEST_BUCKET).build(),
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("").build());
  }

  @ParameterizedTest
  @CsvSource({"true, false", "false, true", "true, true"})
  void moveObjectWithRetryRecovery_404AndDestinationHasSameChecksums_recovers(
      boolean hasMd5, boolean hasCrc32c) throws IOException {
    stubMoveSourceNotFound();
    byte[] md5 = hasMd5 ? MD5_A : null;
    byte[] crc32c = hasCrc32c ? CRC_A : null;
    doReturn(itemInfoWithChecksums("dst.txt", 10L, md5, crc32c))
        .when(mockClient)
        .getGcsItemInfo(MOVE_DST);

    moveWithRetryRecovery(itemInfoWithChecksums("src.txt", 10L, md5, crc32c));

    verify(mockClient).getGcsItemInfo(MOVE_DST);
  }

  @ParameterizedTest(name = "[{index}]")
  @MethodSource("checksumMismatches")
  void moveObjectWithRetryRecovery_404AndDestinationChecksumsDiffer_rethrows(
      GcsItemInfo srcInfo, GcsItemInfo dstInfo) throws IOException {
    FileNotFoundException notFound = stubMoveSourceNotFound();
    doReturn(dstInfo).when(mockClient).getGcsItemInfo(MOVE_DST);

    FileNotFoundException thrown =
        assertThrows(FileNotFoundException.class, () -> moveWithRetryRecovery(srcInfo));

    assertThat(thrown).isSameInstanceAs(notFound);
  }

  private static Stream<Arguments> checksumMismatches() {
    return Stream.of(
        // Both checksum values differ.
        Arguments.of(
            objectInfo("src.txt", 10L), itemInfoWithChecksums("dst.txt", 10L, MD5_B, CRC_B)),
        // Only the MD5 values differ.
        Arguments.of(
            objectInfo("src.txt", 10L), itemInfoWithChecksums("dst.txt", 10L, MD5_B, CRC_A)),
        // The destination lacks the MD5 that the source has.
        Arguments.of(
            objectInfo("src.txt", 10L), itemInfoWithChecksums("dst.txt", 10L, null, CRC_A)),
        // The destination lacks the CRC32C that the source has.
        Arguments.of(
            objectInfo("src.txt", 10L), itemInfoWithChecksums("dst.txt", 10L, MD5_A, null)),
        // The destination has an MD5 that the source lacks.
        Arguments.of(
            itemInfoWithChecksums("src.txt", 10L, null, CRC_A), objectInfo("dst.txt", 10L)),
        // The destination has no checksums.
        Arguments.of(
            objectInfo("src.txt", 10L), itemInfoWithChecksums("dst.txt", 10L, null, null)));
  }

  @Test
  void moveObjectWithRetryRecovery_404AndSourceHasNoChecksum_rethrowsWithoutProbing()
      throws IOException {
    FileNotFoundException notFound = stubMoveSourceNotFound();

    FileNotFoundException thrown =
        assertThrows(
            FileNotFoundException.class,
            () -> moveWithRetryRecovery(itemInfoWithChecksums("src.txt", 10L, null, null)));

    assertThat(thrown).isSameInstanceAs(notFound);
    verify(mockClient, never()).getGcsItemInfo(any());
  }

  @ParameterizedTest(name = "[{index}]")
  @MethodSource("emptyVerificationAttributes")
  void moveObjectWithRetryRecovery_404AndSourceHasEmptyChecksums_rethrowsWithoutProbing(
      VerificationAttributes emptyAttrs) throws IOException {
    FileNotFoundException notFound = stubMoveSourceNotFound();
    GcsItemInfo srcInfo = itemInfoWithVerificationAttributes("src.txt", 10L, emptyAttrs);

    FileNotFoundException thrown =
        assertThrows(FileNotFoundException.class, () -> moveWithRetryRecovery(srcInfo));

    assertThat(thrown).isSameInstanceAs(notFound);
    verify(mockClient, never()).getGcsItemInfo(any());
  }

  @ParameterizedTest
  @MethodSource("probeFailuresWithoutInterrupt")
  void moveObjectWithRetryRecovery_404AndDestinationProbeFails_rethrowsWithProbeFailureSuppressed(
      IOException probeFailure) throws IOException {
    FileNotFoundException notFound = stubMoveSourceNotFound();
    doThrow(probeFailure).when(mockClient).getGcsItemInfo(MOVE_DST);

    FileNotFoundException thrown =
        assertThrows(FileNotFoundException.class, () -> moveWithRetryRecovery(moveSrcInfo()));

    assertThat(thrown).isSameInstanceAs(notFound);
    assertThat(thrown.getSuppressed()).asList().containsExactly(probeFailure);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
  }

  /** Probe failures of a thread that was not interrupted, including a timeout. */
  private static Stream<IOException> probeFailuresWithoutInterrupt() {
    return Stream.of(
        new IOException("probe failed"), new SocketTimeoutException("probe timed out"));
  }

  @Test
  void moveObjectWithRetryRecovery_404AndInterruptedInDestinationProbe_throwsProbeFailure()
      throws IOException {
    FileNotFoundException notFound = stubMoveSourceNotFound();
    InterruptedIOException probeInterrupted = new InterruptedIOException("probe interrupted");
    doAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              throw probeInterrupted;
            })
        .when(mockClient)
        .getGcsItemInfo(MOVE_DST);

    InterruptedIOException thrown =
        assertThrowsAndStaysInterrupted(
            InterruptedIOException.class, () -> moveWithRetryRecovery(moveSrcInfo()));

    assertThat(thrown).isSameInstanceAs(probeInterrupted);
    assertThat(thrown.getSuppressed()).asList().containsExactly(notFound);
  }

  @Test
  void moveObjectWithRetryRecovery_404AndDestinationProbeThrowsError_propagatesError()
      throws IOException {
    stubMoveSourceNotFound();
    AssertionError probeError = new AssertionError("fatal probe");
    doThrow(probeError).when(mockClient).getGcsItemInfo(MOVE_DST);

    AssertionError thrown =
        assertThrows(AssertionError.class, () -> moveWithRetryRecovery(moveSrcInfo()));

    assertThat(thrown).isSameInstanceAs(probeError);
  }

  @Test
  void moveObjectWithRetryRecovery_412AndSourceGoneWithSameChecksumsAtDestination_recovers()
      throws IOException {
    stubLookupMissingByDefault();
    stubMovePreconditionFailed();
    doReturn(objectInfo("dst.txt", 10L)).when(mockClient).getGcsItemInfo(MOVE_DST);

    moveWithRetryRecovery(moveSrcInfo());

    verify(mockClient).getGcsItemInfo(MOVE_SRC);
  }

  @Test
  void moveObjectWithRetryRecovery_412AndSourceGoneWithOtherChecksumsAtDestination_rethrows()
      throws IOException {
    stubLookupMissingByDefault();
    IOException preconditionFailed = stubMovePreconditionFailed();
    doReturn(itemInfoWithChecksums("dst.txt", 20L, MD5_B, CRC_B))
        .when(mockClient)
        .getGcsItemInfo(MOVE_DST);

    IOException thrown =
        assertThrows(IOException.class, () -> moveWithRetryRecovery(moveSrcInfo()));

    assertThat(thrown).isSameInstanceAs(preconditionFailed);
    verify(mockClient).getGcsItemInfo(MOVE_SRC);
  }

  @Test
  void moveObjectWithRetryRecovery_412AndSourceGoneWithoutChecksums_rethrows() throws IOException {
    stubLookupMissingByDefault();
    IOException preconditionFailed = stubMovePreconditionFailed();
    doReturn(itemInfoWithChecksums("dst.txt", 20L, null, null))
        .when(mockClient)
        .getGcsItemInfo(MOVE_DST);

    IOException thrown =
        assertThrows(
            IOException.class,
            () -> moveWithRetryRecovery(itemInfoWithChecksums("src.txt", 10L, null, null)));

    assertThat(thrown).isSameInstanceAs(preconditionFailed);
  }

  @Test
  void moveObjectWithRetryRecovery_412AndSourceReplacedWithSameChecksumsAtDestination_recovers()
      throws IOException {
    stubMovePreconditionFailed();
    doReturn(objectInfo("dst.txt", 10L)).when(mockClient).getGcsItemInfo(MOVE_DST);
    doReturn(objectInfo("src.txt", 99L)).when(mockClient).getGcsItemInfo(MOVE_SRC);

    moveWithRetryRecovery(moveSrcInfo());

    verify(mockClient).getGcsItemInfo(MOVE_SRC);
  }

  @Test
  void moveObjectWithRetryRecovery_412AndSourceReplacedWithOtherChecksumsAtDestination_rethrows()
      throws IOException {
    IOException preconditionFailed = stubMovePreconditionFailed();
    doReturn(itemInfoWithChecksums("dst.txt", 20L, MD5_B, CRC_B))
        .when(mockClient)
        .getGcsItemInfo(MOVE_DST);
    doReturn(objectInfo("src.txt", 99L)).when(mockClient).getGcsItemInfo(MOVE_SRC);

    IOException thrown =
        assertThrows(IOException.class, () -> moveWithRetryRecovery(moveSrcInfo()));

    assertThat(thrown).isSameInstanceAs(preconditionFailed);
  }

  @Test
  void moveObjectWithRetryRecovery_412AndSourceReplacedWithoutChecksums_rethrows()
      throws IOException {
    IOException preconditionFailed = stubMovePreconditionFailed();
    doReturn(itemInfoWithChecksums("dst.txt", 20L, null, null))
        .when(mockClient)
        .getGcsItemInfo(MOVE_DST);
    doReturn(itemInfoWithChecksums("src.txt", 99L, null, null))
        .when(mockClient)
        .getGcsItemInfo(MOVE_SRC);

    IOException thrown =
        assertThrows(
            IOException.class,
            () -> moveWithRetryRecovery(itemInfoWithChecksums("src.txt", 10L, null, null)));

    assertThat(thrown).isSameInstanceAs(preconditionFailed);
  }

  @ParameterizedTest(name = "[{index}]")
  @MethodSource("emptyVerificationAttributes")
  void moveObjectWithRetryRecovery_412AndSourceReplacedWithEmptyChecksums_rethrows(
      VerificationAttributes emptyAttrs) throws IOException {
    IOException preconditionFailed = stubMovePreconditionFailed();
    GcsItemInfo srcInfo = itemInfoWithVerificationAttributes("src.txt", 10L, emptyAttrs);
    doReturn(itemInfoWithVerificationAttributes("dst.txt", 20L, emptyAttrs))
        .when(mockClient)
        .getGcsItemInfo(MOVE_DST);
    doReturn(itemInfoWithVerificationAttributes("src.txt", 99L, emptyAttrs))
        .when(mockClient)
        .getGcsItemInfo(MOVE_SRC);

    IOException thrown = assertThrows(IOException.class, () -> moveWithRetryRecovery(srcInfo));

    assertThat(thrown).isSameInstanceAs(preconditionFailed);
    verify(mockClient).getGcsItemInfo(MOVE_DST);
    verify(mockClient).getGcsItemInfo(MOVE_SRC);
  }

  private static Stream<VerificationAttributes> emptyVerificationAttributes() {
    return Stream.of(
        VerificationAttributes.create(null, null),
        VerificationAttributes.create(new byte[0], new byte[0]));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void moveObjectWithRetryRecovery_412AndSourceUnchanged_throwsFileAlreadyExistsException(
      boolean hasChecksums) throws IOException {
    // With checksums, the destination has the same ones (as for two empty objects); without them
    // (as for objects with customer-supplied encryption keys), nothing can be compared.
    byte[] md5 = hasChecksums ? MD5_A : null;
    byte[] crc32c = hasChecksums ? CRC_A : null;
    GcsItemInfo srcInfo = itemInfoWithChecksums("src.txt", 10L, md5, crc32c);
    IOException preconditionFailed = stubMovePreconditionFailed();
    doReturn(itemInfoWithChecksums("dst.txt", 20L, md5, crc32c))
        .when(mockClient)
        .getGcsItemInfo(MOVE_DST);
    doReturn(srcInfo).when(mockClient).getGcsItemInfo(MOVE_SRC);

    FileAlreadyExistsException thrown =
        assertThrows(FileAlreadyExistsException.class, () -> moveWithRetryRecovery(srcInfo));

    assertThat(thrown.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/dst.txt");
    assertThat(thrown).hasCauseThat().isSameInstanceAs(preconditionFailed);
  }

  @Test
  void moveObjectWithRetryRecovery_412AndDestinationMissing_rethrowsWithoutProbingSource()
      throws IOException {
    stubLookupMissingByDefault();
    IOException preconditionFailed = stubMovePreconditionFailed();

    IOException thrown =
        assertThrows(IOException.class, () -> moveWithRetryRecovery(moveSrcInfo()));

    assertThat(thrown).isSameInstanceAs(preconditionFailed);
    verify(mockClient, never()).getGcsItemInfo(MOVE_SRC);
  }

  @Test
  void moveObjectWithRetryRecovery_412WithoutSourceGeneration_rethrowsFileAlreadyExistsException()
      throws IOException {
    GcsItemInfo srcInfoWithoutGeneration =
        GcsItemInfo.builder()
            .setItemId(MOVE_SRC)
            .setSize(10L)
            .setVerificationAttributes(VerificationAttributes.create(MD5_A, CRC_A))
            .build();
    // Without a source generation, the destination generation is the only precondition sent.
    IOException alreadyExists =
        GcsExceptionUtil.translateMoveObjectException(
            new StorageException(412, "Precondition Failed"), MOVE_SRC, MOVE_DST_GEN_ZERO);
    doThrow(alreadyExists).when(mockClient).moveObject(MOVE_SRC, MOVE_DST_GEN_ZERO);
    doReturn(objectInfo("dst.txt", 10L)).when(mockClient).getGcsItemInfo(MOVE_DST);
    doReturn(objectInfo("src.txt", 10L)).when(mockClient).getGcsItemInfo(MOVE_SRC);

    FileAlreadyExistsException thrown =
        assertThrows(
            FileAlreadyExistsException.class,
            () -> moveWithRetryRecovery(srcInfoWithoutGeneration));

    assertThat(thrown).isSameInstanceAs(alreadyExists);
  }

  @Test
  void moveObjectWithRetryRecovery_412AndLiveSourceLacksPositiveGeneration_rethrows()
      throws IOException {
    IOException preconditionFailed = stubMovePreconditionFailed();
    doReturn(objectInfo("dst.txt", 10L)).when(mockClient).getGcsItemInfo(MOVE_DST);
    GcsItemInfo liveSrcWithoutGen =
        GcsItemInfo.builder()
            .setItemId(MOVE_SRC)
            .setSize(16L)
            .setItemType(GcsItemInfo.ItemType.OBJECT)
            .setVerificationAttributes(VerificationAttributes.create(MD5_A, CRC_A))
            .build();
    doReturn(liveSrcWithoutGen).when(mockClient).getGcsItemInfo(MOVE_SRC);

    IOException thrown =
        assertThrows(IOException.class, () -> moveWithRetryRecovery(moveSrcInfo()));

    assertThat(thrown).isSameInstanceAs(preconditionFailed);
    verify(mockClient).getGcsItemInfo(MOVE_DST);
    verify(mockClient).getGcsItemInfo(MOVE_SRC);
  }

  @Test
  void moveObjectWithRetryRecovery_infoGenerationNotPositive_usesGenerationOfItemId()
      throws IOException {
    GcsItemInfo srcInfoWithZeroGeneration =
        GcsItemInfo.builder().setItemId(MOVE_SRC_GEN).setSize(11L).setContentGeneration(0L).build();

    moveWithRetryRecovery(srcInfoWithZeroGeneration);

    // The positive generation of the item ID is still sent as the source precondition.
    verify(mockClient).moveObject(MOVE_SRC_GEN, MOVE_DST_GEN_ZERO);
  }

  @Test
  void moveObjectWithRetryRecovery_itemIdGenerationNotPositive_usesGenerationOfInfo()
      throws IOException {
    GcsItemInfo srcInfoWithZeroIdGeneration =
        GcsItemInfo.builder()
            .setItemId(itemIdWithGen("src.txt", 0L))
            .setSize(12L)
            .setContentGeneration(10L)
            .build();

    moveWithRetryRecovery(srcInfoWithZeroIdGeneration);

    verify(mockClient).moveObject(MOVE_SRC_GEN, MOVE_DST_GEN_ZERO);
  }

  @ParameterizedTest
  @MethodSource("probeFailuresWithoutInterrupt")
  void moveObjectWithRetryRecovery_412AndSourceProbeFails_rethrowsWithProbeFailureSuppressed(
      IOException probeFailure) throws IOException {
    IOException preconditionFailed = stubMovePreconditionFailed();
    doReturn(objectInfo("dst.txt", 10L)).when(mockClient).getGcsItemInfo(MOVE_DST);
    doThrow(probeFailure).when(mockClient).getGcsItemInfo(MOVE_SRC);

    IOException thrown =
        assertThrows(IOException.class, () -> moveWithRetryRecovery(moveSrcInfo()));

    assertThat(thrown).isSameInstanceAs(preconditionFailed);
    assertThat(thrown.getSuppressed()).asList().containsExactly(probeFailure);
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
  }

  @Test
  void moveObjectWithRetryRecovery_412AndInterruptedInSourceProbe_throwsProbeFailure()
      throws IOException {
    IOException preconditionFailed = stubMovePreconditionFailed();
    doReturn(objectInfo("dst.txt", 10L)).when(mockClient).getGcsItemInfo(MOVE_DST);
    InterruptedIOException probeInterrupted = new InterruptedIOException("probe interrupted");
    doAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              throw probeInterrupted;
            })
        .when(mockClient)
        .getGcsItemInfo(MOVE_SRC);

    InterruptedIOException thrown =
        assertThrowsAndStaysInterrupted(
            InterruptedIOException.class, () -> moveWithRetryRecovery(moveSrcInfo()));

    assertThat(thrown).isSameInstanceAs(probeInterrupted);
    assertThat(thrown.getSuppressed()).asList().containsExactly(preconditionFailed);
  }

  @Test
  void
      moveObjectWithRetryRecovery_412AndInterruptedAfterDestinationProbe_rethrowsBeforeSourceProbe()
          throws IOException {
    IOException preconditionFailed = stubMovePreconditionFailed();
    doAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              return objectInfo("dst.txt", 10L);
            })
        .when(mockClient)
        .getGcsItemInfo(MOVE_DST);

    IOException thrown =
        assertThrowsAndStaysInterrupted(
            IOException.class, () -> moveWithRetryRecovery(moveSrcInfo()));

    assertThat(thrown).isSameInstanceAs(preconditionFailed);
    verify(mockClient, never()).getGcsItemInfo(MOVE_SRC);
  }

  @Test
  void validateAndNormalizeDirectoryRename_validIds_returnsDirectoryIdsWithoutGeneration()
      throws IOException {
    RenameUtil.NormalizedDirectoryRename rename =
        RenameUtil.validateAndNormalizeDirectoryRename(
            itemIdWithGen("a/src", 5L), itemIdWithGen("b/dst/", 7L));

    assertThat(rename.getSrcDirId()).isEqualTo(itemId("a/src/"));
    assertThat(rename.getDstDirId()).isEqualTo(itemId("b/dst/"));
  }

  @Test
  void validateAndNormalizeDirectoryRename_destinationIsSibling_isAllowed() throws IOException {
    RenameUtil.NormalizedDirectoryRename toSibling =
        RenameUtil.validateAndNormalizeDirectoryRename(itemId("a/"), itemId("ab/"));

    assertThat(toSibling.getSrcDirId()).isEqualTo(itemId("a/"));
    assertThat(toSibling.getDstDirId()).isEqualTo(itemId("ab/"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"top/", "top", "top/sub"})
  void validateAndNormalizeDirectoryRename_destinationIsParentOfSource_throwsIllegalArgument(
      String parentDst) {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                RenameUtil.validateAndNormalizeDirectoryRename(
                    itemId("top/sub/deep/"), itemId(parentDst)));

    assertThat(e).hasMessageThat().contains("one of its parent directories");
  }

  @Test
  void validateAndNormalizeDirectoryRename_nullIds_throwsNullPointerException() {
    assertThrows(
        NullPointerException.class,
        () -> RenameUtil.validateAndNormalizeDirectoryRename(null, itemId("dst/")));
    assertThrows(
        NullPointerException.class,
        () -> RenameUtil.validateAndNormalizeDirectoryRename(itemId("src/"), null));
  }

  @ParameterizedTest
  @ValueSource(strings = {"/", "/dir/", "a//", "a//b/"})
  void validateAndNormalizeDirectoryRename_malformedSlashes_throwsIllegalArgumentException(
      String invalidName) {
    assertThrows(
        IllegalArgumentException.class,
        () -> RenameUtil.validateAndNormalizeDirectoryRename(itemId(invalidName), itemId("dst/")));
    assertThrows(
        IllegalArgumentException.class,
        () -> RenameUtil.validateAndNormalizeDirectoryRename(itemId("src/"), itemId(invalidName)));
  }

  @Test
  void validateAndNormalizeDirectoryRename_bucketOrOtherBucket_throwsIllegalArgumentException() {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    GcsItemId otherBucketDir =
        GcsItemId.builder().setBucketName("other-bucket").setObjectName("dst/").build();

    assertThrows(
        IllegalArgumentException.class,
        () -> RenameUtil.validateAndNormalizeDirectoryRename(bucketId, itemId("dst/")));
    assertThrows(
        IllegalArgumentException.class,
        () -> RenameUtil.validateAndNormalizeDirectoryRename(itemId("src/"), bucketId));
    assertThrows(
        IllegalArgumentException.class,
        () -> RenameUtil.validateAndNormalizeDirectoryRename(itemId("src/"), otherBucketDir));
  }

  @ParameterizedTest
  @ValueSource(strings = {".", "..", "a/./b/", "a/../b/", "dir/.."})
  void validateAndNormalizeDirectoryRename_dotSegment_throwsIOException(String invalidName) {
    IOException srcFailure =
        assertThrows(
            IOException.class,
            () ->
                RenameUtil.validateAndNormalizeDirectoryRename(
                    itemId(invalidName), itemId("clean/")));
    IOException dstFailure =
        assertThrows(
            IOException.class,
            () ->
                RenameUtil.validateAndNormalizeDirectoryRename(
                    itemId("clean/"), itemId(invalidName)));

    assertThat(srcFailure).hasMessageThat().contains("source contains '.' or '..' path segment");
    assertThat(dstFailure)
        .hasMessageThat()
        .contains("destination contains '.' or '..' path segment");
  }

  @Test
  void validateAndNormalizeDirectoryRename_dotSegmentUnderSource_throwsIOException() {
    // The dot-segment check runs before the subdirectory check, which compares name prefixes.
    IOException e =
        assertThrows(
            IOException.class,
            () ->
                RenameUtil.validateAndNormalizeDirectoryRename(
                    itemId("src/"), itemId("src/../other/")));

    assertThat(e).hasMessageThat().contains("destination contains '.' or '..' path segment");
  }

  @Test
  void validateAndNormalizeDirectoryRename_sameDirectory_throwsIllegalArgumentException() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                RenameUtil.validateAndNormalizeDirectoryRename(
                    itemId("dir"), itemIdWithGen("dir/", 3L)));

    assertThat(e).hasMessageThat().contains("must differ");
  }

  @ParameterizedTest
  @ValueSource(strings = {"dir/sub/", "dir/a/b"})
  void validateAndNormalizeDirectoryRename_destinationInsideSource_throwsIllegalArgumentException(
      String nestedDst) {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> RenameUtil.validateAndNormalizeDirectoryRename(itemId("dir"), itemId(nestedDst)));

    assertThat(e).hasMessageThat().contains("subdirectory of itself");
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "/child", ".", "..", "sub/../escape", "sub/./file", "a//b", "a//"})
  void validateRelativeChildPath_invalidPaths_throwsIOException(String invalidRelativePath) {
    IOException e =
        assertThrows(
            IOException.class,
            () ->
                RenameUtil.validateRelativeChildPath(
                    invalidRelativePath, itemId("src/file"), itemId("dst/")));

    assertThat(e).hasMessageThat().contains("invalid relative path");
  }

  @Test
  void resolveChildId_validFileAndDirectoryUnderBucketAndSubdir_resolvesCleanly()
      throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    GcsItemId src = itemId("src/item");

    assertThat(RenameUtil.resolveChildId(bucketId, "item", src, false)).isEqualTo(itemId("item"));
    assertThat(RenameUtil.resolveChildId(bucketId, "item", src, true)).isEqualTo(itemId("item/"));
    assertThat(RenameUtil.resolveChildId(itemId("dst/"), "item", src, false))
        .isEqualTo(itemId("dst/item"));
    assertThat(RenameUtil.resolveChildId(itemId("dst/"), "item", src, true))
        .isEqualTo(itemId("dst/item/"));
  }

  @Test
  void resolveChildId_rootDestination_throwsIllegalArgumentException() {
    IllegalArgumentException thrown =
        assertThrows(
            IllegalArgumentException.class,
            () -> RenameUtil.resolveChildId(GcsItemId.ROOT, "item", itemId("src/item"), false));

    assertThat(thrown).hasMessageThat().contains("Destination directory must not be root");
  }

  private void stubLookupMissingByDefault() throws IOException {
    lenient()
        .doAnswer(
            inv -> {
              throw GcsExceptionUtil.createFileNotFoundException(inv.getArgument(0));
            })
        .when(mockClient)
        .getGcsItemInfo(any());
  }

  private FileNotFoundException stubMoveSourceNotFound() throws IOException {
    FileNotFoundException notFound = GcsExceptionUtil.createFileNotFoundException(MOVE_SRC_GEN);
    doThrow(notFound).when(mockClient).moveObject(MOVE_SRC_GEN, MOVE_DST_GEN_ZERO);
    return notFound;
  }

  private IOException stubMovePreconditionFailed() throws IOException {
    IOException preconditionFailed =
        GcsExceptionUtil.translateMoveObjectException(
            new StorageException(412, "Precondition Failed"), MOVE_SRC_GEN, MOVE_DST_GEN_ZERO);
    doThrow(preconditionFailed).when(mockClient).moveObject(MOVE_SRC_GEN, MOVE_DST_GEN_ZERO);
    return preconditionFailed;
  }

  private void moveWithRetryRecovery(GcsItemInfo srcInfo) throws IOException {
    RenameUtil.moveObjectWithRetryRecovery(mockClient, srcInfo, MOVE_DST);
  }

  private static GcsItemId itemId(String objectName) {
    return GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(objectName).build();
  }

  private static GcsItemId itemIdWithGen(String objectName, long gen) {
    return GcsItemId.builder()
        .setBucketName(TEST_BUCKET)
        .setObjectName(objectName)
        .setContentGeneration(gen)
        .build();
  }

  private static GcsItemInfo moveSrcInfo() {
    return objectInfo("src.txt", 10L);
  }

  private static GcsItemInfo objectInfo(String objectName, long gen) {
    return itemInfoWithChecksums(objectName, gen, MD5_A, CRC_A);
  }

  private static GcsItemInfo itemInfoWithChecksums(
      String objectName, long gen, byte[] md5, byte[] crc) {
    GcsItemInfo.Builder builder =
        GcsItemInfo.builder()
            .setItemId(itemIdWithGen(objectName, gen))
            .setSize(16L)
            .setContentGeneration(gen)
            .setItemType(GcsItemInfo.ItemType.OBJECT);
    if (md5 != null || crc != null) {
      builder.setVerificationAttributes(VerificationAttributes.create(md5, crc));
    }
    return builder.build();
  }

  private static GcsItemInfo itemInfoWithVerificationAttributes(
      String objectName, long gen, VerificationAttributes attrs) {
    return GcsItemInfo.builder()
        .setItemId(itemIdWithGen(objectName, gen))
        .setSize(16L)
        .setContentGeneration(gen)
        .setItemType(GcsItemInfo.ItemType.OBJECT)
        .setVerificationAttributes(attrs)
        .build();
  }

  private static <T extends Throwable> T assertThrowsAndStaysInterrupted(
      Class<T> expectedType, Executable action) {
    T thrown;
    boolean interrupted;
    try {
      thrown = assertThrows(expectedType, action);
    } finally {
      interrupted = Thread.interrupted();
    }
    assertThat(interrupted).isTrue();
    return thrown;
  }
}
