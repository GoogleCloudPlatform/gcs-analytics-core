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
import static org.junit.jupiter.api.Assertions.assertThrowsExactly;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

import com.google.cloud.gcs.analyticscore.client.auth.AuthType;
import com.google.cloud.gcs.analyticscore.client.auth.GcsAuthOptions;
import com.google.common.base.Supplier;
import com.google.common.util.concurrent.MoreExecutors;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileAlreadyExistsException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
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
class GcsFileSystemImplRenameTest {

  private static final String TEST_PROJECT = "test-project";
  private static final String TEST_BUCKET = "test-bucket";
  private static final GcsClientOptions TEST_GCS_CLIENT_OPTIONS =
      GcsClientOptions.builder().setProjectId(TEST_PROJECT).build();
  private static final GcsFileSystemOptions TEST_GCS_FILESYSTEM_OPTIONS =
      testOptionsBuilder().build();
  private static final GcsRenameOptions MOVE_INTO_EXISTING_DIRECTORY =
      GcsRenameOptions.builder().setMoveIntoExistingDirectory(true).build();

  private static GcsFileSystemOptions.Builder testOptionsBuilder() {
    return GcsFileSystemOptions.builder()
        .setGcsClientOptions(TEST_GCS_CLIENT_OPTIONS)
        .setGcsAuthOptions(GcsAuthOptions.builder().setAuthType(AuthType.UNAUTHENTICATED).build());
  }

  @Mock private GcsClient mockClient;

  private GcsFileSystem gcsFileSystem;

  @BeforeEach
  void setUp() throws IOException {
    lenient()
        .when(mockClient.getBucketProperties(anyString()))
        .thenReturn(BucketProperties.create(false, false));
    gcsFileSystem = new GcsFileSystemImpl(mockClient, TEST_GCS_FILESYSTEM_OPTIONS);
  }

  @AfterEach
  void tearDown() {
    if (gcsFileSystem != null) {
      gcsFileSystem.close();
    }
  }

  @Test
  void rename_nullSrc_throwsNullPointerException() {
    assertThrows(
        NullPointerException.class,
        () -> gcsFileSystem.rename((GcsItemId) null, renameItemId("dst.txt")));

    verifyNoInteractions(mockClient);
  }

  @Test
  void rename_nullDst_throwsNullPointerException() {
    assertThrows(
        NullPointerException.class,
        () -> gcsFileSystem.rename(renameItemId("src.txt"), (GcsItemId) null));

    verifyNoInteractions(mockClient);
  }

  @Test
  void rename_nullOptions_throwsNullPointerException() {
    assertThrows(
        NullPointerException.class,
        () -> gcsFileSystem.rename(renameItemId("src.txt"), renameItemId("dst.txt"), null));
    assertThrows(
        NullPointerException.class,
        () ->
            gcsFileSystem.rename(
                URI.create("gs://" + TEST_BUCKET + "/src.txt"),
                URI.create("gs://" + TEST_BUCKET + "/dst.txt"),
                null));
    assertThrows(
        NullPointerException.class,
        () ->
            gcsFileSystem.rename(
                URI.create("gs://" + TEST_BUCKET + "/a?b.txt"),
                URI.create("gs://" + TEST_BUCKET + "/dst.txt"),
                null));

    verifyNoInteractions(mockClient);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void rename_objectNameWithEmptyBucket_throwsIllegalArgumentException(boolean emptyBucketIsSrc) {
    GcsItemId emptyBucketId = GcsItemId.builder().setBucketName("").setObjectName("a.txt").build();
    GcsItemId validId = renameItemId("b.txt");
    GcsItemId src = emptyBucketIsSrc ? emptyBucketId : validId;
    GcsItemId dst = emptyBucketIsSrc ? validId : emptyBucketId;

    assertThrows(IllegalArgumentException.class, () -> gcsFileSystem.rename(src, dst));

    verifyNoInteractions(mockClient);
  }

  @Test
  void rename_rootSrc_throwsIllegalArgumentException() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> gcsFileSystem.rename(GcsItemId.ROOT, renameItemId("dst.txt")));

    assertThat(e).hasMessageThat().contains("Root path cannot be renamed");
    verifyNoInteractions(mockClient);
  }

  @Test
  void rename_crossBucket_throwsUnsupportedOperationException() {
    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class,
            () ->
                gcsFileSystem.rename(renameItemId("a.txt"), renameItemId("other-bucket", "b.txt")));

    assertThat(e).hasMessageThat().contains("Cross-bucket rename is not supported");
    verifyNoInteractions(mockClient);
  }

  @ParameterizedTest
  @MethodSource("renameBucketSrcDestinations")
  void rename_bucketSrc_throwsUnsupportedOperationException(GcsItemId dst) {
    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class, () -> gcsFileSystem.rename(renameBucketId(), dst));

    assertThat(e).hasMessageThat().contains("Renaming a bucket is not supported");
    verifyNoInteractions(mockClient);
  }

  private static Stream<GcsItemId> renameBucketSrcDestinations() {
    return Stream.of(
        GcsItemId.ROOT,
        renameBucketId(),
        GcsItemId.builder().setBucketName("other-bucket").build(),
        renameItemId("sub/"),
        renameItemId("existing"));
  }

  @Test
  void rename_interruptedBeforeCall_throwsInterruptedIOExceptionBeforeAnyRpc() {
    Thread.currentThread().interrupt();

    assertThrowsAndStaysInterrupted(
        InterruptedIOException.class,
        () -> gcsFileSystem.rename(renameItemId("src.txt"), renameItemId("dst.txt")));

    verifyNoInteractions(mockClient);
  }

  @ParameterizedTest
  @CsvSource({
    "gs://test-bucket/a?b.txt, gs://test-bucket/clean.txt",
    "gs://test-bucket/a#b.txt, gs://test-bucket/clean.txt",
    "gs://test-bucket/clean.txt, gs://test-bucket/a?b.txt",
    "gs://test-bucket/clean.txt, gs://test-bucket/a#b.txt"
  })
  void rename_uriWithRawQueryOrFragment_throwsIllegalArgumentException(String src, String dst) {
    assertThrows(
        IllegalArgumentException.class,
        () -> gcsFileSystem.rename(URI.create(src), URI.create(dst)));

    verifyNoInteractions(mockClient);
  }

  @ParameterizedTest
  @ValueSource(strings = {"/", "/dst.txt", "/dst/", "a//", "a//b", "a//b/"})
  void rename_malformedDestinationSlashes_throwsIllegalArgumentExceptionBeforeAnyRpc(
      String invalidDst) {
    assertThrows(
        IllegalArgumentException.class,
        () -> gcsFileSystem.rename(renameItemId("src.txt"), renameItemId(invalidDst)));

    verifyNoInteractions(mockClient);
  }

  @ParameterizedTest
  @ValueSource(strings = {".", "..", "a/./b", "a/../b", "a/.", "a/.."})
  void rename_dotSegmentInDestination_throwsIOExceptionBeforeAnyRpc(String invalidDst) {
    IOException e =
        assertThrowsExactly(
            IOException.class,
            () -> gcsFileSystem.rename(renameItemId("src.txt"), renameItemId(invalidDst)));

    assertThat(e).hasMessageThat().contains("destination contains '.' or '..' path segment");
    verifyNoInteractions(mockClient);
  }

  @Test
  void rename_file_movesLiveGenerationToDestinationThatMustNotExist() throws IOException {
    stubRenameDefaults();
    stubRenameFile("src.txt", 7L);

    runRename(renameItemId("src.txt"), renameItemId("dst.txt"));

    verifyRenameMove("src.txt", 7L, "dst.txt");
  }

  @Test
  void rename_parallelMetadataLookupEnabled_moves() throws IOException {
    stubRenameDefaults();
    stubRenameFile("src.txt", 12L);

    runRename(
        renameOptions().setMetadataLookupParallelEnabled(true).build(),
        renameItemId("src.txt"),
        renameItemId("dst.txt"));

    verifyRenameMove("src.txt", 12L, "dst.txt");
  }

  @Test
  void rename_percentEncodedUris_movesDecodedObjectNames() throws IOException {
    stubRenameDefaults();
    stubRenameFile("src file?1#2%3.txt", 11L);

    try (GcsFileSystemImpl fs = newRenameFs(renameOptions().build())) {
      fs.rename(
          URI.create("gs://" + TEST_BUCKET + "/src%20file%3F1%232%253.txt"),
          URI.create("gs://" + TEST_BUCKET + "/dst%20file%3F1%232%253.txt"));
    }

    verifyRenameMove("src file?1#2%3.txt", 11L, "dst file?1#2%3.txt");
  }

  @Test
  void rename_inputContentGenerations_ignoredInFavorOfLiveSourceGeneration() throws IOException {
    stubRenameDefaults();
    stubRenameFile("gen.txt", 42L);

    runRename(renameItemIdWithGen("gen.txt", 999L), renameItemIdWithGen("gen-dst.txt", 888L));

    verifyRenameMove("gen.txt", 42L, "gen-dst.txt");
  }

  @Test
  void rename_missingSrcWithInputGeneration_throwsFileNotFoundExceptionNamingPathOnly()
      throws IOException {
    stubRenameDefaults();

    FileNotFoundException e =
        assertRenameThrows(
            FileNotFoundException.class,
            renameItemIdWithGen("missing.txt", 999L),
            renameItemId("dst.txt"));

    assertThat(e).hasMessageThat().contains(renamePath("missing.txt"));
    assertThat(e).hasMessageThat().doesNotContain("#999");
    verifyNoRenameMoves();
  }

  @Test
  void rename_fileToRoot_throwsIOException() throws IOException {
    stubRenameDefaults();
    stubRenameFile("a.txt", 1L);

    IOException e =
        assertRenameThrowsExactly(IOException.class, renameItemId("a.txt"), GcsItemId.ROOT);

    assertThat(e).hasMessageThat().isEqualTo("A file cannot be created in root.");
    verifyNoRenameMoves();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void rename_directoryToRoot_throwsUnsupportedOperationException(boolean moveIntoExistingDirectory)
      throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("dir/", 1L);
    GcsRenameOptions gcsRenameOptions =
        GcsRenameOptions.builder().setMoveIntoExistingDirectory(moveIntoExistingDirectory).build();

    UnsupportedOperationException e =
        assertRenameThrows(
            UnsupportedOperationException.class,
            renameItemId("dir/"),
            GcsItemId.ROOT,
            gcsRenameOptions);

    assertThat(e).hasMessageThat().contains("Cannot rename directory into root");
    verifyNoRenameMoves();
  }

  @Test
  void rename_dotSegmentLeafOntoExistingDirectory_defaultOptions_throwsFileAlreadyExists()
      throws IOException {
    stubRenameDefaults();
    stubRenameFile("a/..", 2L);
    stubRenameFlatDirectory("target/", 3L);

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class, renameItemId("a/.."), renameItemId("target/"));

    assertThat(e.getFile()).isEqualTo(renamePath("target/"));
    verifyNoRenameMoves();
  }

  @Test
  void rename_dotSegmentLeafIntoExistingDirectory_throwsIOException() throws IOException {
    stubRenameDefaults();
    stubRenameFile("a/..", 2L);
    stubRenameFlatDirectory("target/", 3L);

    IOException e =
        assertRenameThrowsExactly(
            IOException.class,
            renameItemId("a/.."),
            renameItemId("target/"),
            MOVE_INTO_EXISTING_DIRECTORY);

    assertThat(e).hasMessageThat().contains("invalid relative path");
    verifyNoRenameMoves();
  }

  @ParameterizedTest
  @ValueSource(strings = {"target", "target/"})
  void rename_fileIntoExistingDirectory_movesUnderDirectory(String dst) throws IOException {
    stubRenameDefaults();
    stubRenameFile("src.txt", 7L);
    stubRenameFlatDirectory("target/", 8L);

    runRename(renameItemId("src.txt"), renameItemId(dst), MOVE_INTO_EXISTING_DIRECTORY);

    verifyRenameMove("src.txt", 7L, "target/src.txt");
  }

  @Test
  void rename_fileOntoExistingDirectoryWithTrailingSlash_defaultOptions_throwsFileAlreadyExists()
      throws IOException {
    stubRenameDefaults();
    stubRenameFile("src.txt", 7L);
    stubRenameFlatDirectory("target/", 8L);

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class, renameItemId("src.txt"), renameItemId("target/"));

    assertThat(e.getFile()).isEqualTo(renamePath("target/"));
    assertThat(e.getOtherFile()).isNull();
    verifyNoRenameMoves();
    verify(mockClient, never()).getGcsItemInfo(renameItemId("target/src.txt"));
  }

  @Test
  void rename_fileOntoExistingDirectoryWithoutTrailingSlash_defaultOptions_throwsFileAlreadyExists()
      throws IOException {
    stubRenameDefaults();
    stubRenameFile("src.txt", 7L);
    stubRenameFlatDirectory("target/", 8L);

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class, renameItemId("src.txt"), renameItemId("target"));

    assertThat(e.getFile()).isEqualTo(renamePath("target"));
    assertThat(e.getOtherFile()).isEqualTo(renamePath("target/"));
    verifyNoRenameMoves();
    verify(mockClient, never()).getGcsItemInfo(renameItemId("target/src.txt"));
  }

  @Test
  void rename_fileOntoBucket_defaultOptions_throwsFileAlreadyExists() throws IOException {
    stubRenameDefaults();
    stubRenameFile("sub/nested.txt", 2L);

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class, renameItemId("sub/nested.txt"), renameBucketId());

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET);
    assertThat(e.getOtherFile()).isNull();
    verifyNoRenameMoves();
    verify(mockClient, never()).getBucketInfo(any());
  }

  @Test
  void rename_directoryIntoExistingDirectory_movesUnderDirectory() throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("dir/", 10L);
    stubRenameFlatDirectory("target/", 11L);

    runRename(renameItemId("dir/"), renameItemId("target/"), MOVE_INTO_EXISTING_DIRECTORY);

    verifyRenameMove("dir/", 10L, "target/dir/");
  }

  @ParameterizedTest
  @ValueSource(strings = {"target", "target/"})
  void rename_directoryOntoExistingDirectory_defaultOptions_throwsFileAlreadyExists(String dst)
      throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("dir/", 10L);
    stubRenameFlatDirectory("target/", 11L);

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class, renameItemId("dir/"), renameItemId(dst));

    assertThat(e.getFile()).isEqualTo(renamePath("target/"));
    assertThat(e.getOtherFile()).isNull();
    verifyNoRenameMoves();
    verify(mockClient, never()).listObjectsPage(any(), any());
    verify(mockClient, never()).listFirstObjectWithPrefix(renameItemId("target/dir/"));
  }

  @Test
  void rename_directoryOntoImplicitDirectory_defaultOptions_throwsFileAlreadyExists()
      throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("dir/", 10L);
    doReturn(Optional.of(renameObjectInfo("target/other.txt", 12L)))
        .when(mockClient)
        .listFirstObjectWithPrefix(renameItemId("target/"));

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class, renameItemId("dir/"), renameItemId("target/"));

    assertThat(e.getFile()).isEqualTo(renamePath("target/"));
    verifyNoRenameMoves();
    verify(mockClient, never()).listFirstObjectWithPrefix(renameItemId("target/dir/"));
  }

  @Test
  void rename_directoryOntoBucket_defaultOptions_throwsFileAlreadyExists() throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("sub/final/", 10L);

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class, renameItemId("sub/final/"), renameBucketId());

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET);
    verifyNoRenameMoves();
    verify(mockClient, never()).getBucketInfo(any());
  }

  @Test
  void rename_directoryIntoImplicitDirectory_movesUnderDirectoryAndNotOntoIt() throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("dir/", 10L);
    // target/ has no placeholder object: it exists only because an object is under it.
    doReturn(Optional.of(renameObjectInfo("target/other.txt", 12L)))
        .when(mockClient)
        .listFirstObjectWithPrefix(renameItemId("target/"));

    runRename(renameItemId("dir/"), renameItemId("target/"), MOVE_INTO_EXISTING_DIRECTORY);

    // The only move goes to the child target/dir/, so nothing is moved onto target/ itself.
    verifyRenameMove("dir/", 10L, "target/dir/");
    verify(mockClient, times(1)).moveObject(any(), any());
  }

  @Test
  void rename_directoryToMissingSiblingWithSharedNamePrefix_moves() throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("dir/", 10L);

    runRename(renameItemId("dir/"), renameItemId("dir2/"));

    verifyRenameMove("dir/", 10L, "dir2/");
  }

  @Test
  void rename_fileIntoBucket_movesToTopLevelWithoutBucketLookup() throws IOException {
    stubRenameDefaults();
    stubRenameFile("sub/nested.txt", 2L);
    lenient()
        .doThrow(new AccessDeniedException("gs://" + TEST_BUCKET))
        .when(mockClient)
        .getBucketInfo(any());

    runRename(renameItemId("sub/nested.txt"), renameBucketId(), MOVE_INTO_EXISTING_DIRECTORY);

    verifyRenameMove("sub/nested.txt", 2L, "nested.txt");
    verify(mockClient, never()).getBucketInfo(any());
  }

  @Test
  void rename_directoryIntoBucket_movesToTopLevel() throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("sub/final/", 10L);

    runRename(renameItemId("sub/final/"), renameBucketId(), MOVE_INTO_EXISTING_DIRECTORY);

    verifyRenameMove("sub/final/", 10L, "final/");
  }

  @Test
  void rename_topLevelDestination_doesNotLookUpBucket() throws IOException {
    stubRenameDefaults();
    stubRenameFile("src.txt", 1L);

    runRename(renameItemId("src.txt"), renameItemId("dst.txt"));

    verify(mockClient, never()).getBucketInfo(any());
  }

  @Test
  void rename_fileToItself_defaultOptions_isNoOp() throws IOException {
    stubRenameDefaults();
    stubRenameFile("a/f.txt", 4L);

    runRename(renameItemId("a/f.txt"), renameItemId("a/f.txt"));

    verifyNoRenameMoves();
    verify(mockClient, never()).createEmptyObject(any());
  }

  @ParameterizedTest
  @MethodSource("renameOntoOwnParentPaths")
  void rename_itemOntoOwnParent_defaultOptions_throwsFileAlreadyExists(GcsItemId src, GcsItemId dst)
      throws IOException {
    stubRenameDefaults();
    stubRenameFile("f.txt", 3L);
    stubRenameFile("a/f.txt", 4L);
    stubRenameFlatDirectory("a/d/", 5L);
    lenient()
        .doReturn(Optional.of(renamePlaceholderInfo("a/d/", 5L)))
        .when(mockClient)
        .listFirstObjectWithPrefix(renameItemId("a/"));

    assertRenameThrows(FileAlreadyExistsException.class, src, dst);

    verifyNoRenameMoves();
    verify(mockClient, never()).createEmptyObject(any());
  }

  private static Stream<Arguments> renameOntoOwnParentPaths() {
    return Stream.of(
        Arguments.of(renameItemId("a/f.txt"), renameItemId("a")),
        Arguments.of(renameItemId("a/f.txt"), renameItemId("a/")),
        Arguments.of(renameItemId("f.txt"), renameBucketId()),
        Arguments.of(renameItemId("a/d/"), renameItemId("a")),
        Arguments.of(renameItemId("a/d/"), renameItemId("a/")));
  }

  @ParameterizedTest
  @MethodSource("renameNoOpPaths")
  void rename_resolvedDestinationEqualsSource_isNoOp(GcsItemId src, GcsItemId dst)
      throws IOException {
    // The bucket holds f.txt, a/f.txt and the placeholder a/d/; a/ is an implicit directory.
    stubRenameDefaults();
    stubRenameFile("f.txt", 3L);
    stubRenameFile("a/f.txt", 4L);
    stubRenameFlatDirectory("a/d/", 5L);
    lenient()
        .doReturn(Optional.of(renamePlaceholderInfo("a/d/", 5L)))
        .when(mockClient)
        .listFirstObjectWithPrefix(renameItemId("a/"));

    runRename(src, dst, MOVE_INTO_EXISTING_DIRECTORY);

    verifyNoRenameMoves();
    verify(mockClient, never()).createEmptyObject(any());
    verify(mockClient, never()).getBucketInfo(any());
  }

  private static Stream<Arguments> renameNoOpPaths() {
    return Stream.of(
        Arguments.of(renameItemId("a/f.txt"), renameItemId("a/f.txt")),
        Arguments.of(renameItemId("a/f.txt"), renameItemId("a")),
        Arguments.of(renameItemId("a/f.txt"), renameItemId("a/")),
        Arguments.of(renameItemId("f.txt"), renameBucketId()),
        Arguments.of(renameItemId("a/d/"), renameItemId("a")),
        Arguments.of(renameItemId("a/d/"), renameItemId("a/")));
  }

  @ParameterizedTest
  @CsvSource({
    "dir, dir, false",
    "dir, dir/, false",
    "dir/, dir, false",
    "dir/, dir/, false",
    "dir/, dir/, true"
  })
  void rename_directoryToItself_throwsIOException(
      String src, String dst, boolean moveIntoExistingDirectory) throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("dir/", 10L);
    GcsRenameOptions gcsRenameOptions =
        GcsRenameOptions.builder().setMoveIntoExistingDirectory(moveIntoExistingDirectory).build();

    IOException e =
        assertRenameThrowsExactly(
            IOException.class, renameItemId(src), renameItemId(dst), gcsRenameOptions);

    assertThat(e).hasMessageThat().contains("Rename dir to self is forbidden");
    verifyNoRenameMoves();
  }

  @ParameterizedTest
  @CsvSource({"dir/sub, false", "dir/sub/, false", "dir/sub/, true"})
  void rename_directoryIntoItsOwnSubdirectory_throwsIOException(
      String dst, boolean moveIntoExistingDirectory) throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("dir/", 10L);
    stubRenameFlatDirectory("dir/sub/", 11L);
    GcsRenameOptions gcsRenameOptions =
        GcsRenameOptions.builder().setMoveIntoExistingDirectory(moveIntoExistingDirectory).build();

    IOException e =
        assertRenameThrowsExactly(
            IOException.class, renameItemId("dir/"), renameItemId(dst), gcsRenameOptions);

    assertThat(e).hasMessageThat().contains("Rename to subdir is forbidden");
    verifyNoRenameMoves();
  }

  @Test
  void rename_fileOntoExistingFile_throwsFileAlreadyExistsException() throws IOException {
    stubRenameDefaults();
    stubRenameFile("src.txt", 1L);
    stubRenameFile("dst.txt", 2L);

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class, renameItemId("src.txt"), renameItemId("dst.txt"));

    assertThat(e.getFile()).isEqualTo(renamePath("dst.txt"));
    verifyNoRenameMoves();
  }

  @Test
  void rename_directoryOntoExistingFile_throwsFileAlreadyExistsException() throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("src/", 5L);
    stubRenameFile("dst.txt", 2L);

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class, renameItemId("src/"), renameItemId("dst.txt"));

    assertThat(e.getFile()).isEqualTo(renamePath("dst.txt"));
    verifyNoRenameMoves();
  }

  @Test
  void rename_fileIntoDirectoryThatHasFileWithSameName_throwsFileAlreadyExistsException()
      throws IOException {
    stubRenameDefaults();
    stubRenameFile("src.txt", 1L);
    stubRenameFlatDirectory("dst/", 6L);
    stubRenameFile("dst/src.txt", 4L);

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class,
            renameItemId("src.txt"),
            renameItemId("dst/"),
            MOVE_INTO_EXISTING_DIRECTORY);

    assertThat(e.getFile()).isEqualTo(renamePath("dst/src.txt"));
    verifyNoRenameMoves();
  }

  @Test
  void rename_fileIntoDirectoryThatHasDirectoryWithSameName_throwsFileAlreadyExistsException()
      throws IOException {
    stubRenameDefaults();
    stubRenameFile("item", 3L);
    stubRenameFlatDirectory("dst/", 6L);
    stubRenameFlatDirectory("dst/item/", 7L);

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class,
            renameItemId("item"),
            renameItemId("dst/"),
            MOVE_INTO_EXISTING_DIRECTORY);

    assertThat(e.getFile()).isEqualTo(renamePath("dst/item"));
    assertThat(e.getOtherFile()).isEqualTo(renamePath("dst/item/"));
    verifyNoRenameMoves();
  }

  @Test
  void rename_directoryIntoDirectoryThatHasDirectoryWithSameName_throwsFileAlreadyExistsException()
      throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("src/", 5L);
    stubRenameFlatDirectory("dst/", 6L);
    stubRenameFlatDirectory("dst/src/", 8L);

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class,
            renameItemId("src/"),
            renameItemId("dst/"),
            MOVE_INTO_EXISTING_DIRECTORY);

    assertThat(e.getFile()).isEqualTo(renamePath("dst/src/"));
    verifyNoRenameMoves();
    verify(mockClient, never()).listObjectsPage(any(), any());
  }

  @Test
  void rename_directoryIntoDirectoryThatHasFileWithSameName_throwsFileAlreadyExistsException()
      throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("src/", 5L);
    stubRenameFlatDirectory("dst/", 6L);
    stubRenameFile("dst/src", 9L);

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class,
            renameItemId("src/"),
            renameItemId("dst/"),
            MOVE_INTO_EXISTING_DIRECTORY);

    assertThat(e.getFile()).isEqualTo(renamePath("dst/src/"));
    assertThat(e.getOtherFile()).isEqualTo(renamePath("dst/src"));
    verifyNoRenameMoves();
    verify(mockClient, never()).listObjectsPage(any(), any());
  }

  @Test
  void rename_directoryToMissingDirectoryShadowedByFile_throwsFileAlreadyExistsException()
      throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("srcDir/", 10L);
    stubRenameFile("foo", 20L);

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class, renameItemId("srcDir/"), renameItemId("foo/"));

    assertThat(e.getFile()).isEqualTo(renamePath("foo/"));
    assertThat(e.getOtherFile()).isEqualTo(renamePath("foo"));
    verifyNoRenameMoves();
  }

  @Test
  void rename_directoryIntoExistingDirectoryNextToFileWithSameName_movesUnderDirectory()
      throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("srcDir/", 10L);
    stubRenameFlatDirectory("foo/", 21L);
    stubRenameFile("foo", 20L);

    runRename(renameItemId("srcDir/"), renameItemId("foo/"), MOVE_INTO_EXISTING_DIRECTORY);

    verifyRenameMove("srcDir/", 10L, "foo/srcDir/");
  }

  @Test
  void rename_fileToMissingTrailingSlashDestination_throwsFileNotFoundException()
      throws IOException {
    stubRenameDefaults();
    stubRenameFile("src.txt", 1L);

    FileNotFoundException e =
        assertRenameThrows(
            FileNotFoundException.class, renameItemId("src.txt"), renameItemId("missing/"));

    assertThat(e).hasMessageThat().contains(renamePath("missing/"));
    verifyNoRenameMoves();
  }

  @Test
  void rename_missingDestinationParent_throwsFileNotFoundException() throws IOException {
    stubRenameDefaults();
    stubRenameFile("src.txt", 1L);

    FileNotFoundException e =
        assertRenameThrows(
            FileNotFoundException.class,
            renameItemId("src.txt"),
            renameItemId("missing-parent/dst.txt"));

    assertThat(e).hasMessageThat().contains("destination parent does not exist");
    verifyNoRenameMoves();
  }

  @Test
  void rename_destinationParentIsFile_throwsFileNotFoundException() throws IOException {
    stubRenameDefaults();
    stubRenameFile("src.txt", 1L);
    stubRenameFile("parent", 3L);

    FileNotFoundException e =
        assertRenameThrows(
            FileNotFoundException.class, renameItemId("src.txt"), renameItemId("parent/dst.txt"));

    assertThat(e).hasMessageThat().contains(renamePath("parent/"));
    verifyNoRenameMoves();
  }

  @Test
  void rename_fileToItsOwnNameWithTrailingSlash_throwsFileNotFoundException() throws IOException {
    stubRenameDefaults();
    stubRenameFile("parent", 3L);

    assertRenameThrows(
        FileNotFoundException.class, renameItemId("parent"), renameItemId("parent/"));

    verifyNoRenameMoves();
  }

  @Test
  void rename_flatImplicitDirectory_movesChildrenWithoutPlaceholder() throws IOException {
    stubRenameDefaults();
    GcsItemInfo childA = renameObjectInfo("implicit/a.txt", 10L);
    GcsItemInfo childB = renameObjectInfo("implicit/sub/b.txt", 11L);
    doReturn(Optional.of(childA))
        .when(mockClient)
        .listFirstObjectWithPrefix(renameItemId("implicit/"));
    doReturn(GcsListPage.<GcsItemInfo>builder().setItems(List.of(childA, childB)).build())
        .when(mockClient)
        .listObjectsPage(eq(renameItemId("implicit/")), any());

    runRename(renameItemId("implicit"), renameItemId("renamed"));

    verifyRenameMove("implicit/a.txt", 10L, "renamed/a.txt");
    verifyRenameMove("implicit/sub/b.txt", 11L, "renamed/sub/b.txt");
    verify(mockClient, times(2)).moveObject(any(), any());
  }

  @Test
  void rename_hnsDirectory_renamesFolderWithoutMovingObjects() throws IOException {
    stubRenameDefaults();
    stubRenameHnsBucket();
    stubRenameHnsFolder("parent/src");
    stubRenameHnsFolder("parent/");

    runRename(renameHnsItemId("parent/src"), renameHnsItemId("parent/dst"));

    verify(mockClient).renameFolder(renameHnsItemId("parent/src/"), renameHnsItemId("parent/dst/"));
    verify(mockClient, never()).moveObject(any(), any());
    verify(mockClient, never()).createEmptyObject(any());
  }

  @Test
  void rename_hnsDirectoryWithSpacesNextToSlash_keepsSpaces() throws IOException {
    stubRenameDefaults();
    stubRenameHnsBucket();
    stubRenameHnsFolder(" dir/");

    try (GcsFileSystemImpl fs = newRenameFs(renameOptions().build())) {
      fs.rename(renameHnsItemId(" dir/").toUri(), renameHnsItemId("dir /").toUri());
    }

    verify(mockClient).renameFolder(renameHnsItemId(" dir/"), renameHnsItemId("dir /"));
  }

  @Test
  void rename_hnsDirectoryIntoExistingFolder_renamesUnderFolder() throws IOException {
    stubRenameDefaults();
    stubRenameHnsBucket();
    stubRenameHnsFolder("src/");
    stubRenameHnsFolder("target/");

    runRename(renameHnsItemId("src/"), renameHnsItemId("target/"), MOVE_INTO_EXISTING_DIRECTORY);

    verify(mockClient).renameFolder(renameHnsItemId("src/"), renameHnsItemId("target/src/"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"target", "target/"})
  void rename_hnsDirectoryOntoExistingFolder_defaultOptions_throwsFileAlreadyExists(String dst)
      throws IOException {
    stubRenameDefaults();
    stubRenameHnsBucket();
    stubRenameHnsFolder("src/");
    stubRenameHnsFolder("target");
    stubRenameHnsFolder("target/");

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class, renameHnsItemId("src/"), renameHnsItemId(dst));

    assertThat(e.getFile()).isEqualTo(renameHnsPath("target/"));
    assertThat(e.getOtherFile()).isNull();
    verifyNoRenameMoves();
    verify(mockClient, never()).getFolderInfo(renameHnsItemId("target/src/"));
  }

  @Test
  void rename_hnsFileOntoExistingFolderWithTrailingSlash_defaultOptions_throwsFileAlreadyExists()
      throws IOException {
    stubRenameDefaults();
    stubRenameHnsBucket();
    lenient()
        .doReturn(
            GcsItemInfo.builder()
                .setItemId(renameItemIdWithGen(HNS_RENAME_BUCKET, "src.txt", 7L))
                .setSize(16L)
                .setContentGeneration(7L)
                .setItemType(GcsItemInfo.ItemType.OBJECT)
                .build())
        .when(mockClient)
        .getGcsItemInfo(renameHnsItemId("src.txt"));
    stubRenameHnsFolder("target/");

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class,
            renameHnsItemId("src.txt"),
            renameHnsItemId("target/"));

    assertThat(e.getFile()).isEqualTo(renameHnsPath("target/"));
    assertThat(e.getOtherFile()).isNull();
    verifyNoRenameMoves();
    verify(mockClient, never()).getGcsItemInfo(renameHnsItemId("target/src.txt"));
  }

  @Test
  void rename_hnsFileOntoExistingFolderWithoutTrailingSlash_defaultOptions_throwsFileAlreadyExists()
      throws IOException {
    stubRenameDefaults();
    stubRenameHnsBucket();
    lenient()
        .doReturn(
            GcsItemInfo.builder()
                .setItemId(renameItemIdWithGen(HNS_RENAME_BUCKET, "src.txt", 7L))
                .setSize(16L)
                .setContentGeneration(7L)
                .setItemType(GcsItemInfo.ItemType.OBJECT)
                .build())
        .when(mockClient)
        .getGcsItemInfo(renameHnsItemId("src.txt"));
    stubRenameHnsFolder("target");

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class,
            renameHnsItemId("src.txt"),
            renameHnsItemId("target"));

    assertThat(e.getFile()).isEqualTo(renameHnsPath("target"));
    assertThat(e.getOtherFile()).isEqualTo(renameHnsPath("target/"));
    verifyNoRenameMoves();
    verify(mockClient, never()).getGcsItemInfo(renameHnsItemId("target/src.txt"));
  }

  @Test
  void rename_hnsDirectoryIntoFolderThatHasFolderWithSameName_throwsFileAlreadyExistsException()
      throws IOException {
    stubRenameDefaults();
    stubRenameHnsBucket();
    stubRenameHnsFolder("src/");
    stubRenameHnsFolder("target/");
    stubRenameHnsFolder("target/src/");

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class,
            renameHnsItemId("src/"),
            renameHnsItemId("target/"),
            MOVE_INTO_EXISTING_DIRECTORY);

    assertThat(e.getFile()).isEqualTo(renameHnsPath("target/src/"));
    verifyNoRenameMoves();
  }

  @Test
  void rename_hnsDirectoryToMissingFolderShadowedByFile_throwsFileAlreadyExistsException()
      throws IOException {
    stubRenameDefaults();
    stubRenameHnsBucket();
    stubRenameHnsFolder("srcDir/");
    lenient()
        .doReturn(
            GcsItemInfo.builder()
                .setItemId(renameItemIdWithGen(HNS_RENAME_BUCKET, "foo", 20L))
                .setSize(16L)
                .setContentGeneration(20L)
                .setItemType(GcsItemInfo.ItemType.OBJECT)
                .build())
        .when(mockClient)
        .getGcsItemInfo(renameHnsItemId("foo"));

    FileAlreadyExistsException e =
        assertRenameThrows(
            FileAlreadyExistsException.class, renameHnsItemId("srcDir/"), renameHnsItemId("foo/"));

    assertThat(e.getFile()).isEqualTo(renameHnsPath("foo/"));
    assertThat(e.getOtherFile()).isEqualTo(renameHnsPath("foo"));
    verifyNoRenameMoves();
  }

  @Test
  void rename_fileWithImplicitParent_createsParentPlaceholder() throws IOException {
    stubRenameDefaults();
    stubRenameFile("parent/src.txt", 10L);

    runRename(renameItemId("parent/src.txt"), renameItemId("dst.txt"));

    verify(mockClient).createEmptyObject(renameItemId("parent/"));
  }

  @Test
  void rename_implicitRepairDisabled_doesNotCreateParentPlaceholder() throws IOException {
    stubRenameDefaults();
    stubRenameFile("parent/src.txt", 10L);

    runRename(
        renameOptions().setAutoRepairImplicitDirectoriesEnabled(false).build(),
        renameItemId("parent/src.txt"),
        renameItemId("dst.txt"));

    verifyRenameMove("parent/src.txt", 10L, "dst.txt");
    verify(mockClient, never()).createEmptyObject(any());
  }

  @Test
  void rename_fileWithExplicitParent_doesNotCreateParentPlaceholder() throws IOException {
    stubRenameDefaults();
    stubRenameFile("parent/src.txt", 10L);
    doReturn(renamePlaceholderInfo("parent/", 5L))
        .when(mockClient)
        .getGcsItemInfo(renameItemId("parent/"));

    runRename(renameItemId("parent/src.txt"), renameItemId("dst.txt"));

    verifyRenameMove("parent/src.txt", 10L, "dst.txt");
    verify(mockClient, never()).createEmptyObject(any());
  }

  @Test
  void rename_parentProbeFails_movesWithoutRepairingParent() throws IOException {
    stubRenameDefaults();
    stubRenameFile("parent/src.txt", 10L);
    doThrow(new IOException("probe failed"))
        .when(mockClient)
        .getGcsItemInfo(renameItemId("parent/"));

    runRename(renameItemId("parent/src.txt"), renameItemId("dst.txt"));

    verifyRenameMove("parent/src.txt", 10L, "dst.txt");
    verify(mockClient, never()).createEmptyObject(any());
  }

  @Test
  void rename_parentProbeTimesOut_movesWithoutSettingInterruptFlag() throws IOException {
    stubRenameDefaults();
    stubRenameFile("parent/src.txt", 10L);
    // SocketTimeoutException extends InterruptedIOException, but the thread was not interrupted.
    doThrow(new SocketTimeoutException("probe timed out"))
        .when(mockClient)
        .getGcsItemInfo(renameItemId("parent/"));

    runRename(renameItemId("parent/src.txt"), renameItemId("dst.txt"));

    assertThat(Thread.interrupted()).isFalse();
    verifyRenameMove("parent/src.txt", 10L, "dst.txt");
  }

  @Test
  void rename_parentPlaceholderCreationFails_stillSucceeds() throws IOException {
    stubRenameDefaults();
    stubRenameFile("parent/src.txt", 10L);
    doThrow(new IOException("create failed"))
        .when(mockClient)
        .createEmptyObject(renameItemId("parent/"));

    runRename(renameItemId("parent/src.txt"), renameItemId("dst.txt"));

    verifyRenameMove("parent/src.txt", 10L, "dst.txt");
  }

  @Test
  void rename_parentProbeThrowsError_propagatesError() throws IOException {
    stubRenameDefaults();
    stubRenameFile("parent/src.txt", 10L);
    AssertionError probeError = new AssertionError("fatal probe");
    doThrow(probeError).when(mockClient).getGcsItemInfo(renameItemId("parent/"));

    AssertionError thrown =
        assertRenameThrows(
            AssertionError.class, renameItemId("parent/src.txt"), renameItemId("dst.txt"));

    assertThat(thrown).isSameInstanceAs(probeError);
  }

  @Test
  void rename_parentPlaceholderCreationThrowsError_propagatesError() throws IOException {
    stubRenameDefaults();
    stubRenameFile("parent/src.txt", 10L);
    AssertionError createError = new AssertionError("fatal create");
    doThrow(createError).when(mockClient).createEmptyObject(renameItemId("parent/"));

    AssertionError thrown =
        assertRenameThrows(
            AssertionError.class, renameItemId("parent/src.txt"), renameItemId("dst.txt"));

    assertThat(thrown).isSameInstanceAs(createError);
  }

  @Test
  void rename_moveFails_propagatesFailureWithoutRepairingParent() throws IOException {
    stubRenameDefaults();
    stubRenameFile("parent/src.txt", 10L);
    IOException moveFailure = new IOException("move failed");
    doThrow(moveFailure).when(mockClient).moveObject(any(), any());

    IOException thrown =
        assertRenameThrows(
            IOException.class, renameItemId("parent/src.txt"), renameItemId("dst.txt"));

    assertThat(thrown).isSameInstanceAs(moveFailure);
    verify(mockClient, never()).createEmptyObject(any());
  }

  @ParameterizedTest
  @MethodSource("moveFailures")
  void rename_moveThrows_cancelsParentProbe(Throwable moveFailure) throws Exception {
    stubRenameDefaults();
    GcsItemId parent = renameItemId("parent/");
    stubRenameFile("parent/src.txt", 10L);
    CountDownLatch probeStarted = new CountDownLatch(1);
    CountDownLatch probeInterrupted = new CountDownLatch(1);
    CountDownLatch releaseProbe = new CountDownLatch(1);
    doAnswer(
            inv -> {
              probeStarted.countDown();
              try {
                releaseProbe.await(5, TimeUnit.SECONDS);
              } catch (InterruptedException e) {
                probeInterrupted.countDown();
                Thread.currentThread().interrupt();
              }
              throw GcsExceptionUtil.createFileNotFoundException(parent);
            })
        .when(mockClient)
        .getGcsItemInfo(parent);
    doAnswer(
            inv -> {
              assertThat(probeStarted.await(5, TimeUnit.SECONDS)).isTrue();
              throw moveFailure;
            })
        .when(mockClient)
        .moveObject(any(), any());

    try (GcsFileSystemImpl fs =
        newRenameFs(renameOptions().setMetadataLookupParallelEnabled(true).build())) {
      Throwable thrown =
          assertThrows(
              moveFailure.getClass(),
              () -> fs.rename(renameItemId("parent/src.txt"), renameItemId("dst.txt")));
      assertThat(thrown).isSameInstanceAs(moveFailure);
      // Assert before fs.close() shuts down the status executor.
      assertThat(probeInterrupted.await(5, TimeUnit.SECONDS)).isTrue();
    } finally {
      releaseProbe.countDown();
    }
    verify(mockClient, never()).createEmptyObject(any());
  }

  private static Stream<Throwable> moveFailures() {
    return Stream.of(new IOException("move failed"), new AssertionError("fatal move"));
  }

  @Test
  void rename_interruptedWhileWaitingForParentProbe_succeedsAndStaysInterrupted() throws Exception {
    stubRenameDefaults();
    GcsItemId parent = renameItemId("parent/");
    stubRenameFile("parent/src.txt", 10L);
    CountDownLatch probeStarted = new CountDownLatch(1);
    CountDownLatch releaseProbe = new CountDownLatch(1);
    doAnswer(
            inv -> {
              probeStarted.countDown();
              releaseProbe.await(5, TimeUnit.SECONDS);
              throw GcsExceptionUtil.createFileNotFoundException(parent);
            })
        .when(mockClient)
        .getGcsItemInfo(parent);
    Thread callerThread = Thread.currentThread();
    doAnswer(
            inv -> {
              assertThat(probeStarted.await(5, TimeUnit.SECONDS)).isTrue();
              callerThread.interrupt();
              return null;
            })
        .when(mockClient)
        .moveObject(any(), any());
    boolean stillInterrupted;

    try (GcsFileSystemImpl fs =
        newRenameFs(renameOptions().setMetadataLookupParallelEnabled(true).build())) {
      try {
        fs.rename(renameItemId("parent/src.txt"), renameItemId("dst.txt"));
      } finally {
        // Read and clear the flag so that it does not leak into close() or other tests.
        stillInterrupted = Thread.interrupted();
        releaseProbe.countDown();
      }
    }

    assertThat(stillInterrupted).isTrue();
    verify(mockClient, never()).createEmptyObject(any());
  }

  @Test
  void rename_interruptedAfterParentProbeFinished_skipsRepairAndStaysInterrupted()
      throws IOException {
    stubRenameDefaults();
    stubRenameFile("parent/src.txt", 10L);
    ExecutorService statusExecutor = Executors.newSingleThreadExecutor();
    doAnswer(
            inv -> {
              // The single status thread runs tasks in order, so the parent probe has finished
              // once this later task has.
              statusExecutor.submit(() -> {}).get(5, TimeUnit.SECONDS);
              Thread.currentThread().interrupt();
              return null;
            })
        .when(mockClient)
        .moveObject(any(), any());
    boolean stillInterrupted;

    try (GcsFileSystemImpl fs = newRenameFsWithStatusExecutor(statusExecutor)) {
      try {
        fs.rename(renameItemId("parent/src.txt"), renameItemId("dst.txt"));
      } finally {
        // Read and clear the flag so that it does not leak into close() or other tests.
        stillInterrupted = Thread.interrupted();
      }
    }

    assertThat(stillInterrupted).isTrue();
    verify(mockClient).getGcsItemInfo(renameItemId("parent/"));
    verify(mockClient, never()).createEmptyObject(any());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"/file.txt", "/a/file.txt", "a//file.txt", "staging/../file.txt", "a/./file.txt"})
  void rename_flatMalformedOrDotSegmentSourceParent_skipsImplicitParentRepair(String srcPath)
      throws IOException {
    stubRenameDefaults();
    stubRenameFile(srcPath, 31L);

    runRename(renameItemId(srcPath), renameItemId("clean.txt"));

    verifyRenameMove(srcPath, 31L, "clean.txt");
    verify(mockClient, never()).createEmptyObject(any());
  }

  @Test
  void rename_statusExecutorRejectsParentProbe_movesWithoutRepairingParent() throws IOException {
    stubRenameDefaults();
    stubRenameFile("parent/src.txt", 10L);
    // The probes of the destination object, the destination directory and the source directory
    // are submitted before the parent probe.
    RejectingExecutorService statusExecutor = new RejectingExecutorService(/* accepted= */ 3);

    try (GcsFileSystemImpl fs = newRenameFsWithStatusExecutor(statusExecutor)) {
      fs.rename(renameItemId("parent/src.txt"), renameItemId("dst.txt"));
    }

    verifyRenameMove("parent/src.txt", 10L, "dst.txt");
    verify(mockClient, never()).createEmptyObject(any());
  }

  @Test
  void rename_concurrentCallsOnSingleThreadStatusExecutor_doNotDeadlock() throws Exception {
    stubRenameDefaults();
    int callerCount = 4;
    for (int i = 0; i < callerCount; i++) {
      stubRenameFile("dir" + i + "/file" + i + ".txt", i + 1L);
      stubRenameFlatDirectory("dst" + i + "/", i + 100L);
    }
    ExecutorService callerPool = Executors.newFixedThreadPool(callerCount);
    CountDownLatch allCallersReady = new CountDownLatch(callerCount);
    CountDownLatch start = new CountDownLatch(1);

    try (GcsFileSystemImpl fs =
        newRenameFsWithStatusExecutor(Executors.newSingleThreadExecutor())) {
      List<Future<Void>> renames = new ArrayList<>();
      for (int i = 0; i < callerCount; i++) {
        GcsItemId src = renameItemId("dir" + i + "/file" + i + ".txt");
        GcsItemId dst = renameItemId("dst" + i + "/moved" + i + ".txt");
        renames.add(
            callerPool.submit(
                () -> {
                  allCallersReady.countDown();
                  assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                  fs.rename(src, dst);
                  return null;
                }));
      }
      assertThat(allCallersReady.await(5, TimeUnit.SECONDS)).isTrue();
      start.countDown();
      for (Future<Void> rename : renames) {
        rename.get(5, TimeUnit.SECONDS);
      }
    } finally {
      callerPool.shutdownNow();
    }

    verify(mockClient, times(callerCount)).moveObject(any(), any());
  }

  @Test
  void rename_directoryToTrailingSlashDestinationWithUnreadableFilePath_moves() throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("staging/", 10L);
    doThrow(new AccessDeniedException(renamePath("final")))
        .when(mockClient)
        .getGcsItemInfo(renameItemId("final"));

    runRename(renameItemId("staging/"), renameItemId("final/"));

    verifyRenameMove("staging/", 10L, "final/");
  }

  @Test
  void rename_directoryIntoDirectoryWithUnreadableChildFilePath_movesUnderDirectory()
      throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("staging/", 10L);
    stubRenameFlatDirectory("target/", 11L);
    doThrow(new AccessDeniedException(renamePath("target/staging")))
        .when(mockClient)
        .getGcsItemInfo(renameItemId("target/staging"));

    runRename(renameItemId("staging/"), renameItemId("target/"), MOVE_INTO_EXISTING_DIRECTORY);

    verifyRenameMove("staging/", 10L, "target/staging/");
  }

  @Test
  void rename_hnsDirectoryToTrailingSlashDestinationWithUnreadableFilePath_renamesFolder()
      throws IOException {
    stubRenameDefaults();
    stubRenameHnsBucket();
    stubRenameHnsFolder("staging/");
    doThrow(new AccessDeniedException(renameHnsPath("final")))
        .when(mockClient)
        .getGcsItemInfo(renameHnsItemId("final"));

    runRename(renameHnsItemId("staging/"), renameHnsItemId("final/"));

    verify(mockClient).renameFolder(renameHnsItemId("staging/"), renameHnsItemId("final/"));
  }

  @Test
  void rename_destinationDirectoryProbeAccessDenied_throwsAccessDeniedException()
      throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("staging/", 10L);
    AccessDeniedException denied = new AccessDeniedException(renamePath("denied/"));
    doThrow(denied).when(mockClient).listFirstObjectWithPrefix(renameItemId("denied/"));

    AccessDeniedException thrown =
        assertRenameThrows(
            AccessDeniedException.class, renameItemId("staging/"), renameItemId("denied/"));

    assertThat(thrown).isSameInstanceAs(denied);
    verifyNoRenameMoves();
  }

  @Test
  void rename_resolvedChildDirectoryProbeAccessDenied_throwsAccessDeniedException()
      throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("staging/", 10L);
    stubRenameFlatDirectory("target/", 11L);
    AccessDeniedException denied = new AccessDeniedException(renamePath("target/staging/"));
    doThrow(denied).when(mockClient).listFirstObjectWithPrefix(renameItemId("target/staging/"));

    AccessDeniedException thrown =
        assertRenameThrows(
            AccessDeniedException.class,
            renameItemId("staging/"),
            renameItemId("target/"),
            MOVE_INTO_EXISTING_DIRECTORY);

    assertThat(thrown).isSameInstanceAs(denied);
    verifyNoRenameMoves();
  }

  @ParameterizedTest
  @MethodSource("malformedDirectorySrcAndDstCases")
  void rename_malformedDirectorySrc_throwsIllegalArgumentExceptionRegardlessOfDst(
      String malformedSrc, String dst) throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory(malformedSrc, 10L);
    stubRenameFlatDirectory("existing-dir/", 11L);
    stubRenameFile("existing-file", 12L);
    stubRenameFile("conflicting-file", 13L);

    // Use an eager status executor so an accidental startImplicitParentProbe call executes
    // getGcsItemInfo synchronously instead of staying unstarted in LazyExecutorService.
    try (GcsFileSystemImpl fs =
        newRenameFsWithStatusExecutor(MoreExecutors.newDirectExecutorService())) {
      assertThrows(
          IllegalArgumentException.class,
          () -> fs.rename(renameItemId(malformedSrc), renameItemId(dst)));
    }

    verifyNoRenameMoves();
    verify(mockClient, never()).listObjectsPage(any(), any());
    verify(mockClient, never()).createEmptyObject(any());
    if ("a//".equals(malformedSrc)) {
      verify(mockClient, never()).getGcsItemInfo(renameItemId("a/"));
    }
  }

  private static Stream<Arguments> malformedDirectorySrcAndDstCases() {
    List<String> malformedSources = List.of("/", "/dir/", "a//", "a//b/");
    List<String> destinations =
        List.of("dst/", "existing-dir/", "existing-file", "conflicting-file/", "missing/dst/");
    return malformedSources.stream()
        .flatMap(src -> destinations.stream().map(dst -> Arguments.of(src, dst)));
  }

  @ParameterizedTest
  @MethodSource("dotSegmentDirectorySrcAndDstCases")
  void rename_dotSegmentDirectorySrc_throwsIOExceptionRegardlessOfDst(
      String dotSegmentSrc, String dst) throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory(dotSegmentSrc, 10L);
    stubRenameFlatDirectory("existing-dir/", 11L);
    stubRenameFile("existing-file", 12L);
    stubRenameFile("conflicting-file", 13L);

    // Use an eager status executor so an accidental startImplicitParentProbe call executes
    // getGcsItemInfo synchronously instead of staying unstarted in LazyExecutorService.
    IOException e;
    try (GcsFileSystemImpl fs =
        newRenameFsWithStatusExecutor(MoreExecutors.newDirectExecutorService())) {
      e =
          assertThrowsExactly(
              IOException.class, () -> fs.rename(renameItemId(dotSegmentSrc), renameItemId(dst)));
    }

    assertThat(e).hasMessageThat().contains("source contains '.' or '..' path segment");
    verifyNoRenameMoves();
    verify(mockClient, never()).listObjectsPage(any(), any());
    verify(mockClient, never()).createEmptyObject(any());
    if ("parent/./".equals(dotSegmentSrc)) {
      verify(mockClient, never()).getGcsItemInfo(renameItemId("parent/"));
    }
  }

  private static Stream<Arguments> dotSegmentDirectorySrcAndDstCases() {
    List<String> dotSegmentSources = List.of("./", "../", "parent/./", "a/../b/");
    List<String> destinations =
        List.of("dst/", "existing-dir/", "existing-file", "conflicting-file/", "missing/dst/");
    return dotSegmentSources.stream()
        .flatMap(src -> destinations.stream().map(dst -> Arguments.of(src, dst)));
  }

  @Test
  void
      rename_flatDirectoryRetryAfterPartialFailureIntoMissingDst_defaultOptions_throwsFileAlreadyExists()
          throws IOException {
    Map<String, GcsItemInfo> objects = new LinkedHashMap<>();
    objects.put("src/", renamePlaceholderInfo("src/", 1L));
    objects.put("src/a.txt", renameObjectInfo("src/a.txt", 2L));
    objects.put("src/b.txt", renameObjectInfo("src/b.txt", 3L));
    objects.put("src/_SUCCESS", renameObjectInfo("src/_SUCCESS", 4L));
    AtomicBoolean failFirstB = new AtomicBoolean(true);
    stubStatefulFlatObjects(objects, "src/b.txt", failFirstB);

    GcsFileSystemOptions options = renameOptions().setMarkerFilePattern("_SUCCESS").build();
    try (GcsFileSystemImpl fs = newRenameFs(options)) {
      IOException firstFailure =
          assertThrows(
              IOException.class, () -> fs.rename(renameItemId("src/"), renameItemId("dst/")));
      assertThat(firstFailure).hasMessageThat().contains("transient move failure");
      assertThat(objects.keySet())
          .containsExactly("dst/", "dst/a.txt", "src/b.txt", "src/_SUCCESS");

      // With default exact-target semantics, retrying sees dst/ already exists and fails fast
      // before moving any remaining objects or markers.
      FileAlreadyExistsException retryFailure =
          assertThrows(
              FileAlreadyExistsException.class,
              () -> fs.rename(renameItemId("src/"), renameItemId("dst/")));
      assertThat(retryFailure.getFile()).isEqualTo(renamePath("dst/"));
    }

    assertThat(objects.keySet()).containsExactly("dst/", "dst/a.txt", "src/b.txt", "src/_SUCCESS");
  }

  @Test
  void
      rename_flatDirectoryRetryAfterPartialFailureIntoMissingDst_nestsRemainingObjectsUnderDstLeaf()
          throws IOException {
    Map<String, GcsItemInfo> objects = new LinkedHashMap<>();
    objects.put("src/", renamePlaceholderInfo("src/", 1L));
    objects.put("src/a.txt", renameObjectInfo("src/a.txt", 2L));
    objects.put("src/b.txt", renameObjectInfo("src/b.txt", 3L));
    objects.put("src/_SUCCESS", renameObjectInfo("src/_SUCCESS", 4L));
    AtomicBoolean failFirstB = new AtomicBoolean(true);
    stubStatefulFlatObjects(objects, "src/b.txt", failFirstB);

    GcsFileSystemOptions options = renameOptions().setMarkerFilePattern("_SUCCESS").build();
    try (GcsFileSystemImpl fs = newRenameFs(options)) {
      IOException firstFailure =
          assertThrows(
              IOException.class,
              () ->
                  fs.rename(
                      renameItemId("src/"), renameItemId("dst/"), MOVE_INTO_EXISTING_DIRECTORY));
      assertThat(firstFailure).hasMessageThat().contains("transient move failure");
      assertThat(objects.keySet())
          .containsExactly("dst/", "dst/a.txt", "src/b.txt", "src/_SUCCESS");

      // With moveIntoExistingDirectory enabled, retrying with the same (src, dst) sees dst/ as an
      // existing directory and nests the remaining objects (including markers) under dst/src/.
      fs.rename(renameItemId("src/"), renameItemId("dst/"), MOVE_INTO_EXISTING_DIRECTORY);
    }

    assertThat(objects.keySet())
        .containsExactly("dst/", "dst/a.txt", "dst/src/b.txt", "dst/src/_SUCCESS");
  }

  @Test
  void
      rename_flatDirectoryRetryAfterPartialFailureWhenChildNamedLikeSrcMoved_throwsFileAlreadyExists()
          throws IOException {
    Map<String, GcsItemInfo> objects = new LinkedHashMap<>();
    objects.put("src/b.txt", renameObjectInfo("src/b.txt", 2L));
    objects.put("src/src/a.txt", renameObjectInfo("src/src/a.txt", 3L));
    AtomicBoolean failFirstB = new AtomicBoolean(true);
    stubStatefulFlatObjects(objects, "src/b.txt", failFirstB);

    try (GcsFileSystemImpl fs = newRenameFs(renameOptions().build())) {
      assertThrows(
          IOException.class,
          () ->
              fs.rename(renameItemId("src/"), renameItemId("dst/"), MOVE_INTO_EXISTING_DIRECTORY));
      assertThat(objects.keySet()).containsExactly("src/b.txt", "dst/src/a.txt");

      FileAlreadyExistsException retryFailure =
          assertThrows(
              FileAlreadyExistsException.class,
              () ->
                  fs.rename(
                      renameItemId("src/"), renameItemId("dst/"), MOVE_INTO_EXISTING_DIRECTORY));
      assertThat(retryFailure.getFile()).isEqualTo(renamePath("dst/src/"));
    }

    assertThat(objects.keySet()).containsExactly("src/b.txt", "dst/src/a.txt");
  }

  @Test
  void rename_directory_resolvesBucketStrategyOnlyOnce() throws IOException {
    stubRenameDefaults();
    stubRenameFlatDirectory("src/", 10L);

    runRename(renameItemId("src/"), renameItemId("dst/"));

    verifyRenameMove("src/", 10L, "dst/");
    verify(mockClient, times(1)).getBucketProperties(TEST_BUCKET);
  }

  @Test
  void rename_fileIntoExistingDirectory_resolvesBucketStrategyOnlyOnce() throws IOException {
    stubRenameDefaults();
    stubRenameFile("src.txt", 7L);
    stubRenameFlatDirectory("target/", 8L);

    runRename(renameItemId("src.txt"), renameItemId("target/"), MOVE_INTO_EXISTING_DIRECTORY);

    verifyRenameMove("src.txt", 7L, "target/src.txt");
    verify(mockClient, times(1)).getBucketProperties(TEST_BUCKET);
  }

  private void stubStatefulFlatObjects(
      Map<String, GcsItemInfo> objects, String failOnceSrcName, AtomicBoolean failOnceFlag)
      throws IOException {
    lenient()
        .doAnswer(
            inv -> {
              GcsItemId id = inv.getArgument(0);
              String name = id.getObjectName().orElse("");
              GcsItemInfo info = objects.get(name);
              if (info == null) {
                throw GcsExceptionUtil.createFileNotFoundException(id);
              }
              return info;
            })
        .when(mockClient)
        .getGcsItemInfo(any());
    lenient()
        .doAnswer(
            inv -> {
              GcsItemId dirId = inv.getArgument(0);
              String prefix = dirId.getObjectName().orElse("");
              return objects.entrySet().stream()
                  .filter(e -> e.getKey().startsWith(prefix))
                  .map(Map.Entry::getValue)
                  .findFirst();
            })
        .when(mockClient)
        .listFirstObjectWithPrefix(any());
    lenient()
        .doAnswer(
            inv -> {
              GcsItemId dirId = inv.getArgument(0);
              String prefix = dirId.getObjectName().orElse("");
              GcsItemInfo prefixObj = objects.get(prefix);
              List<GcsItemInfo> items = new ArrayList<>();
              for (Map.Entry<String, GcsItemInfo> entry : objects.entrySet()) {
                if (entry.getKey().startsWith(prefix) && !entry.getKey().equals(prefix)) {
                  items.add(entry.getValue());
                }
              }
              GcsListPage.Builder<GcsItemInfo> page = GcsListPage.<GcsItemInfo>builder();
              if (prefixObj != null) {
                page.setPrefixObject(prefixObj);
              }
              return page.setItems(items).build();
            })
        .when(mockClient)
        .listObjectsPage(any(), any());
    lenient()
        .doAnswer(
            inv -> {
              GcsItemId srcId = inv.getArgument(0);
              GcsItemId dstId = inv.getArgument(1);
              String srcName = srcId.getObjectName().orElseThrow();
              String dstName = dstId.getObjectName().orElseThrow();
              if (failOnceSrcName.equals(srcName) && failOnceFlag.compareAndSet(true, false)) {
                throw new IOException("transient move failure for " + srcName);
              }
              GcsItemInfo existing = objects.remove(srcName);
              if (existing == null) {
                throw GcsExceptionUtil.createFileNotFoundException(srcId);
              }
              long movedGen = existing.getContentGeneration().orElse(0L) + 100L;
              GcsItemInfo moved =
                  existing.getItemType() == GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY
                      ? renamePlaceholderInfo(dstName, movedGen)
                      : renameObjectInfo(dstName, movedGen);
              objects.put(dstName, moved);
              return null;
            })
        .when(mockClient)
        .moveObject(any(), any());
  }

  private static final byte[] RENAME_CRC_A = new byte[] {1, 2, 3, 4};
  private static final byte[] RENAME_MD5_A = new byte[] {9, 10, 11, 12};
  private static final String HNS_RENAME_BUCKET = "hns-rename-bucket";

  private static GcsItemId renameItemId(String objectName) {
    return renameItemId(TEST_BUCKET, objectName);
  }

  private static GcsItemId renameItemId(String bucket, String objectName) {
    return GcsItemId.builder().setBucketName(bucket).setObjectName(objectName).build();
  }

  private static GcsItemId renameItemIdWithGen(String objectName, long gen) {
    return renameItemIdWithGen(TEST_BUCKET, objectName, gen);
  }

  private static GcsItemId renameItemIdWithGen(String bucket, String objectName, long gen) {
    return GcsItemId.builder()
        .setBucketName(bucket)
        .setObjectName(objectName)
        .setContentGeneration(gen)
        .build();
  }

  private static GcsItemId renameHnsItemId(String objectName) {
    return renameItemId(HNS_RENAME_BUCKET, objectName);
  }

  /** Returns the {@code gs://} path of an object or folder in the HNS bucket. */
  private static String renameHnsPath(String objectName) {
    return "gs://" + HNS_RENAME_BUCKET + "/" + objectName;
  }

  private static GcsItemId renameBucketId() {
    return GcsItemId.builder().setBucketName(TEST_BUCKET).build();
  }

  /** Returns the {@code gs://} path of an object in the test bucket. */
  private static String renamePath(String objectName) {
    return "gs://" + TEST_BUCKET + "/" + objectName;
  }

  /** Makes lookups of objects, flat directories and folders report that nothing exists. */
  private void stubRenameDefaults() throws IOException {
    lenient()
        .doAnswer(
            inv -> {
              throw GcsExceptionUtil.createFileNotFoundException(inv.getArgument(0));
            })
        .when(mockClient)
        .getGcsItemInfo(any());
    lenient().when(mockClient.listFirstObjectWithPrefix(any())).thenReturn(Optional.empty());
    lenient()
        .doAnswer(
            inv -> {
              throw GcsExceptionUtil.createFileNotFoundException(inv.getArgument(0));
            })
        .when(mockClient)
        .getFolderInfo(any());
  }

  /** Stubs an object in the test bucket. Call after {@link #stubRenameDefaults()}. */
  private void stubRenameFile(String objectName, long gen) throws IOException {
    lenient()
        .doReturn(renameObjectInfo(objectName, gen))
        .when(mockClient)
        .getGcsItemInfo(renameItemId(objectName));
  }

  /**
   * Stubs a flat directory of the test bucket that has a placeholder object and no children. Call
   * after {@link #stubRenameDefaults()}.
   */
  private void stubRenameFlatDirectory(String dirName, long gen) throws IOException {
    GcsItemId dirId = renameItemId(dirName);
    GcsItemInfo placeholder = renamePlaceholderInfo(dirName, gen);
    lenient().doReturn(Optional.of(placeholder)).when(mockClient).listFirstObjectWithPrefix(dirId);
    lenient()
        .doReturn(GcsListPage.<GcsItemInfo>builder().setPrefixObject(placeholder).build())
        .when(mockClient)
        .listObjectsPage(eq(dirId), any());
  }

  private void stubRenameHnsBucket() throws IOException {
    lenient()
        .when(mockClient.getBucketProperties(HNS_RENAME_BUCKET))
        .thenReturn(BucketProperties.create(true, false));
  }

  /**
   * Stubs a folder of the HNS bucket. {@code lookupName} is the object name that the folder is
   * looked up with, with or without a trailing slash. Call after {@link #stubRenameDefaults()}.
   */
  private void stubRenameHnsFolder(String lookupName) throws IOException {
    GcsItemId lookupId = renameHnsItemId(lookupName);
    lenient()
        .doReturn(GcsItemInfo.createFolder(lookupId.toDirectoryId(), 1L, 1L, 1L))
        .when(mockClient)
        .getFolderInfo(lookupId);
  }

  /** Options for a rename on the calling thread: no status pool and no batch threads. */
  private GcsFileSystemOptions.Builder renameOptions() {
    return testOptionsBuilder()
        .setMetadataLookupParallelEnabled(false)
        .setGcsClientOptions(GcsClientOptions.builder().setBatchThreads(0).build());
  }

  private GcsFileSystemImpl newRenameFs(GcsFileSystemOptions options) {
    return new GcsFileSystemImpl(mockClient, options);
  }

  private GcsFileSystemImpl newRenameFsWithStatusExecutor(ExecutorService statusExecutor) {
    return new GcsFileSystemImpl(mockClient, renameOptions().build()) {
      @Override
      Supplier<ExecutorService> initializeStatusExecutionServiceSupplier() {
        return () -> statusExecutor;
      }
    };
  }

  /** Renames on a new file system with {@link #renameOptions()} and closes it. */
  private void runRename(GcsItemId src, GcsItemId dst) throws IOException {
    runRename(renameOptions().build(), src, dst);
  }

  private void runRename(GcsItemId src, GcsItemId dst, GcsRenameOptions gcsRenameOptions)
      throws IOException {
    try (GcsFileSystemImpl fs = newRenameFs(renameOptions().build())) {
      fs.rename(src, dst, gcsRenameOptions);
    }
  }

  private void runRename(GcsFileSystemOptions options, GcsItemId src, GcsItemId dst)
      throws IOException {
    try (GcsFileSystemImpl fs = newRenameFs(options)) {
      fs.rename(src, dst);
    }
  }

  /** Renames on a new file system and returns the exception that the rename must throw. */
  private <T extends Throwable> T assertRenameThrows(
      Class<T> expectedType, GcsItemId src, GcsItemId dst) {
    try (GcsFileSystemImpl fs = newRenameFs(renameOptions().build())) {
      return assertThrows(expectedType, () -> fs.rename(src, dst));
    }
  }

  private <T extends Throwable> T assertRenameThrows(
      Class<T> expectedType, GcsItemId src, GcsItemId dst, GcsRenameOptions gcsRenameOptions) {
    try (GcsFileSystemImpl fs = newRenameFs(renameOptions().build())) {
      return assertThrows(expectedType, () -> fs.rename(src, dst, gcsRenameOptions));
    }
  }

  /** Like {@link #assertRenameThrows}, but a subclass of {@code expectedType} does not pass. */
  private <T extends Throwable> T assertRenameThrowsExactly(
      Class<T> expectedType, GcsItemId src, GcsItemId dst) {
    try (GcsFileSystemImpl fs = newRenameFs(renameOptions().build())) {
      return assertThrowsExactly(expectedType, () -> fs.rename(src, dst));
    }
  }

  private <T extends Throwable> T assertRenameThrowsExactly(
      Class<T> expectedType, GcsItemId src, GcsItemId dst, GcsRenameOptions gcsRenameOptions) {
    try (GcsFileSystemImpl fs = newRenameFs(renameOptions().build())) {
      return assertThrowsExactly(expectedType, () -> fs.rename(src, dst, gcsRenameOptions));
    }
  }

  /**
   * Asserts that {@code action} throws {@code expectedType} and leaves the calling thread
   * interrupted. Clears the interrupt flag so that it does not leak into other tests.
   */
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

  private void verifyRenameMove(String srcName, long srcGen, String dstName) throws IOException {
    verify(mockClient)
        .moveObject(renameItemIdWithGen(srcName, srcGen), renameItemIdWithGen(dstName, 0L));
  }

  private void verifyNoRenameMoves() throws IOException {
    verify(mockClient, never()).moveObject(any(), any());
    verify(mockClient, never()).renameFolder(any(), any());
  }

  private static GcsItemInfo renameObjectInfo(String objectName, long gen) {
    return itemInfoWithChecksums(objectName, gen, RENAME_MD5_A, RENAME_CRC_A);
  }

  private static GcsItemInfo itemInfoWithChecksums(
      String objectName, long gen, byte[] md5, byte[] crc) {
    GcsItemInfo.Builder builder =
        GcsItemInfo.builder()
            .setItemId(renameItemIdWithGen(objectName, gen))
            .setSize(16L)
            .setContentGeneration(gen)
            .setItemType(GcsItemInfo.ItemType.OBJECT);
    if (md5 != null || crc != null) {
      builder.setVerificationAttributes(VerificationAttributes.create(md5, crc));
    }
    return builder.build();
  }

  private static GcsItemInfo renamePlaceholderInfo(String dirName, long gen) {
    return GcsItemInfo.builder()
        .setItemId(renameItemIdWithGen(dirName, gen))
        .setSize(0L)
        .setContentGeneration(gen)
        .setVerificationAttributes(VerificationAttributes.create(RENAME_MD5_A, RENAME_CRC_A))
        .setItemType(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY)
        .build();
  }

  /** Runs tasks on one thread and rejects every task after the first {@code accepted} tasks. */
  private static final class RejectingExecutorService extends AbstractExecutorService {
    private final ExecutorService delegate = Executors.newSingleThreadExecutor();
    private final AtomicInteger remainingAccepted;

    RejectingExecutorService(int accepted) {
      this.remainingAccepted = new AtomicInteger(accepted);
    }

    @Override
    public void shutdown() {
      delegate.shutdown();
    }

    @Override
    public List<Runnable> shutdownNow() {
      return delegate.shutdownNow();
    }

    @Override
    public boolean isShutdown() {
      return delegate.isShutdown();
    }

    @Override
    public boolean isTerminated() {
      return delegate.isTerminated();
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
      return delegate.awaitTermination(timeout, unit);
    }

    @Override
    public void execute(Runnable command) {
      if (remainingAccepted.getAndDecrement() <= 0) {
        throw new RejectedExecutionException("shutting down");
      }
      delegate.execute(command);
    }
  }
}
