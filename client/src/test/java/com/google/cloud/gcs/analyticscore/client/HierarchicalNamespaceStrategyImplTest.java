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
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.file.FileAlreadyExistsException;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class HierarchicalNamespaceStrategyImplTest {

  private static final String TEST_BUCKET = "test-hns-bucket";
  private static final String TEST_FOLDER = "my-folder";

  private GcsClient mockClient;
  private HierarchicalNamespaceStrategyImpl strategy;

  @BeforeEach
  void setUp() {
    mockClient = mock(GcsClient.class);
    strategy = new HierarchicalNamespaceStrategyImpl(mockClient);
  }

  @Test
  void createDirectory_validItemIdWithTrailingSlash_createsFolderWithoutTrailingSlash()
      throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/subdir/").build();
    GcsItemId expectedItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/subdir").build();

    strategy.createDirectory(itemId);

    verify(mockClient).createFolder(expectedItemId, true);
  }

  @Test
  void createDirectory_validItemIdWithoutTrailingSlash_createsFolderWithoutTrailingSlash()
      throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/subdir").build();
    GcsItemId expectedItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/subdir").build();

    strategy.createDirectory(itemId);

    verify(mockClient).createFolder(expectedItemId, true);
  }

  @Test
  void createDirectory_alreadyExists_suppressesException() throws IOException {
    GcsItemId itemId = GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/").build();
    GcsItemId expectedItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir").build();
    doThrow(new FileAlreadyExistsException("dir"))
        .when(mockClient)
        .createFolder(expectedItemId, true);

    assertDoesNotThrow(() -> strategy.createDirectory(itemId));
  }

  @Test
  void createDirectory_ioException_propagatesException() throws IOException {
    GcsItemId itemId = GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/").build();
    GcsItemId expectedItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir").build();
    doThrow(new IOException("Network failure")).when(mockClient).createFolder(expectedItemId, true);

    assertThat(assertThrows(IOException.class, () -> strategy.createDirectory(itemId)))
        .hasMessageThat()
        .isEqualTo("Network failure");
  }

  @Test
  void createDirectory_nullOrNonObjectItemId_throwsException() {
    GcsItemId bucketItemId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();

    assertThrows(NullPointerException.class, () -> strategy.createDirectory(null));
    assertThrows(IllegalArgumentException.class, () -> strategy.createDirectory(bucketItemId));
  }

  @ParameterizedTest
  @ValueSource(strings = {"/", "//", "/dir/subdir", "dir//subdir", "dir/subdir//"})
  void createDirectory_leadingOrConsecutiveSlashes_throwsIllegalArgumentException(
      String invalidObjectName) {
    GcsItemId invalidItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(invalidObjectName).build();

    assertThrows(IllegalArgumentException.class, () -> strategy.createDirectory(invalidItemId));
    verifyNoInteractions(mockClient);
  }

  @Test
  void getDirectoryInfo_nullItemId_throwsNullPointerException() {
    assertThrows(NullPointerException.class, () -> strategy.getDirectoryInfo(null));
  }

  @Test
  void getDirectoryInfo_folderExists_returnsFolderItemInfo() throws IOException {
    GcsItemId folderId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_FOLDER).build();
    GcsItemId folderDirId = folderId.toDirectoryId();
    GcsItemInfo folderInfo =
        GcsItemInfo.builder()
            .setItemId(folderDirId)
            .setSize(0L)
            .setItemType(GcsItemInfo.ItemType.NATIVE_FOLDER)
            .build();
    when(mockClient.getFolderInfo(eq(folderId))).thenReturn(folderInfo);

    GcsItemInfo result = strategy.getDirectoryInfo(folderId);

    assertThat(result).isSameInstanceAs(folderInfo);
  }

  @Test
  void getDirectoryInfo_folderNotFound_throwsFileNotFoundException() throws IOException {
    GcsItemId folderId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_FOLDER).build();
    when(mockClient.getFolderInfo(eq(folderId)))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(folderId));

    FileNotFoundException e =
        assertThrows(FileNotFoundException.class, () -> strategy.getDirectoryInfo(folderId));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Location does not exist or generation not found: gs://"
                + TEST_BUCKET
                + "/"
                + TEST_FOLDER);
    verify(mockClient).getFolderInfo(folderId);
  }

  @Test
  void getDirectoryInfo_getFolderInfoThrowsIOException_throwsIOException() throws IOException {
    GcsItemId folderId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_FOLDER).build();
    when(mockClient.getFolderInfo(eq(folderId)))
        .thenThrow(new IOException("GCS folder lookup failure"));

    IOException e = assertThrows(IOException.class, () -> strategy.getDirectoryInfo(folderId));

    assertThat(e).hasMessageThat().contains("GCS folder lookup failure");
  }

  @Test
  void getDirectoryInfo_inferImplicitDirectoriesFalse_stillQueriesNativeFolder()
      throws IOException {
    GcsItemId folderId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_FOLDER).build();
    GcsItemInfo folderInfo =
        GcsItemInfo.builder()
            .setItemId(folderId.toDirectoryId())
            .setSize(0L)
            .setItemType(GcsItemInfo.ItemType.NATIVE_FOLDER)
            .build();
    when(mockClient.getFolderInfo(eq(folderId))).thenReturn(folderInfo);

    GcsItemInfo result = strategy.getDirectoryInfo(folderId, /* inferImplicitDirectories= */ false);

    assertThat(result).isSameInstanceAs(folderInfo);
    verify(mockClient).getFolderInfo(folderId);
  }

  @Test
  void listDirectory_nullItemId_throwsNullPointerException() {
    assertThrows(NullPointerException.class, () -> strategy.listDirectory(null));
  }

  @Test
  void listDirectory_childrenListed_returnsObjectsAndFoldersAsInferredDirectories()
      throws IOException {
    GcsItemId folderId = createGcsItemId(TEST_FOLDER + "/");
    GcsItemInfo file =
        GcsItemInfo.builder()
            .setItemId(createGcsItemId(TEST_FOLDER + "/file.txt"))
            .setSize(100L)
            .build();
    GcsItemId childFolderId = createGcsItemId(TEST_FOLDER + "/child/");
    when(mockClient.listObjectsPage(folderId, GcsListOptions.LIST_DIRECTORY_HNS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(List.of(file))
                .setPrefixes(List.of(childFolderId))
                .build());

    List<GcsItemInfo> children = strategy.listDirectory(folderId);

    assertThat(children)
        .containsExactly(file, GcsItemInfo.createInferredDirectory(childFolderId))
        .inOrder();
  }

  @Test
  void listDirectory_childrenListed_doesNotLookUpFolder() throws IOException {
    GcsItemId folderId = createGcsItemId(TEST_FOLDER + "/");
    when(mockClient.listObjectsPage(folderId, GcsListOptions.LIST_DIRECTORY_HNS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixes(List.of(createGcsItemId(TEST_FOLDER + "/child/")))
                .build());

    strategy.listDirectory(folderId);

    verify(mockClient, never()).getFolderInfo(any());
  }

  @Test
  void listDirectory_onlyOwnPlaceholderListed_returnsEmptyListWithoutFolderLookup()
      throws IOException {
    GcsItemId folderId = createGcsItemId(TEST_FOLDER + "/");
    when(mockClient.listObjectsPage(folderId, GcsListOptions.LIST_DIRECTORY_HNS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(GcsItemInfo.createPlaceholderDirectory(folderId))
                .build());

    List<GcsItemInfo> children = strategy.listDirectory(folderId);

    assertThat(children).isEmpty();
    verify(mockClient, never()).getFolderInfo(any());
  }

  @ParameterizedTest
  @ValueSource(strings = {TEST_FOLDER, TEST_FOLDER + "/"})
  void listDirectory_nothingListedAndFolderExists_returnsEmptyList(String objectName)
      throws IOException {
    GcsItemId itemId = createGcsItemId(objectName);
    when(mockClient.listObjectsPage(itemId.toDirectoryId(), GcsListOptions.LIST_DIRECTORY_HNS))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().build());
    when(mockClient.getFolderInfo(itemId))
        .thenReturn(GcsItemInfo.createFolder(itemId.toDirectoryId(), 1L, 1L, 1L));

    List<GcsItemInfo> children = strategy.listDirectory(itemId);

    assertThat(children).isEmpty();
  }

  @Test
  void listDirectory_nothingListedAndFolderMissing_propagatesFileNotFoundException()
      throws IOException {
    GcsItemId itemId = createGcsItemId(TEST_FOLDER);
    FileNotFoundException expected = GcsExceptionUtil.createFileNotFoundException(itemId);
    when(mockClient.listObjectsPage(itemId.toDirectoryId(), GcsListOptions.LIST_DIRECTORY_HNS))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().build());
    when(mockClient.getFolderInfo(itemId)).thenThrow(expected);

    FileNotFoundException actual =
        assertThrows(FileNotFoundException.class, () -> strategy.listDirectory(itemId));

    assertThat(actual).isSameInstanceAs(expected);
  }

  @Test
  void listDirectory_nothingListedForBucket_returnsEmptyListWithoutFolderLookup()
      throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    when(mockClient.listObjectsPage(bucketId, GcsListOptions.LIST_DIRECTORY_HNS))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().build());

    List<GcsItemInfo> children = strategy.listDirectory(bucketId);

    assertThat(children).isEmpty();
    verify(mockClient, never()).getFolderInfo(any());
  }

  @Test
  void renameDirectory_validAndSpacePaddedFolderIds_delegatesNormalizedToRenameFolder()
      throws IOException {
    strategy.renameDirectory(itemIdWithGen("a/src", 5L), createGcsItemId("a/dst"));
    strategy.renameDirectory(createGcsItemId(" dir/"), createGcsItemId("dir /"));

    verify(mockClient).renameFolder(createGcsItemId("a/src/"), createGcsItemId("a/dst/"));
    verify(mockClient).renameFolder(createGcsItemId(" dir/"), createGcsItemId("dir /"));
  }

  @ParameterizedTest
  @ValueSource(strings = {".", "..", "a/./b/", "a/../b/"})
  void renameDirectory_dotSegmentInSourceOrDestination_throwsIOExceptionWithoutCallingClient(
      String invalidPath) {
    IOException srcEx =
        assertThrows(
            IOException.class,
            () ->
                strategy.renameDirectory(createGcsItemId(invalidPath), createGcsItemId("clean/")));
    assertThat(srcEx).hasMessageThat().contains("source contains '.' or '..' path segment");

    IOException dstEx =
        assertThrows(
            IOException.class,
            () ->
                strategy.renameDirectory(createGcsItemId("clean/"), createGcsItemId(invalidPath)));
    assertThat(dstEx).hasMessageThat().contains("destination contains '.' or '..' path segment");
    verifyNoInteractions(mockClient);
  }

  @ParameterizedTest
  @ValueSource(strings = {"/", "/dst/", "a//", "a//b/"})
  void renameDirectory_malformedDestinationSlashes_throwsIllegalArgumentException(
      String invalidDst) {
    assertThrows(
        IllegalArgumentException.class,
        () -> strategy.renameDirectory(createGcsItemId("clean/"), createGcsItemId(invalidDst)));
    verifyNoInteractions(mockClient);
  }

  @ParameterizedTest
  @ValueSource(strings = {"/", "/src/", "a//", "a//b/"})
  void renameDirectory_malformedSourceSlashes_throwsIllegalArgumentException(String invalidSrc) {
    assertThrows(
        IllegalArgumentException.class,
        () -> strategy.renameDirectory(createGcsItemId(invalidSrc), createGcsItemId("clean/")));
    verifyNoInteractions(mockClient);
  }

  @Test
  void renameDirectory_sameDirectory_throwsIllegalArgumentException() {
    assertThrows(
        IllegalArgumentException.class,
        () -> strategy.renameDirectory(createGcsItemId("src"), itemIdWithGen("src/", 5L)));
    verifyNoInteractions(mockClient);
  }

  @ParameterizedTest
  @ValueSource(strings = {"src/sub/", "src/a/b"})
  void renameDirectory_destinationInsideSource_throwsIllegalArgumentException(String nestedDst) {
    assertThrows(
        IllegalArgumentException.class,
        () -> strategy.renameDirectory(createGcsItemId("src/"), createGcsItemId(nestedDst)));
    verifyNoInteractions(mockClient);
  }

  @ParameterizedTest
  @ValueSource(strings = {"top/", "top/sub"})
  void renameDirectory_destinationIsParentOfSource_throwsIllegalArgumentException(
      String parentDst) {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            strategy.renameDirectory(createGcsItemId("top/sub/deep/"), createGcsItemId(parentDst)));
    verifyNoInteractions(mockClient);
  }

  @Test
  void renameDirectory_crossBucket_throwsIllegalArgumentException() {
    GcsItemId otherBucketDst =
        GcsItemId.builder().setBucketName("other-bucket").setObjectName("dst/").build();
    assertThrows(
        IllegalArgumentException.class,
        () -> strategy.renameDirectory(createGcsItemId("src/"), otherBucketDst));
    verifyNoInteractions(mockClient);
  }

  @Test
  void renameDirectory_interruptedBeforeRenameFolder_throwsInterruptedIOException() {
    Thread.currentThread().interrupt();
    boolean stillInterrupted;
    try {
      assertThrows(
          InterruptedIOException.class,
          () -> strategy.renameDirectory(createGcsItemId("src/"), createGcsItemId("dst/")));
    } finally {
      stillInterrupted = Thread.interrupted();
    }
    assertThat(stillInterrupted).isTrue();
    verifyNoInteractions(mockClient);
  }

  private static GcsItemId itemIdWithGen(String objectName, long gen) {
    return GcsItemId.builder()
        .setBucketName(TEST_BUCKET)
        .setObjectName(objectName)
        .setContentGeneration(gen)
        .build();
  }

  private static GcsItemId createGcsItemId(String objectName) {
    return GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(objectName).build();
  }
}
