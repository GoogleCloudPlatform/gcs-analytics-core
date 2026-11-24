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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.api.gax.rpc.UnimplementedException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;

class HierarchicalNamespaceStrategyImplTest {

  private static final String TEST_BUCKET = "test-hns-bucket";
  private static final String TEST_FOLDER = "my-folder";

  private GcsClient mockClient;
  private HierarchicalNamespaceStrategyImpl strategy;

  @BeforeEach
  void setUp() throws IOException {
    mockClient = mock(GcsClient.class);
    doCallRealMethod().when(mockClient).deleteObjects(any());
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
  void shouldRepairImplicitParentDirectory_returnsFalse() {
    assertThat(strategy.shouldRepairImplicitParentDirectory()).isFalse();
  }

  @Test
  void deleteDirectory_nonRecursiveEmptyFolder_deletesFolder() throws IOException {
    GcsItemId folderId = createFolderId(TEST_FOLDER + "/");
    when(mockClient.listObjectsPage(eq(folderId), any(GcsListOptions.class)))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().build());

    strategy.deleteDirectory(folderInfo(folderId), /* recursive= */ false);

    verify(mockClient).deleteFolder(folderId);
    verify(mockClient, never()).deleteObject(any());
  }

  @ParameterizedTest
  @MethodSource("nonEmptyHnsDirectoryPages")
  void deleteDirectory_nonRecursiveNonEmpty_throwsDirectoryNotEmptyException(
      GcsListPage<GcsItemInfo> page) throws IOException {
    GcsItemId folderId = createFolderId(TEST_FOLDER + "/");
    when(mockClient.listObjectsPage(eq(folderId), any(GcsListOptions.class))).thenReturn(page);

    DirectoryNotEmptyException e =
        assertThrows(
            DirectoryNotEmptyException.class,
            () -> strategy.deleteDirectory(folderInfo(folderId), /* recursive= */ false));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/" + TEST_FOLDER + "/");
    verify(mockClient, never()).deleteObject(any());
    verify(mockClient, never()).deleteFolder(any());
  }

  private static Stream<GcsListPage<GcsItemInfo>> nonEmptyHnsDirectoryPages() {
    GcsItemId folderId = createFolderId(TEST_FOLDER + "/");
    return Stream.of(
        GcsListPage.<GcsItemInfo>builder()
            .setItems(
                List.of(
                    GcsItemInfo.builder()
                        .setItemId(createFolderId(TEST_FOLDER + "/file.txt"))
                        .setSize(5L)
                        .build()))
            .build(),
        GcsListPage.<GcsItemInfo>builder()
            .setPrefixes(List.of(createFolderId(TEST_FOLDER + "/child/")))
            .build(),
        GcsListPage.<GcsItemInfo>builder()
            .setPrefixObject(
                GcsItemInfo.builder()
                    .setItemId(folderId)
                    .setSize(42L)
                    .setItemType(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY)
                    .build())
            .build(),
        GcsListPage.<GcsItemInfo>builder()
            .setPrefixObject(
                GcsItemInfo.builder()
                    .setItemId(folderId)
                    .setSize(-1L)
                    .setItemType(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY)
                    .build())
            .build());
  }

  @Test
  void deleteDirectory_nonRecursiveZeroByteLegacyPrefixObject_deletesObjectBeforeFolder()
      throws IOException {
    GcsItemId folderId = createFolderId(TEST_FOLDER + "/");
    GcsItemId legacyId = itemIdWithGen(TEST_FOLDER + "/", 77L);
    when(mockClient.listObjectsPage(eq(folderId), any(GcsListOptions.class)))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder().setPrefixObject(placeholderInfo(legacyId)).build());

    strategy.deleteDirectory(folderInfo(folderId), /* recursive= */ false);

    InOrder order = inOrder(mockClient);
    order.verify(mockClient).deleteObject(legacyId);
    order.verify(mockClient).deleteFolder(folderId);
  }

  @Test
  void deleteDirectory_nonRecursiveZeroByteLegacyPrefixWithChildOnSecondPage_doesNotDeleteLegacy()
      throws IOException {
    GcsItemId folderId = createFolderId(TEST_FOLDER + "/");
    GcsListOptions page1Options =
        GcsListOptions.LIST_DIRECTORY_HNS.toBuilder()
            .setPageSize(2)
            .setFields(
                GcsListOptions.ListField.NAME,
                GcsListOptions.ListField.SIZE,
                GcsListOptions.ListField.GENERATION)
            .build();
    when(mockClient.listObjectsPage(folderId, page1Options))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(GcsItemInfo.createPlaceholderDirectory(folderId))
                .setNextPageToken("next")
                .build());
    when(mockClient.listObjectsPage(
            folderId, page1Options.toBuilder().setPageToken("next").build()))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixes(List.of(createFolderId(TEST_FOLDER + "/sub/")))
                .build());

    DirectoryNotEmptyException e =
        assertThrows(
            DirectoryNotEmptyException.class,
            () -> strategy.deleteDirectory(folderInfo(folderId), /* recursive= */ false));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/" + TEST_FOLDER + "/");
    verify(mockClient, never()).deleteObject(any());
    verify(mockClient, never()).deleteFolder(any());
  }

  @Test
  void deleteDirectory_nonRecursiveInterruptedAfterListingOrLegacyDelete_stopsAndPreservesFlag()
      throws IOException {
    GcsItemId folderId = createFolderId(TEST_FOLDER + "/");
    GcsItemInfo legacyPlaceholder = GcsItemInfo.createPlaceholderDirectory(folderId);
    when(mockClient.listObjectsPage(eq(folderId), any(GcsListOptions.class)))
        .thenAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              return GcsListPage.<GcsItemInfo>builder().setPrefixObject(legacyPlaceholder).build();
            });

    assertInterruptedIOException(
        () -> strategy.deleteDirectory(folderInfo(folderId), /* recursive= */ false));
    verify(mockClient, never()).deleteObject(any());
    verify(mockClient, never()).deleteFolder(any());

    when(mockClient.listObjectsPage(eq(folderId), any(GcsListOptions.class)))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().setPrefixObject(legacyPlaceholder).build());
    doAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              return null;
            })
        .when(mockClient)
        .deleteObject(folderId);

    assertInterruptedIOException(
        () -> strategy.deleteDirectory(folderInfo(folderId), /* recursive= */ false));
    verify(mockClient).deleteObject(folderId);
    verify(mockClient, never()).deleteFolder(any());
  }

  @Test
  void deleteDirectory_recursiveEnabled_usesDeleteFolderRecursive() throws IOException {
    GcsItemId folderId = createFolderId(TEST_FOLDER + "/");

    strategy.deleteDirectory(folderInfo(folderId), /* recursive= */ true);

    verify(mockClient).deleteFolderRecursive(folderId);
    verify(mockClient, never()).listObjectsPage(any(), any());
    verify(mockClient, never()).listFolders(any());
  }

  @Test
  void deleteDirectory_recursiveDisabled_deletesObjectsThenFoldersDeepestFirst()
      throws IOException {
    GcsItemId rootFolder = createFolderId("root/");
    GcsItemId subFolder = createFolderId("root/sub/");
    GcsItemId deepFolder = createFolderId("root/sub/deep/");
    GcsItemId legacyObject = itemIdWithGen("root/", 10L);
    GcsItemId fileObject = itemIdWithGen("root/sub/deep/file.txt", 20L);
    when(mockClient.listObjectsPage(rootFolder, NamespaceStrategy.DELETE_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(placeholderInfo(legacyObject))
                .setItems(List.of(objectInfo(fileObject)))
                .build());
    when(mockClient.listFolders(rootFolder))
        .thenReturn(List.of(folderInfo(rootFolder), folderInfo(subFolder), folderInfo(deepFolder)));
    List<String> operations = new ArrayList<>();
    doAnswer(
            inv -> {
              operations.add(
                  "deleteObject:" + inv.getArgument(0, GcsItemId.class).getObjectName().get());
              return null;
            })
        .when(mockClient)
        .deleteObject(any());
    doAnswer(
            inv -> {
              operations.add(
                  "deleteFolder:" + inv.getArgument(0, GcsItemId.class).getObjectName().get());
              return null;
            })
        .when(mockClient)
        .deleteFolder(any());

    createSyncStrategy(/* recursiveDeleteEnabled= */ false)
        .deleteDirectory(folderInfo(rootFolder), /* recursive= */ true);

    verify(mockClient, never()).deleteFolderRecursive(any());
    assertThat(operations)
        .containsExactly(
            "deleteObject:root/",
            "deleteObject:root/sub/deep/file.txt",
            "deleteFolder:root/sub/deep/",
            "deleteFolder:root/sub/",
            "deleteFolder:root/")
        .inOrder();
  }

  @ParameterizedTest
  @MethodSource("recursiveDeleteErrors")
  void deleteDirectory_recursiveEnabled_propagatesErrorsWithoutFallback(IOException failure)
      throws IOException {
    GcsItemId folderId = createFolderId(TEST_FOLDER + "/");
    doThrow(failure).when(mockClient).deleteFolderRecursive(folderId);

    IOException thrown =
        assertThrows(
            IOException.class,
            () -> strategy.deleteDirectory(folderInfo(folderId), /* recursive= */ true));

    assertThat(thrown).isSameInstanceAs(failure);
    verify(mockClient, never()).listObjectsPage(any(), any());
    verify(mockClient, never()).listFolders(any());
  }

  private static Stream<IOException> recursiveDeleteErrors() {
    GcsItemId folderId = createFolderId(TEST_FOLDER + "/");
    return Stream.of(
        GcsExceptionUtil.translateDeleteFolderRecursiveException(
            mock(UnimplementedException.class), folderId),
        new AccessDeniedException("gs://" + TEST_BUCKET + "/" + TEST_FOLDER + "/"),
        new IOException("Timed out waiting to delete folder recursively"),
        new InterruptedIOException("interrupted"));
  }

  @Test
  void deleteDirectory_recursiveDisabled_runsClientSideDirectly() throws IOException {
    GcsItemId rootFolder = createFolderId("root/");
    GcsItemId childFolder = createFolderId("root/child/");
    when(mockClient.listObjectsPage(rootFolder, NamespaceStrategy.DELETE_LIST_OPTIONS))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().build());
    // Omit rootFolder from listFolders to verify includeRootFolder adds it.
    when(mockClient.listFolders(rootFolder)).thenReturn(List.of(folderInfo(childFolder)));

    createSyncStrategy(/* recursiveDeleteEnabled= */ false)
        .deleteDirectory(folderInfo(rootFolder), /* recursive= */ true);

    verify(mockClient, never()).deleteFolderRecursive(any());
    InOrder order = inOrder(mockClient);
    order.verify(mockClient).deleteFolder(childFolder);
    order.verify(mockClient).deleteFolder(rootFolder);
  }

  @Test
  void deleteDirectory_recursiveClientSidePhase1Failure_skipsPhase2FolderDeletion()
      throws IOException {
    GcsItemId rootFolder = createFolderId("root/");
    GcsItemId childFile = itemIdWithGen("root/child.txt", 11L);
    when(mockClient.listObjectsPage(rootFolder, NamespaceStrategy.DELETE_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder().setItems(List.of(objectInfo(childFile))).build());
    doThrow(new IOException("object delete failed")).when(mockClient).deleteObject(childFile);

    IOException e =
        assertThrows(
            IOException.class,
            () ->
                createSyncStrategy(/* recursiveDeleteEnabled= */ false)
                    .deleteDirectory(folderInfo(rootFolder), /* recursive= */ true));

    assertThat(e).hasMessageThat().isEqualTo("object delete failed");
    verify(mockClient, never()).listFolders(any());
    verify(mockClient, never()).deleteFolder(any());
  }

  @Test
  void deleteBucketContents_nonRecursive_checksEmptiness() throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    when(mockClient.listObjectsPage(bucketId, GcsListOptions.EMPTINESS_CHECK_HNS))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().build());

    strategy.deleteBucketContents(bucketId, /* recursive= */ false);
    verify(mockClient, never()).deleteFolder(any());

    when(mockClient.listObjectsPage(bucketId, GcsListOptions.EMPTINESS_CHECK_HNS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixes(List.of(createFolderId("empty-folder/")))
                .build());

    DirectoryNotEmptyException e =
        assertThrows(
            DirectoryNotEmptyException.class,
            () -> strategy.deleteBucketContents(bucketId, /* recursive= */ false));
    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET);
  }

  @Test
  void deleteBucketContents_recursive_clearsClientSideNeverCallsDeleteFolderRecursive()
      throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    GcsItemId fileId = itemIdWithGen("a/b/file.txt", 9L);
    GcsItemId folderA = createFolderId("a/");
    GcsItemId folderAB = createFolderId("a/b/");
    when(mockClient.listObjectsPage(bucketId, NamespaceStrategy.DELETE_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder().setItems(List.of(objectInfo(fileId))).build());
    when(mockClient.listFolders(bucketId))
        .thenReturn(List.of(folderInfo(folderA), folderInfo(folderAB)));

    createSyncStrategy(/* recursiveDeleteEnabled= */ true)
        .deleteBucketContents(bucketId, /* recursive= */ true);

    verify(mockClient, never()).deleteFolderRecursive(any());
    InOrder order = inOrder(mockClient);
    order.verify(mockClient).deleteObject(fileId);
    order.verify(mockClient).deleteFolder(folderAB);
    order.verify(mockClient).deleteFolder(folderA);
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

  private HierarchicalNamespaceStrategyImpl createSyncStrategy(boolean recursiveDeleteEnabled) {
    return new HierarchicalNamespaceStrategyImpl(
        mockClient,
        GcsFileSystemOptions.builder()
            .setHnsRecursiveDeleteEnabled(recursiveDeleteEnabled)
            .setGcsClientOptions(GcsClientOptions.builder().setBatchThreads(0).build())
            .build());
  }

  private static GcsItemId itemIdWithGen(String objectName, long gen) {
    return GcsItemId.builder()
        .setBucketName(TEST_BUCKET)
        .setObjectName(objectName)
        .setContentGeneration(gen)
        .build();
  }

  private static GcsItemInfo folderInfo(GcsItemId folderId) {
    return GcsItemInfo.createFolder(folderId, 0L, 0L, 1L);
  }

  private static GcsItemInfo objectInfo(GcsItemId itemId) {
    return GcsItemInfo.builder()
        .setItemId(itemId)
        .setSize(5L)
        .setContentGeneration(itemId.getContentGeneration().orElse(1L))
        .build();
  }

  private static GcsItemInfo placeholderInfo(GcsItemId itemId) {
    return GcsItemInfo.builder()
        .setItemId(itemId)
        .setSize(0L)
        .setContentGeneration(itemId.getContentGeneration().orElse(1L))
        .setItemType(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY)
        .build();
  }

  private static void assertInterruptedIOException(
      org.junit.jupiter.api.function.Executable action) {
    boolean stillInterrupted;
    try {
      assertThrows(InterruptedIOException.class, action);
    } finally {
      stillInterrupted = Thread.interrupted();
    }
    assertThat(stillInterrupted).isTrue();
  }

  private static GcsItemId createGcsItemId(String objectName) {
    return GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(objectName).build();
  }

  private static GcsItemId createFolderId(String name) {
    return createGcsItemId(name);
  }
}
