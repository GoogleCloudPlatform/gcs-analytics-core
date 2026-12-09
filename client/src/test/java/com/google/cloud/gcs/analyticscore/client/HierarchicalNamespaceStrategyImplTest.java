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
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.api.gax.rpc.UnimplementedException;
import com.google.auth.Credentials;
import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageBatchResult;
import com.google.cloud.storage.StorageException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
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
    strategy =
        new HierarchicalNamespaceStrategyImpl(mockClient, GcsFileSystemOptions.builder().build());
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
  void shouldAutoRepairImplicitDirectories_returnsFalse() {
    assertThat(strategy.shouldAutoRepairImplicitDirectories()).isFalse();
  }

  @Test
  void deleteDirectory_nonRecursiveEmptyAndLegacyZeroBytePlaceholder_deletesFolder()
      throws IOException {
    GcsItemId folderId = createGcsItemId(TEST_FOLDER + "/");
    GcsItemId legacyId = itemIdWithGen(TEST_FOLDER + "/", 77L);
    when(mockClient.listObjectsPage(eq(folderId), any(GcsListOptions.class)))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().build())
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(placeholderInfo(legacyId, 0L))
                .build());

    strategy.deleteDirectory(folderInfo(folderId), false);
    verify(mockClient).deleteFolder(folderId);
    verify(mockClient, never()).deleteObject(any());

    strategy.deleteDirectory(folderInfo(folderId), false);
    InOrder order = inOrder(mockClient);
    order.verify(mockClient).deleteObject(legacyId);
    order.verify(mockClient).deleteFolder(folderId);
  }

  @ParameterizedTest
  @MethodSource("nonEmptyHnsDirectoryPages")
  void deleteDirectory_nonRecursiveNonEmpty_throwsDirectoryNotEmptyException(
      GcsListPage<GcsItemInfo> page) throws IOException {
    GcsItemId folderId = createGcsItemId(TEST_FOLDER + "/");
    when(mockClient.listObjectsPage(eq(folderId), any(GcsListOptions.class))).thenReturn(page);

    DirectoryNotEmptyException e =
        assertThrows(
            DirectoryNotEmptyException.class,
            () -> strategy.deleteDirectory(folderInfo(folderId), false));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/" + TEST_FOLDER + "/");
    verify(mockClient, never()).deleteObject(any());
    verify(mockClient, never()).deleteFolder(any());
  }

  private static Stream<GcsListPage<GcsItemInfo>> nonEmptyHnsDirectoryPages() {
    GcsItemId folderId = createGcsItemId(TEST_FOLDER + "/");
    return Stream.of(
        GcsListPage.<GcsItemInfo>builder()
            .setItems(List.of(objectInfo(createGcsItemId(TEST_FOLDER + "/file.txt"))))
            .build(),
        GcsListPage.<GcsItemInfo>builder()
            .setPrefixes(List.of(createGcsItemId(TEST_FOLDER + "/child/")))
            .build(),
        GcsListPage.<GcsItemInfo>builder().setPrefixObject(placeholderInfo(folderId, 42L)).build(),
        GcsListPage.<GcsItemInfo>builder().setPrefixObject(placeholderInfo(folderId, -1L)).build());
  }

  @Test
  void deleteDirectory_nonRecursiveZeroByteLegacyPrefixWithChildOnSecondPage_doesNotDeleteLegacy()
      throws IOException {
    GcsItemId folderId = createGcsItemId(TEST_FOLDER + "/");
    when(mockClient.listObjectsPage(eq(folderId), any(GcsListOptions.class)))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(GcsItemInfo.createPlaceholderDirectory(folderId))
                .setNextPageToken("next")
                .build(),
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixes(List.of(createGcsItemId(TEST_FOLDER + "/sub/")))
                .build());

    assertThrows(
        DirectoryNotEmptyException.class,
        () -> strategy.deleteDirectory(folderInfo(folderId), false));
    verify(mockClient, never()).deleteObject(any());
    verify(mockClient, never()).deleteFolder(any());
  }

  @Test
  void deleteDirectory_nonRecursiveInterruptedAfterListingOrLegacyDelete_stopsAndPreservesFlag()
      throws IOException {
    GcsItemId folderId = createGcsItemId(TEST_FOLDER + "/");
    GcsItemInfo legacy = GcsItemInfo.createPlaceholderDirectory(folderId);
    when(mockClient.listObjectsPage(eq(folderId), any(GcsListOptions.class)))
        .thenAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              return GcsListPage.<GcsItemInfo>builder().setPrefixObject(legacy).build();
            })
        .thenReturn(GcsListPage.<GcsItemInfo>builder().setPrefixObject(legacy).build());

    assertInterruptedIOException(() -> strategy.deleteDirectory(folderInfo(folderId), false));
    verify(mockClient, never()).deleteObject(any());

    doAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              return null;
            })
        .when(mockClient)
        .deleteObject(folderId);
    assertInterruptedIOException(() -> strategy.deleteDirectory(folderInfo(folderId), false));
    verify(mockClient).deleteObject(folderId);
    verify(mockClient, never()).deleteFolder(any());
  }

  @Test
  void deleteDirectory_recursiveEnabled_usesDeleteFolderRecursive() throws IOException {
    GcsItemId folderId = createGcsItemId(TEST_FOLDER + "/");

    strategy.deleteDirectory(folderInfo(folderId), true);

    verify(mockClient).deleteFolderRecursive(folderId);
    verify(mockClient, never()).listObjectsPage(any(), any());
    verify(mockClient, never()).listFolders(any());
  }

  @Test
  void deleteDirectory_recursiveEnabledInterrupted_throwsWithoutCallingDeleteFolderRecursive()
      throws IOException {
    GcsItemId folderId = createGcsItemId(TEST_FOLDER + "/");
    Thread.currentThread().interrupt();

    assertInterruptedIOException(() -> strategy.deleteDirectory(folderInfo(folderId), true));

    verify(mockClient, never()).deleteFolderRecursive(any());
  }

  @Test
  void deleteDirectory_recursiveDisabled_deletesObjectsThenFoldersDeepestFirstIncludingRoot()
      throws IOException {
    GcsItemId rootFolder = createGcsItemId("root/");
    GcsItemId subFolder = createGcsItemId("root/sub/");
    GcsItemId deepFolder = createGcsItemId("root/sub/deep/");
    GcsItemId legacyObject = itemIdWithGen("root/", 10L);
    GcsItemId fileObject = itemIdWithGen("root/sub/deep/file.txt", 20L);
    when(mockClient.listObjectsPage(rootFolder, DeleteUtil.DELETE_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(placeholderInfo(legacyObject, 0L))
                .setItems(List.of(objectInfo(fileObject)))
                .build());
    // Omit rootFolder from listFolders to verify includeRootFolder appends it at the shallowest
    // level.
    when(mockClient.listFolders(rootFolder))
        .thenReturn(List.of(folderInfo(subFolder), folderInfo(deepFolder)));
    List<String> ops = new ArrayList<>();
    doAnswer(inv -> ops.add("obj:" + inv.getArgument(0, GcsItemId.class).getObjectName().get()))
        .when(mockClient)
        .deleteObject(any());
    doAnswer(inv -> ops.add("dir:" + inv.getArgument(0, GcsItemId.class).getObjectName().get()))
        .when(mockClient)
        .deleteFolder(any());

    createSyncStrategy(false).deleteDirectory(folderInfo(rootFolder), true);

    verify(mockClient, never()).deleteFolderRecursive(any());
    assertThat(ops)
        .containsExactly(
            "obj:root/",
            "obj:root/sub/deep/file.txt",
            "dir:root/sub/deep/",
            "dir:root/sub/",
            "dir:root/")
        .inOrder();
  }

  @Test
  void deleteDirectory_recursiveClientSideConcurrent_foldersWaitForObjectsAndDeeperFolders()
      throws Exception {
    GcsItemId rootFolder = createGcsItemId("root/");
    GcsItemId subFolder = createGcsItemId("root/sub/");
    GcsItemId deepFolder = createGcsItemId("root/sub/deep/");
    GcsItemId fileObject = itemIdWithGen("root/sub/deep/file.txt", 21L);
    String fileOp = "obj:root/sub/deep/file.txt";
    when(mockClient.listObjectsPage(rootFolder, DeleteUtil.DELETE_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder().setItems(List.of(objectInfo(fileObject))).build());
    when(mockClient.listFolders(rootFolder))
        .thenReturn(List.of(folderInfo(subFolder), folderInfo(deepFolder)));

    CountDownLatch fileStarted = new CountDownLatch(1);
    CountDownLatch releaseFile = new CountDownLatch(1);
    CountDownLatch deepFolderStarted = new CountDownLatch(1);
    CountDownLatch releaseDeepFolder = new CountDownLatch(1);
    CountDownLatch subFolderStarted = new CountDownLatch(1);
    List<String> started = new CopyOnWriteArrayList<>();
    List<String> completed = new CopyOnWriteArrayList<>();
    doAnswer(
            inv -> {
              started.add(fileOp);
              fileStarted.countDown();
              assertThat(releaseFile.await(5, TimeUnit.SECONDS)).isTrue();
              completed.add(fileOp);
              return null;
            })
        .when(mockClient)
        .deleteObject(fileObject);
    doAnswer(
            inv -> {
              GcsItemId folderId = inv.getArgument(0);
              String folderOp = "dir:" + folderId.getObjectName().get();
              started.add(folderOp);
              if (folderId.equals(deepFolder)) {
                deepFolderStarted.countDown();
                assertThat(releaseDeepFolder.await(5, TimeUnit.SECONDS)).isTrue();
              } else if (folderId.equals(subFolder)) {
                subFolderStarted.countDown();
              }
              completed.add(folderOp);
              return null;
            })
        .when(mockClient)
        .deleteFolder(any());

    HierarchicalNamespaceStrategyImpl concurrentStrategy =
        new HierarchicalNamespaceStrategyImpl(
            mockClient,
            GcsFileSystemOptions.builder()
                .setHnsRecursiveDeleteEnabled(false)
                .setGcsClientOptions(GcsClientOptions.builder().setBatchThreads(2).build())
                .build());
    ExecutorService runner = Executors.newSingleThreadExecutor();
    try {
      Future<?> deleteFuture =
          runner.submit(
              () -> {
                concurrentStrategy.deleteDirectory(folderInfo(rootFolder), true);
                return null;
              });

      assertThat(fileStarted.await(5, TimeUnit.SECONDS)).isTrue();
      // Phase barrier: folders are neither listed nor deleted while an object delete is running.
      assertThat(deepFolderStarted.await(150, TimeUnit.MILLISECONDS)).isFalse();
      assertThat(started).containsExactly(fileOp);
      verify(mockClient, never()).listFolders(any());

      releaseFile.countDown();
      assertThat(deepFolderStarted.await(5, TimeUnit.SECONDS)).isTrue();
      // Level barrier: a shallower folder waits until the deeper folders are deleted.
      assertThat(subFolderStarted.await(150, TimeUnit.MILLISECONDS)).isFalse();
      assertThat(started).containsNoneOf("dir:root/sub/", "dir:root/");

      releaseDeepFolder.countDown();
      deleteFuture.get(5, TimeUnit.SECONDS);
    } finally {
      releaseFile.countDown();
      releaseDeepFolder.countDown();
      runner.shutdownNow();
    }

    assertThat(completed)
        .containsExactly(fileOp, "dir:root/sub/deep/", "dir:root/sub/", "dir:root/")
        .inOrder();
  }

  @Test
  void deleteDirectory_recursiveClientSideTwoListingPages_deletesObjectsOfEveryPage()
      throws IOException {
    GcsItemId rootFolder = createGcsItemId("root/");
    GcsItemId firstPageFile = itemIdWithGen("root/a.txt", 31L);
    GcsItemId secondPageFile = itemIdWithGen("root/b.txt", 32L);
    GcsListOptions secondPageOptions =
        DeleteUtil.DELETE_LIST_OPTIONS.toBuilder().setPageToken("page-2").build();
    when(mockClient.listObjectsPage(rootFolder, DeleteUtil.DELETE_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(List.of(objectInfo(firstPageFile)))
                .setNextPageToken("page-2")
                .build());
    when(mockClient.listObjectsPage(rootFolder, secondPageOptions))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(List.of(objectInfo(secondPageFile)))
                .build());
    when(mockClient.listFolders(rootFolder)).thenReturn(List.of());

    createSyncStrategy(false).deleteDirectory(folderInfo(rootFolder), true);

    InOrder order = inOrder(mockClient);
    order.verify(mockClient).listObjectsPage(rootFolder, DeleteUtil.DELETE_LIST_OPTIONS);
    order.verify(mockClient).deleteObject(firstPageFile);
    order.verify(mockClient).listObjectsPage(rootFolder, secondPageOptions);
    order.verify(mockClient).deleteObject(secondPageFile);
    order.verify(mockClient).deleteFolder(rootFolder);
  }

  @Test
  @SuppressWarnings("unchecked")
  void deleteDirectory_recursiveClientSideHttpOutageAcrossPages_sharesRetryBudgetAcrossSlices() {
    Storage mockStorage = mock(Storage.class);
    StorageBatch batch = mock(StorageBatch.class);
    StorageBatchResult<Boolean> unsetResult = mock(StorageBatchResult.class);
    when(unsetResult.completed()).thenReturn(false);
    when(mockStorage.batch()).thenReturn(batch);
    when(batch.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenReturn(unsetResult);
    doThrow(new StorageException(503, "Unavailable")).when(batch).submit();
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenThrow(new StorageException(503, "Still unavailable"));

    GcsItemId rootFolder = createGcsItemId("root/");
    GcsClientOptions clientOptions =
        GcsClientOptions.builder().setBatchThreads(0).setMaxRequestsPerBatch(2).build();
    GcsFileSystemOptions fsOptions =
        GcsFileSystemOptions.builder()
            .setHnsRecursiveDeleteEnabled(false)
            .setGcsClientOptions(clientOptions)
            .build();
    GcsClientImpl client =
        new GcsClientImpl(
            clientOptions,
            Executors::newSingleThreadExecutor,
            new Telemetry(Collections.emptyList()),
            new AnalyticsCacheManager(GcsCacheOptions.builder().build())
                .getBucketPropertiesCache()) {
          @Override
          protected Storage createStorage(Optional<Credentials> credentials) {
            return mockStorage;
          }

          @Override
          protected Storage createGrpcStorage(Optional<Credentials> credentials) {
            return mockStorage;
          }

          @Override
          public GcsListPage<GcsItemInfo> listObjectsPage(
              GcsItemId prefix, GcsListOptions listOptions) {
            if (listOptions.getPageToken().isEmpty()) {
              return GcsListPage.<GcsItemInfo>builder()
                  .setItems(
                      List.of(
                          objectInfo(itemIdWithGen("root/a.txt", 21L)),
                          objectInfo(itemIdWithGen("root/b.txt", 22L))))
                  .setNextPageToken("page-2")
                  .build();
            }
            return GcsListPage.<GcsItemInfo>builder()
                .setItems(
                    List.of(
                        objectInfo(itemIdWithGen("root/c.txt", 23L)),
                        objectInfo(itemIdWithGen("root/d.txt", 24L))))
                .build();
          }

          @Override
          public List<GcsItemInfo> listFolders(GcsItemId prefix) {
            throw new AssertionError("listFolders should not run after object deletes fail");
          }
        };
    HierarchicalNamespaceStrategyImpl realClientStrategy =
        new HierarchicalNamespaceStrategyImpl(client, fsOptions);

    try {
      assertThrows(
          IOException.class,
          () -> realClientStrategy.deleteDirectory(folderInfo(rootFolder), true));
    } finally {
      client.close();
    }

    verify(mockStorage, times(2)).batch();
    verify(batch, times(2)).submit();
    verify(mockStorage, times(1)).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @ParameterizedTest
  @MethodSource("recursiveDeleteErrors")
  void deleteDirectory_recursiveEnabled_propagatesErrorsWithoutFallback(IOException failure)
      throws IOException {
    GcsItemId folderId = createGcsItemId(TEST_FOLDER + "/");
    doThrow(failure).when(mockClient).deleteFolderRecursive(folderId);

    IOException thrown =
        assertThrows(IOException.class, () -> strategy.deleteDirectory(folderInfo(folderId), true));

    assertThat(thrown).isSameInstanceAs(failure);
    verify(mockClient, never()).listObjectsPage(any(), any());
    verify(mockClient, never()).listFolders(any());
  }

  private static Stream<IOException> recursiveDeleteErrors() {
    GcsItemId folderId = createGcsItemId(TEST_FOLDER + "/");
    return Stream.of(
        GcsExceptionUtil.translateDeleteFolderRecursiveException(
            mock(UnimplementedException.class), folderId),
        new AccessDeniedException("gs://" + TEST_BUCKET + "/" + TEST_FOLDER + "/"),
        new IOException("Timed out waiting to delete folder recursively"),
        new InterruptedIOException("interrupted"));
  }

  @Test
  void deleteDirectory_recursiveClientSidePhase1Failure_skipsPhase2FolderDeletion()
      throws IOException {
    GcsItemId rootFolder = createGcsItemId("root/");
    GcsItemId childFile = itemIdWithGen("root/child.txt", 11L);
    when(mockClient.listObjectsPage(rootFolder, DeleteUtil.DELETE_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder().setItems(List.of(objectInfo(childFile))).build());
    doThrow(new IOException("object delete failed")).when(mockClient).deleteObject(childFile);

    IOException e =
        assertThrows(
            IOException.class,
            () -> createSyncStrategy(false).deleteDirectory(folderInfo(rootFolder), true));
    assertThat(e).hasMessageThat().isEqualTo("object delete failed");
    verify(mockClient, never()).listFolders(any());
    verify(mockClient, never()).deleteFolder(any());
  }

  @Test
  void deleteBucketContents_nonRecursive_checksEmptiness() throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    when(mockClient.listObjectsPage(bucketId, GcsListOptions.EMPTINESS_CHECK_HNS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder().build(),
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixes(List.of(createGcsItemId("empty-folder/")))
                .build());

    strategy.deleteBucketContents(bucketId, false);
    verify(mockClient, never()).deleteFolder(any());
    assertThrows(
        DirectoryNotEmptyException.class, () -> strategy.deleteBucketContents(bucketId, false));
  }

  @Test
  void deleteBucketContents_recursive_clearsClientSideWithoutDeleteFolderRecursive()
      throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    GcsItemId fileId = itemIdWithGen("a/b/file.txt", 9L);
    GcsItemId folderA = createGcsItemId("a/");
    GcsItemId folderAB = createGcsItemId("a/b/");
    when(mockClient.listObjectsPage(bucketId, DeleteUtil.DELETE_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder().setItems(List.of(objectInfo(fileId))).build());
    when(mockClient.listFolders(bucketId))
        .thenReturn(List.of(folderInfo(folderA), folderInfo(folderAB)));

    createSyncStrategy(true).deleteBucketContents(bucketId, true);

    verify(mockClient, never()).deleteFolderRecursive(any());
    InOrder order = inOrder(mockClient);
    order.verify(mockClient).deleteObject(fileId);
    order.verify(mockClient).deleteFolder(folderAB);
    order.verify(mockClient).deleteFolder(folderA);
  }

  @Test
  void deleteDirectory_recursiveClientSideInterruptedMidFolderLevel_stopsQueuingRemainingFolders()
      throws IOException {
    GcsItemId rootFolder = createGcsItemId("root/");
    GcsItemId subA = createGcsItemId("root/a/");
    GcsItemId subB = createGcsItemId("root/b/");
    when(mockClient.listObjectsPage(rootFolder, DeleteUtil.DELETE_LIST_OPTIONS))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().build());
    when(mockClient.listFolders(rootFolder))
        .thenReturn(List.of(folderInfo(rootFolder), folderInfo(subA), folderInfo(subB)));
    doAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              return null;
            })
        .when(mockClient)
        .deleteFolder(subA);

    assertInterruptedIOException(
        () -> createSyncStrategy(false).deleteDirectory(folderInfo(rootFolder), true));
    verify(mockClient).deleteFolder(subA);
    verify(mockClient, never()).deleteFolder(subB);
    verify(mockClient, never()).deleteFolder(rootFolder);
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

  private HierarchicalNamespaceStrategyImpl createSyncStrategy(boolean recursiveDeleteEnabled) {
    return new HierarchicalNamespaceStrategyImpl(
        mockClient,
        GcsFileSystemOptions.builder()
            .setHnsRecursiveDeleteEnabled(recursiveDeleteEnabled)
            .setGcsClientOptions(GcsClientOptions.builder().setBatchThreads(0).build())
            .build());
  }

  private static GcsItemId itemIdWithGen(String name, long gen) {
    return GcsItemId.builder()
        .setBucketName(TEST_BUCKET)
        .setObjectName(name)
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

  private static GcsItemInfo placeholderInfo(GcsItemId itemId, long size) {
    return GcsItemInfo.builder()
        .setItemId(itemId)
        .setSize(size)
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
}
