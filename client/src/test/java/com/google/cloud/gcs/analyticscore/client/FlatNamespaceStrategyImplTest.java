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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.cloud.storage.StorageException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class FlatNamespaceStrategyImplTest {

  private static final String TEST_BUCKET = "test-bucket";
  private static final String TEST_DIR = "my-dir";

  private GcsClient mockClient;
  private FlatNamespaceStrategyImpl strategy;

  @BeforeEach
  void setUp() throws IOException {
    mockClient = mock(GcsClient.class);
    doCallRealMethod().when(mockClient).deleteObjects(any());
    strategy = new FlatNamespaceStrategyImpl(mockClient);
  }

  @Test
  void createDirectory_validItemIdWithoutTrailingSlash_createsEmptyObjectWithTrailingSlash()
      throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/subdir").build();
    GcsItemId expectedItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/subdir/").build();

    strategy.createDirectory(itemId);

    verify(mockClient).createEmptyObject(expectedItemId);
  }

  @Test
  void createDirectory_validItemIdWithTrailingSlash_createsEmptyObjectWithTrailingSlash()
      throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/subdir/").build();
    GcsItemId expectedItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/subdir/").build();

    strategy.createDirectory(itemId);

    verify(mockClient).createEmptyObject(expectedItemId);
  }

  @Test
  void createDirectory_nonEmptyObjectAlreadyExists_throwsFileAlreadyExistsExceptionWithReason()
      throws IOException {
    GcsItemId itemId = GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir").build();
    GcsItemId expectedItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/").build();
    FileAlreadyExistsException clientException =
        GcsExceptionUtil.createFileAlreadyExistsException(
            expectedItemId, new StorageException(412, "Precondition Failed"));
    doThrow(clientException).when(mockClient).createEmptyObject(expectedItemId);

    FileAlreadyExistsException e =
        assertThrows(FileAlreadyExistsException.class, () -> strategy.createDirectory(itemId));
    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/dir/");
    assertThat(e.getOtherFile()).isNull();
    assertThat(e.getReason())
        .isEqualTo("A non-empty object already exists at the directory marker path");
    assertThat(e).hasCauseThat().isSameInstanceAs(clientException);
  }

  @Test
  void createDirectory_ioException_propagatesException() throws IOException {
    GcsItemId itemId = GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir").build();
    GcsItemId expectedItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/").build();
    doThrow(new IOException("Network failure")).when(mockClient).createEmptyObject(expectedItemId);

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
  void getDirectoryInfo_placeholderObjectListed_returnsPlaceholderObjectMetadata()
      throws IOException {
    GcsItemId dirId = createGcsItemId(TEST_DIR);
    GcsItemId prefixId = dirId.toDirectoryId();
    GcsItemInfo placeholderItem =
        GcsItemInfo.builder()
            .setItemId(
                GcsItemId.builder()
                    .setBucketName(TEST_BUCKET)
                    .setObjectName(TEST_DIR + "/")
                    .setContentGeneration(123L)
                    .build())
            .setSize(0L)
            .setContentGeneration(123L)
            .setItemType(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY)
            .build();
    when(mockClient.listFirstObjectWithPrefix(eq(prefixId)))
        .thenReturn(Optional.of(placeholderItem));

    GcsItemInfo result = strategy.getDirectoryInfo(dirId);

    assertThat(result.getItemType()).isEqualTo(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY);
    assertThat(result.getItemId().getBucketName()).isEqualTo(TEST_BUCKET);
    assertThat(result.getItemId().getObjectName()).hasValue(TEST_DIR + "/");
    assertThat(result.getItemId().getContentGeneration()).hasValue(123L);
    assertThat(result.getContentGeneration()).hasValue(123L);
    assertThat(result.getSize()).isEqualTo(0L);
  }

  @Test
  void getDirectoryInfo_childObjectListed_returnsInferredDirectoryWithoutGeneration()
      throws IOException {
    GcsItemId dirIdWithGeneration =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_DIR)
            .setContentGeneration(42L)
            .build();
    GcsItemId prefixId = dirIdWithGeneration.toDirectoryId();
    GcsItemInfo childItem = createGcsItemInfo(TEST_DIR + "/file.txt", 100L);
    when(mockClient.listFirstObjectWithPrefix(eq(prefixId))).thenReturn(Optional.of(childItem));

    GcsItemInfo result = strategy.getDirectoryInfo(dirIdWithGeneration);

    assertThat(result.getItemType()).isEqualTo(GcsItemInfo.ItemType.INFERRED_DIRECTORY);
    assertThat(result.getItemId()).isEqualTo(prefixId);
    assertThat(result.getItemId().getContentGeneration()).isEmpty();
    assertThat(result.getContentGeneration()).isEmpty();
    assertThat(result.getSize()).isEqualTo(0L);
  }

  @Test
  void getDirectoryInfo_implicitDirectoryDoesNotExist_throwsFileNotFoundException()
      throws IOException {
    GcsItemId dirId = createGcsItemId(TEST_DIR);
    GcsItemId prefixId = dirId.toDirectoryId();
    when(mockClient.listFirstObjectWithPrefix(eq(prefixId))).thenReturn(Optional.empty());

    FileNotFoundException e =
        assertThrows(FileNotFoundException.class, () -> strategy.getDirectoryInfo(dirId));

    assertThat(e)
        .hasMessageThat()
        .contains(
            "Location does not exist or generation not found: gs://"
                + TEST_BUCKET
                + "/"
                + TEST_DIR);
    assertThat(e.getCause()).isInstanceOf(StorageException.class);
    assertThat(((StorageException) e.getCause()).getCode()).isEqualTo(404);
    verify(mockClient).listFirstObjectWithPrefix(prefixId);
  }

  @Test
  void getDirectoryInfo_listFirstObjectWithPrefixThrowsIOException_throwsIOException()
      throws IOException {
    GcsItemId dirId = createGcsItemId(TEST_DIR);
    GcsItemId prefixId = dirId.toDirectoryId();
    when(mockClient.listFirstObjectWithPrefix(eq(prefixId)))
        .thenThrow(new IOException("GCS listing failure"));

    IOException e = assertThrows(IOException.class, () -> strategy.getDirectoryInfo(dirId));

    assertThat(e).hasMessageThat().contains("GCS listing failure");
    verify(mockClient).listFirstObjectWithPrefix(prefixId);
  }

  @Test
  void getDirectoryInfo_inferImplicitDirectoriesFalse_placeholderNotFound_preservesInputIdInError()
      throws IOException {
    GcsItemId dirIdWithoutSlash = createGcsItemId(TEST_DIR);
    GcsItemId prefixId = dirIdWithoutSlash.toDirectoryId();
    when(mockClient.getGcsItemInfo(eq(prefixId)))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(prefixId));

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class,
            () ->
                strategy.getDirectoryInfo(
                    dirIdWithoutSlash, /* inferImplicitDirectories= */ false));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Location does not exist or generation not found: gs://"
                + TEST_BUCKET
                + "/"
                + TEST_DIR);
    verify(mockClient).getGcsItemInfo(prefixId);
  }

  @Test
  void
      getDirectoryInfo_inferImplicitDirectoriesFalseAndInputAlreadyHasTrailingSlash_rethrowsOriginalException()
          throws IOException {
    GcsItemId dirIdWithSlash = createGcsItemId(TEST_DIR + "/");
    FileNotFoundException expected = GcsExceptionUtil.createFileNotFoundException(dirIdWithSlash);
    when(mockClient.getGcsItemInfo(eq(dirIdWithSlash))).thenThrow(expected);

    FileNotFoundException actual =
        assertThrows(
            FileNotFoundException.class,
            () -> strategy.getDirectoryInfo(dirIdWithSlash, /* inferImplicitDirectories= */ false));

    assertThat(actual).isSameInstanceAs(expected);
    verify(mockClient).getGcsItemInfo(dirIdWithSlash);
  }

  @Test
  void listDirectory_nullItemId_throwsNullPointerException() {
    assertThrows(NullPointerException.class, () -> strategy.listDirectory(null));
  }

  @Test
  void listDirectory_childrenListed_returnsObjectsAndInferredDirectories() throws IOException {
    GcsItemId dirId = createGcsItemId(TEST_DIR + "/");
    GcsItemInfo file = createGcsItemInfo(TEST_DIR + "/file.txt", 100L);
    GcsItemId implicitDirId = createGcsItemId(TEST_DIR + "/implicit/");
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(List.of(file))
                .setPrefixes(List.of(implicitDirId))
                .build());

    List<GcsItemInfo> children = strategy.listDirectory(dirId);

    assertThat(children)
        .containsExactly(file, GcsItemInfo.createInferredDirectory(implicitDirId))
        .inOrder();
  }

  @Test
  void listDirectory_onlyOwnPlaceholderListed_returnsEmptyList() throws IOException {
    GcsItemId dirId = createGcsItemId(TEST_DIR + "/");
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(GcsItemInfo.createPlaceholderDirectory(dirId))
                .build());

    List<GcsItemInfo> children = strategy.listDirectory(dirId);

    assertThat(children).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(strings = {TEST_DIR, TEST_DIR + "/"})
  void listDirectory_nothingListedForObjectPath_throwsFileNotFoundExceptionNamingItemId(
      String objectName) throws IOException {
    GcsItemId itemId = createGcsItemId(objectName);
    when(mockClient.listObjectsPage(itemId.toDirectoryId(), GcsListOptions.LIST_DIRECTORY))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().build());

    FileNotFoundException e =
        assertThrows(FileNotFoundException.class, () -> strategy.listDirectory(itemId));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Location does not exist or generation not found: gs://"
                + TEST_BUCKET
                + "/"
                + objectName);
  }

  @Test
  void listDirectory_nothingListedForBucket_returnsEmptyList() throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    when(mockClient.listObjectsPage(bucketId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().build());

    List<GcsItemInfo> children = strategy.listDirectory(bucketId);

    assertThat(children).isEmpty();
  }

  @Test
  void listDirectory_bucketDoesNotExist_propagatesFileNotFoundException() throws IOException {
    GcsItemId dirId = createGcsItemId(TEST_DIR + "/");
    FileNotFoundException expected = GcsExceptionUtil.createBucketNotFoundException(TEST_BUCKET);
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY)).thenThrow(expected);

    FileNotFoundException actual =
        assertThrows(FileNotFoundException.class, () -> strategy.listDirectory(dirId));

    assertThat(actual).isSameInstanceAs(expected);
  }

  @Test
  void listDirectory_nothingListed_doesNotLookUpFolder() throws IOException {
    GcsItemId dirId = createGcsItemId(TEST_DIR + "/");
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().build());

    assertThrows(FileNotFoundException.class, () -> strategy.listDirectory(dirId));

    verify(mockClient, never()).getFolderInfo(any());
  }

  @Test
  void shouldRepairImplicitParentDirectory_respectsAutoRepairOption() {
    assertThat(strategy.shouldRepairImplicitParentDirectory()).isTrue();
    FlatNamespaceStrategyImpl disabledStrategy =
        new FlatNamespaceStrategyImpl(
            mockClient,
            GcsFileSystemOptions.builder().setAutoRepairImplicitDirectoriesEnabled(false).build());
    assertThat(disabledStrategy.shouldRepairImplicitParentDirectory()).isFalse();
  }

  @Test
  void deleteDirectory_nonRecursiveEmptyPlaceholder_deletesPlaceholderWithGeneration()
      throws IOException {
    GcsItemId dirId = createGcsItemIdWithGen(TEST_DIR + "/", 123L);
    GcsItemInfo dirInfo = createPlaceholderInfo(dirId);
    when(mockClient.listObjectsPage(dirId.toDirectoryId(), GcsListOptions.EMPTINESS_CHECK_FLAT))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().setPrefixObject(dirInfo).build());

    strategy.deleteDirectory(dirInfo, /* recursive= */ false);

    verify(mockClient).deleteObject(dirId);
  }

  @Test
  void deleteDirectory_nonRecursiveEmptyInferred_doesNotDeletePlaceholder() throws IOException {
    GcsItemId dirId = createGcsItemId(TEST_DIR + "/");
    when(mockClient.listObjectsPage(dirId, GcsListOptions.EMPTINESS_CHECK_FLAT))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().build());

    strategy.deleteDirectory(GcsItemInfo.createInferredDirectory(dirId), /* recursive= */ false);

    verify(mockClient, never()).deleteObject(any());
  }

  @Test
  void deleteDirectory_nonRecursiveNonEmptyOnSecondPage_paginatesAndThrowsDirectoryNotEmpty()
      throws IOException {
    GcsItemId dirId = createGcsItemId(TEST_DIR + "/");
    GcsItemInfo dirInfo = GcsItemInfo.createPlaceholderDirectory(dirId);
    when(mockClient.listObjectsPage(dirId, GcsListOptions.EMPTINESS_CHECK_FLAT))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(dirInfo)
                .setNextPageToken("token-2")
                .build());
    when(mockClient.listObjectsPage(
            dirId, GcsListOptions.EMPTINESS_CHECK_FLAT.toBuilder().setPageToken("token-2").build()))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixes(List.of(createGcsItemId(TEST_DIR + "/sub/")))
                .build());

    DirectoryNotEmptyException e =
        assertThrows(
            DirectoryNotEmptyException.class,
            () -> strategy.deleteDirectory(dirInfo, /* recursive= */ false));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/" + TEST_DIR + "/");
    verify(mockClient, never()).deleteObject(any());
  }

  @Test
  void deleteDirectory_nonRecursiveInterruptedBeforeAndAfterListing_preservesInterrupt()
      throws IOException {
    GcsItemId dirId = createGcsItemIdWithGen(TEST_DIR + "/", 12L);
    GcsItemInfo dirInfo = createPlaceholderInfo(dirId);

    Thread.currentThread().interrupt();
    assertInterruptedIOException(() -> strategy.deleteDirectory(dirInfo, /* recursive= */ false));
    verifyNoInteractions(mockClient);

    when(mockClient.listObjectsPage(dirId.toDirectoryId(), GcsListOptions.EMPTINESS_CHECK_FLAT))
        .thenAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              return GcsListPage.<GcsItemInfo>builder().setPrefixObject(dirInfo).build();
            });

    assertInterruptedIOException(() -> strategy.deleteDirectory(dirInfo, /* recursive= */ false));
    verify(mockClient, never()).deleteObject(any());
  }

  @Test
  void deleteDirectory_recursiveNestedFilesAndPlaceholders_deletesFilesThenDeepestMarkersThenSelf()
      throws IOException {
    GcsItemId rootDir = createGcsItemIdWithGen("root/", 1L);
    GcsItemId fileTop = createGcsItemIdWithGen("root/a.txt", 2L);
    GcsItemId subDir = createGcsItemIdWithGen("root/sub/", 3L);
    GcsItemId fileSub = createGcsItemIdWithGen("root/sub/b.txt", 4L);
    GcsItemId deepDir = createGcsItemIdWithGen("root/sub/deep/", 5L);
    GcsItemId fileDeep = createGcsItemIdWithGen("root/sub/deep/c.txt", 6L);
    GcsItemInfo rootInfo = createPlaceholderInfo(rootDir);

    when(mockClient.listObjectsPage(rootDir.toDirectoryId(), NamespaceStrategy.DELETE_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(rootInfo)
                .setItems(List.of(createObjectInfo(fileTop), createPlaceholderInfo(subDir)))
                .setNextPageToken("page-2")
                .build());
    when(mockClient.listObjectsPage(
            rootDir.toDirectoryId(),
            NamespaceStrategy.DELETE_LIST_OPTIONS.toBuilder().setPageToken("page-2").build()))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(
                    List.of(
                        createObjectInfo(fileSub),
                        createPlaceholderInfo(deepDir),
                        createObjectInfo(fileDeep)))
                .build());
    List<GcsItemId> deleteOrder = recordDeletedObjects();

    createSyncStrategy().deleteDirectory(rootInfo, /* recursive= */ true);

    assertThat(deleteOrder)
        .containsExactly(fileTop, fileSub, fileDeep, deepDir, subDir, rootDir)
        .inOrder();
  }

  @Test
  void deleteDirectory_recursiveChildDeleteFails_doesNotDeleteSelfPlaceholder() throws IOException {
    GcsItemId rootDir = createGcsItemIdWithGen("root/", 1L);
    GcsItemId childFile = createGcsItemIdWithGen("root/file.txt", 2L);
    GcsItemInfo rootInfo = createPlaceholderInfo(rootDir);
    when(mockClient.listObjectsPage(rootDir.toDirectoryId(), NamespaceStrategy.DELETE_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(rootInfo)
                .setItems(List.of(createObjectInfo(childFile)))
                .build());
    doThrow(new IOException("delete failed")).when(mockClient).deleteObject(childFile);

    IOException e =
        assertThrows(
            IOException.class,
            () -> createSyncStrategy().deleteDirectory(rootInfo, /* recursive= */ true));

    assertThat(e).hasMessageThat().isEqualTo("delete failed");
    verify(mockClient, never()).deleteObject(rootDir);
  }

  @Test
  void deleteBucketContents_nonRecursive_checksEmptiness() throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    when(mockClient.listObjectsPage(bucketId, GcsListOptions.EMPTINESS_CHECK_FLAT))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().build());

    strategy.deleteBucketContents(bucketId, /* recursive= */ false);
    verify(mockClient, never()).deleteObject(any());

    when(mockClient.listObjectsPage(bucketId, GcsListOptions.EMPTINESS_CHECK_FLAT))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(List.of(createGcsItemInfo("obj.txt", 10L)))
                .build());

    DirectoryNotEmptyException e =
        assertThrows(
            DirectoryNotEmptyException.class,
            () -> strategy.deleteBucketContents(bucketId, /* recursive= */ false));
    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET);
  }

  @Test
  void deleteBucketContents_recursive_deletesFilesBeforePlaceholdersDeepestFirst()
      throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    GcsItemId dirA = createGcsItemIdWithGen("a/", 1L);
    GcsItemId dirAB = createGcsItemIdWithGen("a/b/", 2L);
    GcsItemId file = createGcsItemIdWithGen("a/b/file.txt", 3L);
    when(mockClient.listObjectsPage(bucketId, NamespaceStrategy.DELETE_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(
                    List.of(
                        createPlaceholderInfo(dirA),
                        createPlaceholderInfo(dirAB),
                        createObjectInfo(file)))
                .build());
    List<GcsItemId> deleteOrder = recordDeletedObjects();

    createSyncStrategy().deleteBucketContents(bucketId, /* recursive= */ true);

    assertThat(deleteOrder).containsExactly(file, dirAB, dirA).inOrder();
  }

  @ParameterizedTest
  @CsvSource({"HTTP, 0, 40, 15", "HTTP, 2, 100, 15", "HTTP, 15, 40, 3", "GRPC, 15, 40, 1"})
  void queueObjectDeletes_groupsObjectsIntoBatchRequestsAsHadoopConnectors(
      GcsClientOptions.Protocol protocol, int batchThreads, int objectCount, int expectedBatchSize)
      throws IOException {
    GcsClientOptions clientOptions =
        GcsClientOptions.builder().setProtocol(protocol).setBatchThreads(batchThreads).build();
    List<GcsItemId> objectIds =
        IntStream.range(0, objectCount)
            .mapToObj(i -> createGcsItemId("f" + i))
            .collect(Collectors.toList());
    List<List<GcsItemId>> batches = Collections.synchronizedList(new ArrayList<>());
    doAnswer(
            inv -> {
              batches.add(inv.getArgument(0));
              return null;
            })
        .when(mockClient)
        .deleteObjects(any());

    try (BatchExecutor batchExecutor = new BatchExecutor(batchThreads)) {
      NamespaceStrategy.queueObjectDeletes(mockClient, clientOptions, batchExecutor, objectIds);
    }

    assertThat(batches).hasSize((objectCount + expectedBatchSize - 1) / expectedBatchSize);
    assertThat(batches.stream().mapToInt(List::size).max().getAsInt()).isEqualTo(expectedBatchSize);
    assertThat(batches.stream().flatMap(List::stream).collect(Collectors.toList()))
        .containsExactlyElementsIn(objectIds);
  }

  private FlatNamespaceStrategyImpl createSyncStrategy() {
    return new FlatNamespaceStrategyImpl(
        mockClient,
        GcsFileSystemOptions.builder()
            .setGcsClientOptions(GcsClientOptions.builder().setBatchThreads(0).build())
            .build());
  }

  private List<GcsItemId> recordDeletedObjects() throws IOException {
    List<GcsItemId> deleteOrder = new ArrayList<>();
    doAnswer(
            inv -> {
              deleteOrder.add(inv.getArgument(0));
              return null;
            })
        .when(mockClient)
        .deleteObject(any());
    return deleteOrder;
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

  @Test
  void renameDirectory_emptyDirWithOnlyPlaceholder_movesPlaceholderInSingleRpc()
      throws IOException {
    GcsItemId srcDir = createGcsItemId("src/");
    when(mockClient.listObjectsPage(srcDir, RENAME_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(createObjectInfo(createGcsItemIdWithGen("src/", 10L)))
                .build());

    strategy.renameDirectory(srcDir, createGcsItemId("dst/"));

    verify(mockClient)
        .moveObject(createGcsItemIdWithGen("src/", 10L), createGcsItemIdWithGen("dst/", 0L));
  }

  @Test
  void renameDirectory_multiPageWithMarkerFiles_movesNonMarkersBeforeMarkersInDeterministicOrder()
      throws IOException {
    GcsItemId srcDir = createGcsItemId("src/");
    when(mockClient.listObjectsPage(srcDir, RENAME_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(createObjectInfo(createGcsItemIdWithGen("src/", 1L)))
                .setItems(
                    List.of(
                        createObjectInfo(createGcsItemIdWithGen("src/sub/data.parquet", 2L)),
                        createObjectInfo(createGcsItemIdWithGen("src/_SUCCESS", 3L))))
                .setNextPageToken("page-2")
                .build());
    when(mockClient.listObjectsPage(
            srcDir, RENAME_LIST_OPTIONS.toBuilder().setPageToken("page-2").build()))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(
                    List.of(
                        createObjectInfo(createGcsItemIdWithGen("src/a.txt", 4L)),
                        createObjectInfo(createGcsItemIdWithGen("src/sub/.done", 5L))))
                .build());
    List<String> movedOrder = new ArrayList<>();
    doAnswer(
            inv -> {
              movedOrder.add(inv.getArgument(1, GcsItemId.class).getObjectName().get());
              return null;
            })
        .when(mockClient)
        .moveObject(any(), any());

    createRenameStrategy("_SUCCESS|\\.done", 0).renameDirectory(srcDir, createGcsItemId("dst/"));

    assertThat(movedOrder)
        .containsExactly(
            "dst/", "dst/a.txt", "dst/sub/data.parquet", "dst/_SUCCESS", "dst/sub/.done")
        .inOrder();
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 4})
  void renameDirectory_phase1Failure_doesNotMoveMarkerFiles(int batchThreads) throws IOException {
    GcsItemId srcDir = createGcsItemId("src/");
    when(mockClient.listObjectsPage(eq(srcDir), any()))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(
                    List.of(
                        createObjectInfo(createGcsItemIdWithGen("src/part-0.parquet", 1L)),
                        createObjectInfo(createGcsItemIdWithGen("src/part-1.parquet", 2L)),
                        createObjectInfo(createGcsItemIdWithGen("src/_SUCCESS", 3L))))
                .build());
    doThrow(new IOException("Phase 1 failure"))
        .when(mockClient)
        .moveObject(
            createGcsItemIdWithGen("src/part-1.parquet", 2L),
            createGcsItemIdWithGen("dst/part-1.parquet", 0L));

    IOException e =
        assertThrows(
            IOException.class,
            () ->
                createRenameStrategy("_SUCCESS", batchThreads)
                    .renameDirectory(srcDir, createGcsItemId("dst/")));

    assertThat(e).hasMessageThat().isEqualTo("Phase 1 failure");
    verify(mockClient, never())
        .moveObject(
            createGcsItemIdWithGen("src/_SUCCESS", 3L), createGcsItemIdWithGen("dst/_SUCCESS", 0L));
  }

  @ParameterizedTest
  @ValueSource(strings = {"src/sub/../evil.txt", "src/a//b.txt"})
  void renameDirectory_invalidChildPath_failsBeforeAnyMoveRpc(String badChild) throws IOException {
    GcsItemId srcDir = createGcsItemId("src/");
    when(mockClient.listObjectsPage(eq(srcDir), any()))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(
                    List.of(
                        createObjectInfo(createGcsItemIdWithGen("src/valid.txt", 1L)),
                        createObjectInfo(createGcsItemIdWithGen(badChild, 2L))))
                .build());

    IOException e =
        assertThrows(
            IOException.class, () -> strategy.renameDirectory(srcDir, createGcsItemId("dst/")));

    assertThat(e).hasMessageThat().contains("invalid relative path");
    verify(mockClient, never()).moveObject(any(), any());
  }

  @ParameterizedTest
  @ValueSource(strings = {"/", "/dst/", "a//", "a//b/"})
  void renameDirectory_malformedDestinationSlashes_throwsIllegalArgumentException(
      String invalidDst) {
    assertThrows(
        IllegalArgumentException.class,
        () -> strategy.renameDirectory(createGcsItemId("src/"), createGcsItemId(invalidDst)));
    verifyNoInteractions(mockClient);
  }

  @Test
  void renameDirectory_interruptedWhileListing_throwsInterruptedIOExceptionBeforeAnyMove() {
    Thread.currentThread().interrupt();
    assertInterruptedIOException(
        () -> strategy.renameDirectory(createGcsItemId("src/"), createGcsItemId("dst/")));
    verifyNoInteractions(mockClient);
  }

  @Test
  void renameDirectory_multiThreadedBatchExecutor_completesPhase1BeforePhase2() throws IOException {
    GcsItemId srcDir = createGcsItemId("src/");
    when(mockClient.listObjectsPage(eq(srcDir), any()))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(
                    List.of(
                        createObjectInfo(createGcsItemIdWithGen("src/part-0.parquet", 1L)),
                        createObjectInfo(createGcsItemIdWithGen("src/part-1.parquet", 2L)),
                        createObjectInfo(createGcsItemIdWithGen("src/part-2.parquet", 3L)),
                        createObjectInfo(createGcsItemIdWithGen("src/_SUCCESS", 4L))))
                .build());
    AtomicInteger phase1Completed = new AtomicInteger();
    AtomicBoolean markerRanEarly = new AtomicBoolean(false);
    List<String> moved = Collections.synchronizedList(new ArrayList<>());
    doAnswer(
            inv -> {
              String name = inv.getArgument(1, GcsItemId.class).getObjectName().get();
              if (name.endsWith("_SUCCESS")) {
                if (phase1Completed.get() < 3) {
                  markerRanEarly.set(true);
                }
              } else {
                phase1Completed.incrementAndGet();
              }
              moved.add(name);
              return null;
            })
        .when(mockClient)
        .moveObject(any(), any());

    createRenameStrategy("_SUCCESS", 4).renameDirectory(srcDir, createGcsItemId("dst/"));

    assertThat(markerRanEarly.get()).isFalse();
    assertThat(moved)
        .containsExactly(
            "dst/part-0.parquet", "dst/part-1.parquet", "dst/part-2.parquet", "dst/_SUCCESS");
    assertThat(moved.get(moved.size() - 1)).isEqualTo("dst/_SUCCESS");
  }

  @Test
  void renameDirectory_multiThreadedBatchExecutor_propagatesError() throws IOException {
    GcsItemId srcDir = createGcsItemId("src/");
    when(mockClient.listObjectsPage(eq(srcDir), any()))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(
                    List.of(createObjectInfo(createGcsItemIdWithGen("src/part-0.parquet", 1L))))
                .build());
    AssertionError fatalError = new AssertionError("worker fatal error");
    doThrow(fatalError).when(mockClient).moveObject(any(), any());

    AssertionError thrown =
        assertThrows(
            AssertionError.class,
            () -> createRenameStrategy(null, 2).renameDirectory(srcDir, createGcsItemId("dst/")));

    assertThat(thrown).isSameInstanceAs(fatalError);
  }

  @Test
  void renameDirectory_multiThreadedBatchExecutor_interruptedWhileAwaiting_throwsInterruptedIO()
      throws Exception {
    GcsItemId srcDir = createGcsItemId("src/");
    when(mockClient.listObjectsPage(eq(srcDir), any()))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(
                    List.of(createObjectInfo(createGcsItemIdWithGen("src/part-0.parquet", 1L))))
                .build());
    CountDownLatch moveStarted = new CountDownLatch(1);
    CountDownLatch releaseMove = new CountDownLatch(1);
    doAnswer(
            inv -> {
              moveStarted.countDown();
              releaseMove.await(5, TimeUnit.SECONDS);
              return null;
            })
        .when(mockClient)
        .moveObject(any(), any());

    Thread callerThread = Thread.currentThread();
    Thread interrupter =
        new Thread(
            () -> {
              try {
                if (moveStarted.await(5, TimeUnit.SECONDS)) {
                  callerThread.interrupt();
                }
              } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
              }
            });
    interrupter.start();
    try {
      assertInterruptedIOException(
          () -> createRenameStrategy(null, 2).renameDirectory(srcDir, createGcsItemId("dst/")));
    } finally {
      releaseMove.countDown();
      interrupter.join(5_000);
    }
  }

  private static final GcsListOptions RENAME_LIST_OPTIONS =
      GcsListOptions.LIST_RECURSIVE.toBuilder()
          .setFields(
              GcsListOptions.ListField.NAME,
              GcsListOptions.ListField.GENERATION,
              GcsListOptions.ListField.CRC32C,
              GcsListOptions.ListField.MD5HASH)
          .build();

  private FlatNamespaceStrategyImpl createRenameStrategy(String markerPattern, int batchThreads) {
    return new FlatNamespaceStrategyImpl(
        mockClient,
        GcsFileSystemOptions.builder()
            .setMarkerFilePattern(markerPattern)
            .setGcsClientOptions(GcsClientOptions.builder().setBatchThreads(batchThreads).build())
            .build());
  }

  private static GcsItemId createGcsItemId(String objectName) {
    return GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(objectName).build();
  }

  private static GcsItemId createGcsItemIdWithGen(String objectName, long generation) {
    return GcsItemId.builder()
        .setBucketName(TEST_BUCKET)
        .setObjectName(objectName)
        .setContentGeneration(generation)
        .build();
  }

  private static GcsItemInfo createGcsItemInfo(String objectName, long size) {
    return GcsItemInfo.builder().setItemId(createGcsItemId(objectName)).setSize(size).build();
  }

  private static GcsItemInfo createObjectInfo(GcsItemId itemId) {
    return GcsItemInfo.builder()
        .setItemId(itemId)
        .setSize(10L)
        .setContentGeneration(itemId.getContentGeneration().orElse(1L))
        .setItemType(GcsItemInfo.ItemType.OBJECT)
        .build();
  }

  private static GcsItemInfo createPlaceholderInfo(GcsItemId itemId) {
    return GcsItemInfo.builder()
        .setItemId(itemId)
        .setSize(0L)
        .setContentGeneration(itemId.getContentGeneration().orElse(1L))
        .setItemType(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY)
        .build();
  }
}
