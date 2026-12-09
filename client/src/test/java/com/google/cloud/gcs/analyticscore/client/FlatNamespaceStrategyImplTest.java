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
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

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
import java.util.regex.Pattern;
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
    strategy =
        new FlatNamespaceStrategyImpl(
            mockClient, GcsFileSystemOptions.builder().build(), Optional.empty());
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
  void shouldAutoRepairImplicitDirectories_respectsAutoRepairOption() {
    assertThat(strategy.shouldAutoRepairImplicitDirectories()).isTrue();
    FlatNamespaceStrategyImpl disabled =
        new FlatNamespaceStrategyImpl(
            mockClient,
            GcsFileSystemOptions.builder().setAutoRepairImplicitDirectoriesEnabled(false).build(),
            Optional.empty());
    assertThat(disabled.shouldAutoRepairImplicitDirectories()).isFalse();
  }

  @Test
  void deleteDirectory_nonRecursiveEmpty_deletesPlaceholderOnly() throws IOException {
    GcsItemId dirId = createGcsItemIdWithGen(TEST_DIR + "/", 123L);
    GcsItemInfo dirInfo = createPlaceholderInfo(dirId);
    when(mockClient.listObjectsPage(dirId.toDirectoryId(), GcsListOptions.EMPTINESS_CHECK_FLAT))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder().setPrefixObject(dirInfo).build(),
            GcsListPage.<GcsItemInfo>builder().build());

    strategy.deleteDirectory(dirInfo, false);
    verify(mockClient).deleteObject(dirId);

    strategy.deleteDirectory(GcsItemInfo.createInferredDirectory(dirId.toDirectoryId()), false);
    verify(mockClient).deleteObject(dirId);
  }

  @Test
  void deleteDirectory_nonRecursiveNonEmptyDirObject_throwsDirectoryNotEmptyWithoutRequests() {
    GcsItemId dirId = createGcsItemIdWithGen(TEST_DIR + "/", 124L);
    GcsItemInfo nonEmptyDirObject = createPlaceholderInfo(dirId).toBuilder().setSize(7L).build();

    DirectoryNotEmptyException e =
        assertThrows(
            DirectoryNotEmptyException.class,
            () -> strategy.deleteDirectory(nonEmptyDirObject, false));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/" + TEST_DIR + "/");
    verifyNoInteractions(mockClient);
  }

  @Test
  void deleteDirectory_recursiveNonEmptyDirObject_deletesIt() throws IOException {
    GcsItemId dirId = createGcsItemIdWithGen(TEST_DIR + "/", 125L);
    GcsItemInfo nonEmptyDirObject = createPlaceholderInfo(dirId).toBuilder().setSize(9L).build();
    when(mockClient.listObjectsPage(dirId.toDirectoryId(), DeleteUtil.DELETE_LIST_OPTIONS))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().build());

    strategy.deleteDirectory(nonEmptyDirObject, true);

    verify(mockClient).deleteObject(dirId);
  }

  @Test
  void deleteDirectory_nonRecursiveNonEmptyOnSecondPage_paginatesAndThrowsDirectoryNotEmpty()
      throws IOException {
    GcsItemId dirId = createGcsItemId(TEST_DIR + "/");
    GcsItemInfo dirInfo = GcsItemInfo.createPlaceholderDirectory(dirId);
    when(mockClient.listObjectsPage(eq(dirId), any(GcsListOptions.class)))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(dirInfo)
                .setNextPageToken("token-2")
                .build(),
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixes(List.of(createGcsItemId(TEST_DIR + "/sub/")))
                .build());

    DirectoryNotEmptyException e =
        assertThrows(
            DirectoryNotEmptyException.class, () -> strategy.deleteDirectory(dirInfo, false));
    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/" + TEST_DIR + "/");
    verify(mockClient, never()).deleteObject(any());
  }

  @Test
  void deleteDirectory_nonRecursiveInterruptedBeforeAndAfterListing_preservesInterrupt()
      throws IOException {
    GcsItemId dirId = createGcsItemIdWithGen(TEST_DIR + "/", 12L);
    GcsItemInfo dirInfo = createPlaceholderInfo(dirId);

    Thread.currentThread().interrupt();
    assertInterruptedIOException(() -> strategy.deleteDirectory(dirInfo, false));
    verifyNoInteractions(mockClient);

    when(mockClient.listObjectsPage(dirId.toDirectoryId(), GcsListOptions.EMPTINESS_CHECK_FLAT))
        .thenAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              return GcsListPage.<GcsItemInfo>builder().setPrefixObject(dirInfo).build();
            });
    assertInterruptedIOException(() -> strategy.deleteDirectory(dirInfo, false));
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
    when(mockClient.listObjectsPage(eq(rootDir.toDirectoryId()), any(GcsListOptions.class)))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(rootInfo)
                .setItems(List.of(createObjectInfo(fileTop), createPlaceholderInfo(subDir)))
                .setNextPageToken("page-2")
                .build(),
            GcsListPage.<GcsItemInfo>builder()
                .setItems(
                    List.of(
                        createObjectInfo(fileSub),
                        createPlaceholderInfo(deepDir),
                        createObjectInfo(fileDeep)))
                .build());
    List<GcsItemId> deleteOrder = recordDeletedObjects();

    createSyncStrategy().deleteDirectory(rootInfo, true);

    assertThat(deleteOrder)
        .containsExactly(fileTop, fileSub, fileDeep, deepDir, subDir, rootDir)
        .inOrder();
  }

  @Test
  void deleteDirectory_recursiveConcurrent_parentsWaitForChildren() throws Exception {
    GcsItemId rootDir = createGcsItemIdWithGen("root/", 1L);
    GcsItemId subDir = createGcsItemIdWithGen("root/sub/", 2L);
    GcsItemId deepDir = createGcsItemIdWithGen("root/sub/deep/", 3L);
    GcsItemId fileTop = createGcsItemIdWithGen("root/a.txt", 4L);
    GcsItemId fileDeep = createGcsItemIdWithGen("root/sub/deep/c.txt", 5L);
    GcsItemInfo rootInfo = createPlaceholderInfo(rootDir);
    when(mockClient.listObjectsPage(rootDir.toDirectoryId(), DeleteUtil.DELETE_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(rootInfo)
                .setItems(
                    List.of(
                        createObjectInfo(fileTop),
                        createPlaceholderInfo(subDir),
                        createPlaceholderInfo(deepDir),
                        createObjectInfo(fileDeep)))
                .build());

    CountDownLatch fileDeepStarted = new CountDownLatch(1);
    CountDownLatch releaseFileDeep = new CountDownLatch(1);
    CountDownLatch deepDirStarted = new CountDownLatch(1);
    CountDownLatch releaseDeepDir = new CountDownLatch(1);
    CountDownLatch subDirStarted = new CountDownLatch(1);
    List<GcsItemId> startedDeletes = new CopyOnWriteArrayList<>();
    List<GcsItemId> completedDeletes = new CopyOnWriteArrayList<>();

    doAnswer(
            inv -> {
              GcsItemId itemId = inv.getArgument(0);
              startedDeletes.add(itemId);
              if (itemId.equals(fileDeep)) {
                fileDeepStarted.countDown();
                assertThat(releaseFileDeep.await(5, TimeUnit.SECONDS)).isTrue();
              } else if (itemId.equals(deepDir)) {
                deepDirStarted.countDown();
                assertThat(releaseDeepDir.await(5, TimeUnit.SECONDS)).isTrue();
              } else if (itemId.equals(subDir)) {
                subDirStarted.countDown();
              }
              completedDeletes.add(itemId);
              return null;
            })
        .when(mockClient)
        .deleteObject(any());

    FlatNamespaceStrategyImpl concurrentStrategy =
        new FlatNamespaceStrategyImpl(
            mockClient,
            GcsFileSystemOptions.builder()
                .setGcsClientOptions(GcsClientOptions.builder().setBatchThreads(2).build())
                .build(),
            Optional.empty());
    ExecutorService runner = Executors.newSingleThreadExecutor();
    try {
      Future<?> deleteFuture =
          runner.submit(
              () -> {
                concurrentStrategy.deleteDirectory(rootInfo, true);
                return null;
              });

      assertThat(fileDeepStarted.await(5, TimeUnit.SECONDS)).isTrue();
      // Phase-1 barrier: nested directory placeholders must wait for all file deletes to finish.
      assertThat(deepDirStarted.await(150, TimeUnit.MILLISECONDS)).isFalse();
      assertThat(startedDeletes).containsNoneOf(deepDir, subDir, rootDir);

      releaseFileDeep.countDown();
      assertThat(deepDirStarted.await(5, TimeUnit.SECONDS)).isTrue();
      // Per-level barrier: shallower parent placeholders must wait for deeper ones to finish.
      assertThat(subDirStarted.await(150, TimeUnit.MILLISECONDS)).isFalse();
      assertThat(startedDeletes).containsNoneOf(subDir, rootDir);

      releaseDeepDir.countDown();
      deleteFuture.get(5, TimeUnit.SECONDS);
    } finally {
      releaseFileDeep.countDown();
      releaseDeepDir.countDown();
      runner.shutdownNow();
    }

    assertThat(completedDeletes).hasSize(5);
    assertThat(completedDeletes.subList(0, 2)).containsExactly(fileTop, fileDeep);
    assertThat(completedDeletes.subList(2, 5)).containsExactly(deepDir, subDir, rootDir).inOrder();
  }

  @Test
  void deleteDirectory_recursiveChildDeleteFails_doesNotDeleteSelfPlaceholder() throws IOException {
    GcsItemId rootDir = createGcsItemIdWithGen("root/", 1L);
    GcsItemId childFile = createGcsItemIdWithGen("root/file.txt", 2L);
    GcsItemInfo rootInfo = createPlaceholderInfo(rootDir);
    when(mockClient.listObjectsPage(rootDir.toDirectoryId(), DeleteUtil.DELETE_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(rootInfo)
                .setItems(List.of(createObjectInfo(childFile)))
                .build());
    doThrow(new IOException("delete failed")).when(mockClient).deleteObject(childFile);

    IOException e =
        assertThrows(IOException.class, () -> createSyncStrategy().deleteDirectory(rootInfo, true));
    assertThat(e).hasMessageThat().isEqualTo("delete failed");
    verify(mockClient, never()).deleteObject(rootDir);
  }

  @Test
  void deleteBucketContents_nonRecursive_checksEmptiness() throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    when(mockClient.listObjectsPage(bucketId, GcsListOptions.EMPTINESS_CHECK_FLAT))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder().build(),
            GcsListPage.<GcsItemInfo>builder()
                .setItems(List.of(createGcsItemInfo("obj.txt", 10L)))
                .build());

    strategy.deleteBucketContents(bucketId, false);
    verify(mockClient, never()).deleteObject(any());
    assertThrows(
        DirectoryNotEmptyException.class, () -> strategy.deleteBucketContents(bucketId, false));
  }

  @Test
  void deleteBucketContents_recursive_deletesFilesBeforePlaceholdersDeepestFirst()
      throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    GcsItemId dirA = createGcsItemIdWithGen("a/", 1L);
    GcsItemId dirAB = createGcsItemIdWithGen("a/b/", 2L);
    GcsItemId file = createGcsItemIdWithGen("a/b/file.txt", 3L);
    when(mockClient.listObjectsPage(bucketId, DeleteUtil.DELETE_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(
                    List.of(
                        createPlaceholderInfo(dirA),
                        createPlaceholderInfo(dirAB),
                        createObjectInfo(file)))
                .build());
    List<GcsItemId> deleteOrder = recordDeletedObjects();

    createSyncStrategy().deleteBucketContents(bucketId, true);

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
    doAnswer(inv -> batches.add(inv.getArgument(0))).when(mockClient).deleteObjects(any());

    try (BatchExecutor batchExecutor = new BatchExecutor(batchThreads)) {
      DeleteUtil.queueObjectDeletes(
          mockClient,
          clientOptions,
          batchExecutor,
          createGcsItemId("dir/"),
          objectIds,
          new DeleteUtil.DeleteRetryBudget());
    }

    assertThat(batches).hasSize((objectCount + expectedBatchSize - 1) / expectedBatchSize);
    assertThat(batches.stream().mapToInt(List::size).max().getAsInt()).isEqualTo(expectedBatchSize);
    assertThat(batches.stream().flatMap(List::stream).collect(Collectors.toList()))
        .containsExactlyElementsIn(objectIds);
  }

  @Test
  void queueObjectDeletes_interruptedMidPage_stopsQueuingRemainingBatches() throws IOException {
    GcsClientOptions clientOptions =
        GcsClientOptions.builder().setBatchThreads(0).setMaxRequestsPerBatch(2).build();
    List<GcsItemId> objectIds =
        List.of(
            createGcsItemId("f0"),
            createGcsItemId("f1"),
            createGcsItemId("f2"),
            createGcsItemId("f3"));
    List<List<GcsItemId>> batches = new ArrayList<>();
    doAnswer(
            inv -> {
              batches.add(inv.getArgument(0));
              Thread.currentThread().interrupt();
              return null;
            })
        .when(mockClient)
        .deleteObjects(any());

    assertInterruptedIOException(
        () -> {
          try (BatchExecutor batchExecutor = new BatchExecutor(0)) {
            DeleteUtil.queueObjectDeletes(
                mockClient,
                clientOptions,
                batchExecutor,
                createGcsItemId("dir/"),
                objectIds,
                new DeleteUtil.DeleteRetryBudget());
          }
        });
    assertThat(batches).hasSize(1);
  }

  @Test
  @SuppressWarnings("unchecked")
  void deleteDirectory_recursiveHttpOutageAcrossPages_sharesRetryBudgetAcrossSlices() {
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

    GcsItemId rootDir = createGcsItemIdWithGen("root/", 1L);
    GcsItemInfo rootInfo = createPlaceholderInfo(rootDir);
    GcsClientOptions clientOptions =
        GcsClientOptions.builder().setBatchThreads(0).setMaxRequestsPerBatch(2).build();
    GcsFileSystemOptions fsOptions =
        GcsFileSystemOptions.builder().setGcsClientOptions(clientOptions).build();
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
                  .setPrefixObject(rootInfo)
                  .setItems(
                      List.of(
                          createObjectInfo(createGcsItemIdWithGen("root/a.txt", 11L)),
                          createObjectInfo(createGcsItemIdWithGen("root/b.txt", 12L))))
                  .setNextPageToken("page-2")
                  .build();
            }
            return GcsListPage.<GcsItemInfo>builder()
                .setItems(
                    List.of(
                        createObjectInfo(createGcsItemIdWithGen("root/c.txt", 13L)),
                        createObjectInfo(createGcsItemIdWithGen("root/d.txt", 14L))))
                .build();
          }
        };
    FlatNamespaceStrategyImpl realClientStrategy =
        new FlatNamespaceStrategyImpl(client, fsOptions, Optional.empty());

    try {
      assertThrows(IOException.class, () -> realClientStrategy.deleteDirectory(rootInfo, true));
    } finally {
      client.close();
    }

    verify(mockStorage, times(2)).batch();
    verify(batch, times(2)).submit();
    verify(mockStorage, times(1)).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void constructor_nullArguments_throwsNullPointerException() {
    GcsFileSystemOptions options = GcsFileSystemOptions.builder().build();

    assertThrows(
        NullPointerException.class,
        () -> new FlatNamespaceStrategyImpl(null, options, Optional.empty()));
    assertThrows(
        NullPointerException.class,
        () -> new FlatNamespaceStrategyImpl(mockClient, null, Optional.empty()));
    assertThrows(
        NullPointerException.class, () -> new FlatNamespaceStrategyImpl(mockClient, options, null));
  }

  @Test
  void renameDirectory_emptyDirWithOnlyPlaceholder_movesPlaceholderInSingleRpc()
      throws IOException {
    GcsItemId srcDir = createGcsItemId("src/");
    when(mockClient.listObjectsPage(srcDir, RENAME_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(createPlaceholderInfo(createGcsItemIdWithGen("src/", 10L)))
                .build());

    strategy.renameDirectory(srcDir, createGcsItemId("dst/"));

    verify(mockClient)
        .moveObject(createGcsItemIdWithGen("src/", 10L), createGcsItemIdWithGen("dst/", 0L));
  }

  @Test
  void renameDirectory_concurrentlyEmptiedImplicitDir_throwsFileNotFoundException()
      throws IOException {
    GcsItemId srcDir = createGcsItemId("src/");
    when(mockClient.listObjectsPage(srcDir, RENAME_LIST_OPTIONS))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().build());

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class,
            () -> strategy.renameDirectory(srcDir, createGcsItemId("dst/")));

    assertThat(e).hasMessageThat().contains("gs://" + TEST_BUCKET + "/src/");
    verify(mockClient, never()).moveObject(any(), any());
  }

  @Test
  void renameDirectory_wildcardMarkerPattern_doesNotDeferNestedDirectoryPlaceholders()
      throws IOException {
    GcsItemId srcDir = createGcsItemId("src/");
    when(mockClient.listObjectsPage(srcDir, RENAME_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(createPlaceholderInfo(createGcsItemIdWithGen("src/", 1L)))
                .setItems(
                    List.of(
                        createPlaceholderInfo(createGcsItemIdWithGen("src/sub/", 2L)),
                        createObjectInfo(createGcsItemIdWithGen("src/sub/data.parquet", 3L))))
                .build());
    List<String> movedOrder = new ArrayList<>();
    doAnswer(
            inv -> {
              movedOrder.add(inv.getArgument(1, GcsItemId.class).getObjectName().get());
              return null;
            })
        .when(mockClient)
        .moveObject(any(), any());

    createRenameStrategy(".*", 0).renameDirectory(srcDir, createGcsItemId("dst/"));

    assertThat(movedOrder).containsExactly("dst/", "dst/sub/", "dst/sub/data.parquet").inOrder();
  }

  @Test
  void renameDirectory_multiPageWithMarkerFiles_movesNonMarkersBeforeMarkersInDeterministicOrder()
      throws IOException {
    GcsItemId srcDir = createGcsItemId("src/");
    when(mockClient.listObjectsPage(srcDir, RENAME_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(createPlaceholderInfo(createGcsItemIdWithGen("src/", 1L)))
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
  @ValueSource(ints = {0, 4})
  void renameDirectory_moveFails_stillAttemptsOtherMovesOfPhase(int batchThreads)
      throws IOException {
    GcsItemId srcDir = createGcsItemId("src/");
    when(mockClient.listObjectsPage(eq(srcDir), any()))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(
                    List.of(
                        createObjectInfo(createGcsItemIdWithGen("src/a.txt", 11L)),
                        createObjectInfo(createGcsItemIdWithGen("src/b.txt", 12L)),
                        createObjectInfo(createGcsItemIdWithGen("src/c.txt", 13L))))
                .build());
    AccessDeniedException failure = new AccessDeniedException("gs://" + TEST_BUCKET + "/src/a.txt");
    doThrow(failure)
        .when(mockClient)
        .moveObject(
            createGcsItemIdWithGen("src/a.txt", 11L), createGcsItemIdWithGen("dst/a.txt", 0L));

    IOException thrown =
        assertThrows(
            IOException.class,
            () ->
                createRenameStrategy(null, batchThreads)
                    .renameDirectory(srcDir, createGcsItemId("dst/")));

    // As in hadoop-connectors, the moves after the failed one are still attempted.
    assertThat(thrown).isSameInstanceAs(failure);
    verify(mockClient)
        .moveObject(
            createGcsItemIdWithGen("src/b.txt", 12L), createGcsItemIdWithGen("dst/b.txt", 0L));
    verify(mockClient)
        .moveObject(
            createGcsItemIdWithGen("src/c.txt", 13L), createGcsItemIdWithGen("dst/c.txt", 0L));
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

  @ParameterizedTest
  @ValueSource(strings = {"/", "/src/", "a//", "a//b/"})
  void renameDirectory_malformedSourceSlashes_throwsIllegalArgumentException(String invalidSrc) {
    assertThrows(
        IllegalArgumentException.class,
        () -> strategy.renameDirectory(createGcsItemId(invalidSrc), createGcsItemId("dst/")));
    verifyNoInteractions(mockClient);
  }

  @Test
  void renameDirectory_sameDirectory_throwsIllegalArgumentException() {
    assertThrows(
        IllegalArgumentException.class,
        () -> strategy.renameDirectory(createGcsItemId("src"), createGcsItemId("src/")));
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

  @ParameterizedTest
  @ValueSource(strings = {"../src/", "a/./src/", "a/../src/", "src/.."})
  void renameDirectory_dotSegmentInSource_throwsIOExceptionBeforeListing(String invalidSrc) {
    IOException e =
        assertThrows(
            IOException.class,
            () -> strategy.renameDirectory(createGcsItemId(invalidSrc), createGcsItemId("dst/")));

    assertThat(e).hasMessageThat().contains("source contains '.' or '..' path segment");
    verifyNoInteractions(mockClient);
  }

  @ParameterizedTest
  @ValueSource(strings = {"../dst/", "a/./dst/", "a/../dst/", "dst/.."})
  void renameDirectory_dotSegmentInDestination_throwsIOExceptionBeforeListing(String invalidDst) {
    IOException e =
        assertThrows(
            IOException.class,
            () -> strategy.renameDirectory(createGcsItemId("src/"), createGcsItemId(invalidDst)));

    assertThat(e).hasMessageThat().contains("destination contains '.' or '..' path segment");
    verifyNoInteractions(mockClient);
  }

  @Test
  void renameDirectory_listedObjectOutsideSourceDirectory_throwsIOExceptionBeforeAnyMove()
      throws IOException {
    GcsItemId srcDir = createGcsItemId("src/");
    when(mockClient.listObjectsPage(eq(srcDir), any()))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(
                    List.of(
                        createObjectInfo(createGcsItemIdWithGen("src/valid.txt", 1L)),
                        createObjectInfo(createGcsItemIdWithGen("other/stray.txt", 2L))))
                .build());

    IOException e =
        assertThrows(
            IOException.class, () -> strategy.renameDirectory(srcDir, createGcsItemId("dst/")));

    assertThat(e).hasMessageThat().contains("is outside source");
    verify(mockClient, never()).moveObject(any(), any());
  }

  @Test
  void renameDirectory_onlyMarkerFiles_movesMarkerFiles() throws IOException {
    GcsItemId srcDir = createGcsItemId("src/");
    when(mockClient.listObjectsPage(eq(srcDir), any()))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(List.of(createObjectInfo(createGcsItemIdWithGen("src/_SUCCESS", 3L))))
                .build());

    createRenameStrategy("_SUCCESS", 0).renameDirectory(srcDir, createGcsItemId("dst/"));

    verify(mockClient)
        .moveObject(
            createGcsItemIdWithGen("src/_SUCCESS", 3L), createGcsItemIdWithGen("dst/_SUCCESS", 0L));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void renameDirectory_ownPlaceholderListedAmongItems_movesPlaceholderOnce(
      boolean alsoReturnedAsPrefixObject) throws IOException {
    GcsItemId srcDir = createGcsItemId("src/");
    GcsItemInfo placeholder = createPlaceholderInfo(createGcsItemIdWithGen("src/", 5L));
    GcsListPage.Builder<GcsItemInfo> page =
        GcsListPage.<GcsItemInfo>builder().setItems(List.of(placeholder));
    if (alsoReturnedAsPrefixObject) {
      page.setPrefixObject(placeholder);
    }
    when(mockClient.listObjectsPage(eq(srcDir), any())).thenReturn(page.build());

    strategy.renameDirectory(srcDir, createGcsItemId("dst/"));

    verify(mockClient)
        .moveObject(createGcsItemIdWithGen("src/", 5L), createGcsItemIdWithGen("dst/", 0L));
    verify(mockClient, times(1)).moveObject(any(), any());
  }

  @Test
  void renameDirectory_interruptedWhileListing_throwsInterruptedIOExceptionBeforeAnyMove() {
    Thread.currentThread().interrupt();
    assertInterruptedIOException(
        () -> strategy.renameDirectory(createGcsItemId("src/"), createGcsItemId("dst/")));
    verifyNoInteractions(mockClient);
  }

  @Test
  void renameDirectory_interruptedBeforeQueuingMove_throwsInterruptedIOException()
      throws IOException {
    GcsItemId srcDir = createGcsItemId("src/");
    when(mockClient.listObjectsPage(eq(srcDir), any()))
        .thenAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              return GcsListPage.<GcsItemInfo>builder()
                  .setItems(
                      List.of(createObjectInfo(createGcsItemIdWithGen("src/part-0.parquet", 1L))))
                  .build();
            });

    assertInterruptedIOException(
        () -> createRenameStrategy(null, 0).renameDirectory(srcDir, createGcsItemId("dst/")));
    verify(mockClient, never()).moveObject(any(), any());
  }

  @Test
  void renameDirectory_multiThreadedBatchExecutor_completesPhase1BeforePhase2() throws Exception {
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
    CountDownLatch heldMoveStarted = new CountDownLatch(1);
    CountDownLatch releaseHeldMove = new CountDownLatch(1);
    CountDownLatch markerStarted = new CountDownLatch(1);
    List<String> moved = new CopyOnWriteArrayList<>();
    doAnswer(
            inv -> {
              String name = inv.getArgument(1, GcsItemId.class).getObjectName().get();
              if (name.equals("dst/part-2.parquet")) {
                heldMoveStarted.countDown();
                assertThat(releaseHeldMove.await(5, TimeUnit.SECONDS)).isTrue();
              } else if (name.equals("dst/_SUCCESS")) {
                markerStarted.countDown();
              }
              moved.add(name);
              return null;
            })
        .when(mockClient)
        .moveObject(any(), any());

    FlatNamespaceStrategyImpl renameStrategy = createRenameStrategy("_SUCCESS", 4);
    ExecutorService runner = Executors.newSingleThreadExecutor();
    try {
      Future<?> renameFuture =
          runner.submit(
              () -> {
                renameStrategy.renameDirectory(srcDir, createGcsItemId("dst/"));
                return null;
              });

      assertThat(heldMoveStarted.await(5, TimeUnit.SECONDS)).isTrue();
      // Phase barrier: the marker file is not moved while a phase-1 move is still running.
      assertThat(markerStarted.await(150, TimeUnit.MILLISECONDS)).isFalse();
      assertThat(moved).doesNotContain("dst/_SUCCESS");

      releaseHeldMove.countDown();
      renameFuture.get(5, TimeUnit.SECONDS);
    } finally {
      releaseHeldMove.countDown();
      runner.shutdownNow();
    }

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
    // The strategy matches the pattern against the whole relative path, so anchor it as callers
    // must.
    Optional<Pattern> markerFilePattern =
        Optional.ofNullable(markerPattern)
            .map(pattern -> Pattern.compile("^(.+/)?(?:" + pattern + ")$"));
    return new FlatNamespaceStrategyImpl(
        mockClient,
        GcsFileSystemOptions.builder()
            .setGcsClientOptions(GcsClientOptions.builder().setBatchThreads(batchThreads).build())
            .build(),
        markerFilePattern);
  }

  private FlatNamespaceStrategyImpl createSyncStrategy() {
    return new FlatNamespaceStrategyImpl(
        mockClient,
        GcsFileSystemOptions.builder()
            .setGcsClientOptions(GcsClientOptions.builder().setBatchThreads(0).build())
            .build(),
        Optional.empty());
  }

  private List<GcsItemId> recordDeletedObjects() throws IOException {
    List<GcsItemId> deleteOrder = new ArrayList<>();
    doAnswer(inv -> deleteOrder.add(inv.getArgument(0))).when(mockClient).deleteObject(any());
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
