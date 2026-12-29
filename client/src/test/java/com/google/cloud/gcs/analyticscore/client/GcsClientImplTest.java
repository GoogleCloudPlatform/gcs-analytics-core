/*
 * Copyright 2025 Google LLC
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

import static com.google.common.truth.Truth.assertThat;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.api.core.ApiFunction;
import com.google.api.core.ApiFuture;
import com.google.api.core.ApiFutures;
import com.google.api.core.ForwardingApiFuture;
import com.google.api.core.SettableApiFuture;
import com.google.api.gax.longrunning.OperationFuture;
import com.google.api.gax.longrunning.OperationFutureImpl;
import com.google.api.gax.longrunning.OperationSnapshot;
import com.google.api.gax.paging.Page;
import com.google.api.gax.retrying.RetryingFuture;
import com.google.api.gax.retrying.TimedAttemptSettings;
import com.google.api.gax.rpc.AlreadyExistsException;
import com.google.api.gax.rpc.FailedPreconditionException;
import com.google.api.gax.rpc.NoHeaderProvider;
import com.google.api.gax.rpc.NotFoundException;
import com.google.api.gax.rpc.PermissionDeniedException;
import com.google.api.gax.rpc.UnauthenticatedException;
import com.google.api.gax.rpc.UnimplementedException;
import com.google.auth.Credentials;
import com.google.auth.oauth2.QuotaProjectIdProvider;
import com.google.cloud.NoCredentials;
import com.google.cloud.ReadChannel;
import com.google.cloud.gcs.analyticscore.client.auth.GcsAuthOptions;
import com.google.cloud.gcs.analyticscore.common.GcsAnalyticsCoreTelemetryConstants;
import com.google.cloud.gcs.analyticscore.common.cache.AnalyticsCache;
import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.http.HttpTransportOptions.DefaultHttpTransportFactory;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobAppendableUpload;
import com.google.cloud.storage.BlobAppendableUpload.AppendableUploadWriteableByteChannel;
import com.google.cloud.storage.BlobAppendableUploadConfig;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.BlobReadSession;
import com.google.cloud.storage.BlobWriteSession;
import com.google.cloud.storage.BlobWriteSessionConfig;
import com.google.cloud.storage.BlobWriteSessionConfigs;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.BucketInfo;
import com.google.cloud.storage.BucketInfo.CustomPlacementConfig;
import com.google.cloud.storage.BucketInfo.HierarchicalNamespace;
import com.google.cloud.storage.BucketInfo.IamConfiguration;
import com.google.cloud.storage.BucketInfo.LifecycleRule;
import com.google.cloud.storage.BucketInfo.LifecycleRule.LifecycleAction;
import com.google.cloud.storage.BucketInfo.LifecycleRule.LifecycleCondition;
import com.google.cloud.storage.BufferToDiskThenUpload;
import com.google.cloud.storage.DefaultBlobWriteSessionConfig;
import com.google.cloud.storage.GrpcStorageOptions;
import com.google.cloud.storage.HttpStorageOptions;
import com.google.cloud.storage.ParallelCompositeUploadBlobWriteSessionConfig;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobField;
import com.google.cloud.storage.Storage.BlobListOption;
import com.google.cloud.storage.Storage.BucketGetOption;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageBatchResult;
import com.google.cloud.storage.StorageClass;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.google.cloud.storage.contrib.nio.testing.LocalStorageHelper;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.hash.Hashing;
import com.google.common.io.BaseEncoding;
import com.google.protobuf.ByteString;
import com.google.protobuf.Empty;
import com.google.protobuf.Timestamp;
import com.google.storage.control.v2.CreateFolderRequest;
import com.google.storage.control.v2.DeleteFolderRecursiveMetadata;
import com.google.storage.control.v2.DeleteFolderRecursiveRequest;
import com.google.storage.control.v2.DeleteFolderRequest;
import com.google.storage.control.v2.Folder;
import com.google.storage.control.v2.GetFolderRequest;
import com.google.storage.control.v2.ListFoldersRequest;
import com.google.storage.control.v2.RenameFolderMetadata;
import com.google.storage.control.v2.RenameFolderRequest;
import com.google.storage.control.v2.StorageControlClient;
import com.google.storage.control.v2.StorageControlSettings;
import com.google.storage.v2.BidiReadHandle;
import com.google.storage.v2.BidiReadObjectRequest;
import com.google.storage.v2.BidiReadObjectResponse;
import com.google.storage.v2.ChecksummedData;
import com.google.storage.v2.GetObjectRequest;
import com.google.storage.v2.ObjectRangeData;
import com.google.storage.v2.ReadRange;
import com.google.storage.v2.StorageGrpc;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Answers;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

class GcsClientImplTest {

  private static final String TEST_PROJECT = "test-project";
  private static final String TEST_BUCKET = "test-bucket";
  private static final String TEST_OBJECT = "test-object";
  private static final String TEST_BUCKET_NAME = "test-bucket-name";
  private static final String TEST_BUCKET_ID = "test-bucket-id";
  private static final String TEST_OBJECT_ID = "test-object-id";
  private static final String TEST_WRITE_OBJECT = "test-write-object";
  private static final String TEST_NON_EXISTENT_OBJECT = "non-existent-object";
  private static final String TEST_HNS_BUCKET = "hns-bucket";
  private static final String TEST_FLAT_BUCKET = "flat-bucket";
  private static final String TEST_NON_EXISTENT_BUCKET = "non-existent-bucket";
  private static final String TEST_FORBIDDEN_BUCKET = "forbidden-bucket";
  private static final String TEST_ERROR_BUCKET = "error-bucket";
  private static final String TEST_LOCATION = "US";
  private static final String TEST_FOLDER_NAME = "test-folder";
  private static final String TEST_DIR = "dir/";
  private static final String TEST_OBJECT_NAME = "test-object-name";
  private static final String BLOB_WRITE_SESSION_CONFIG_FIELD = "blobWriteSessionConfig";
  private static final int MB = 1024 * 1024;
  private static final String RAPID_STORAGE_CLASS = "RAPID";
  private static final String TEST_ENCRYPTION_KEY = "MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTI=";
  private static final String TEST_DIRECTORY_CONTENT_TYPE = "application/x-directory";
  private static final String TEST_CONTENT_ENCODING = "identity";
  private static final long TEST_CONTENT_GENERATION = 123L;

  private static final GcsClientOptions TEST_GCS_CLIENT_OPTIONS =
      GcsClientOptions.builder().setProjectId(TEST_PROJECT).build();
  private static final GcsItemId TEST_ITEM_ID =
      GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
  private static final GcsItemId TEST_DIR_ITEM_ID =
      GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName(TEST_DIR).build();
  private static final BlobInfo TEST_BLOB_INFO =
      BlobInfo.newBuilder(BlobId.of(TEST_BUCKET, TEST_OBJECT))
          .setContentType("application/octet-stream")
          .build();
  private static final GcsWriteOptions DEFAULT_WRITE_OPTIONS = GcsWriteOptions.builder().build();

  private final Storage storage = LocalStorageHelper.getOptions().getService();
  private final Supplier<ExecutorService> executorServiceSupplier =
      Suppliers.memoize(() -> Executors.newFixedThreadPool(30));
  private final Telemetry telemetry = new Telemetry(ImmutableList.of());

  private GcsClient gcsClient;

  @BeforeEach
  void setUp() throws IOException {
    gcsClient = createClientWithMockStorage(storage);
  }

  @Test
  void getGcsItemInfo_itemIdPointsToDirectory_throwsUnsupportedOperationException() {
    GcsItemId directoryItemId = GcsItemId.builder().setBucketName(TEST_BUCKET_ID).build();

    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class, () -> gcsClient.getGcsItemInfo(directoryItemId));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(String.format("Expected gcs object but got %s", directoryItemId));
  }

  @Test
  void getGcsItemInfo_gcsObjectExists_returnsItemInfo() throws IOException {
    String objectData = "hello world";
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_ID).setObjectName(TEST_OBJECT_ID).build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 1L), objectData);

    GcsItemInfo itemInfo = gcsClient.getGcsItemInfo(itemId);

    GcsItemId expectedItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET_ID)
            .setObjectName(TEST_OBJECT_ID)
            .setContentGeneration(itemInfo.getContentGeneration().get())
            .build();
    assertThat(itemInfo.getItemId()).isEqualTo(expectedItemId);
    assertThat(itemInfo.getSize()).isEqualTo(objectData.length());
    assertThat(itemInfo.getContentGeneration().get()).isEqualTo(1L);
    assertThat(itemInfo.getVerificationAttributes().get().getMd5hash()).isNull();
    assertThat(itemInfo.getVerificationAttributes().get().getCrc32c()).isNotNull();
  }

  @Test
  void getGcsItemInfo_placeholderDirectory_returnsPlaceholderDirectoryItemInfo()
      throws IOException {
    GcsItemId directoryId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/").build();
    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getBucket()).thenReturn(TEST_BUCKET);
    when(mockBlob.getName()).thenReturn("dir/");
    when(mockBlob.getGeneration()).thenReturn(1L);
    when(mockBlob.isDirectory()).thenReturn(true);
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(eq(BlobId.of(TEST_BUCKET, "dir/")), any(Storage.BlobGetOption[].class)))
        .thenReturn(mockBlob);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    GcsItemInfo itemInfo = clientWithMock.getGcsItemInfo(directoryId);

    assertThat(itemInfo.getItemId().getBucketName()).isEqualTo(TEST_BUCKET);
    assertThat(itemInfo.getItemId().getObjectName()).hasValue("dir/");
    assertThat(itemInfo.getItemType()).isEqualTo(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY);
    assertThat(itemInfo.getVerificationAttributes()).isEmpty();
  }

  @Test
  void getGcsItemInfo_trailingSlashNotReportedAsDirectory_returnsPlaceholderDirectory()
      throws IOException {
    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getBucket()).thenReturn(TEST_BUCKET_NAME);
    when(mockBlob.getName()).thenReturn(TEST_DIR);
    when(mockBlob.isDirectory()).thenReturn(false);
    when(mockBlob.getSize()).thenReturn(0L);
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET_NAME, TEST_DIR)), any(Storage.BlobGetOption[].class)))
        .thenReturn(mockBlob);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemInfo itemInfo = clientWithMock.getGcsItemInfo(TEST_DIR_ITEM_ID);

    assertThat(itemInfo.getSize()).isEqualTo(0L);
    assertThat(itemInfo.getItemType()).isEqualTo(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY);
  }

  @ParameterizedTest
  @CsvSource({"md5, crc", ", crc", "md5, "})
  void getGcsItemInfo_withChecksums_returnsVerificationAttributes(String md5, String crc32c)
      throws IOException {
    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getBucket()).thenReturn(TEST_BUCKET);
    when(mockBlob.getName()).thenReturn(TEST_OBJECT);
    if (md5 != null) {
      when(mockBlob.getMd5()).thenReturn(BaseEncoding.base64().encode(md5.getBytes(UTF_8)));
    }
    if (crc32c != null) {
      when(mockBlob.getCrc32c()).thenReturn(BaseEncoding.base64().encode(crc32c.getBytes(UTF_8)));
    }
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(any(BlobId.class), any(Storage.BlobGetOption[].class)))
        .thenReturn(mockBlob);

    GcsItemInfo itemInfo = createClientWithMockStorage(mockStorage).getGcsItemInfo(TEST_ITEM_ID);

    byte[] expectedMd5 = md5 != null ? md5.getBytes(UTF_8) : null;
    byte[] expectedCrc32c = crc32c != null ? crc32c.getBytes(UTF_8) : null;
    assertThat(itemInfo.getVerificationAttributes())
        .hasValue(VerificationAttributes.create(expectedMd5, expectedCrc32c));
  }

  @Test
  void getGcsItemInfo_nullSize_defaultsToZero() throws IOException {
    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getBucket()).thenReturn(TEST_BUCKET);
    when(mockBlob.getName()).thenReturn(TEST_OBJECT);
    when(mockBlob.getSize()).thenReturn(null);
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(any(BlobId.class), any(Storage.BlobGetOption[].class)))
        .thenReturn(mockBlob);

    GcsItemInfo itemInfo = createClientWithMockStorage(mockStorage).getGcsItemInfo(TEST_ITEM_ID);

    assertThat(itemInfo.getSize()).isEqualTo(0L);
  }

  @Test
  void getGcsItemInfo_storageReturnsNull_throwsFileNotFoundException() throws IOException {
    GcsItemId nonExistentItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET_NAME)
            .setObjectName(TEST_NON_EXISTENT_OBJECT)
            .build();

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class, () -> gcsClient.getGcsItemInfo(nonExistentItemId));
    assertThat(e.getCause()).isInstanceOf(StorageException.class);
    assertThat(((StorageException) e.getCause()).getCode()).isEqualTo(404);
  }

  @Test
  void getGcsItemInfo_pinnedGeneration_requestsPinnedBlobIdAndReturnsPinnedInfo()
      throws IOException {
    Blob pinnedBlob = createVersionedBlob(TEST_BUCKET, TEST_OBJECT, 1L, 11L);
    Blob liveBlob = createVersionedBlob(TEST_BUCKET, TEST_OBJECT, 2L, 22L);
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), any(Storage.BlobGetOption[].class)))
        .thenReturn(liveBlob);
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)), any(Storage.BlobGetOption[].class)))
        .thenReturn(pinnedBlob);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId pinnedItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(1L)
            .build();

    GcsItemInfo itemInfo = clientWithMock.getGcsItemInfo(pinnedItemId);

    assertThat(itemInfo.getItemId()).isEqualTo(pinnedItemId);
    assertThat(itemInfo.getContentGeneration()).hasValue(1L);
    assertThat(itemInfo.getSize()).isEqualTo(11L);
    verify(mockStorage)
        .get(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)), any(Storage.BlobGetOption[].class));
    verify(mockStorage, never())
        .get(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), any(Storage.BlobGetOption[].class));
  }

  @Test
  void getGcsItemInfo_pinnedGenerationMissing_throwsFileNotFoundException() {
    Blob liveBlob = createVersionedBlob(TEST_BUCKET, TEST_OBJECT, 2L, 22L);
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), any(Storage.BlobGetOption[].class)))
        .thenReturn(liveBlob);
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)), any(Storage.BlobGetOption[].class)))
        .thenReturn(null);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId pinnedItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(1L)
            .build();

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class, () -> clientWithMock.getGcsItemInfo(pinnedItemId));

    assertThat(e).hasMessageThat().contains("#1");
    assertThat(e.getCause()).isInstanceOf(StorageException.class);
    assertThat(((StorageException) e.getCause()).getCode()).isEqualTo(404);
    verify(mockStorage)
        .get(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)), any(Storage.BlobGetOption[].class));
    verify(mockStorage, never())
        .get(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), any(Storage.BlobGetOption[].class));
  }

  @Test
  void getGcsItemInfo_pinnedGeneration_storageThrows404_throwsFileNotFoundException() {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)), any(Storage.BlobGetOption[].class)))
        .thenThrow(new StorageException(404, "Not Found"));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId pinnedItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(1L)
            .build();

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class, () -> clientWithMock.getGcsItemInfo(pinnedItemId));

    assertThat(e).hasMessageThat().contains("#1");
    assertThat(e.getCause()).isInstanceOf(StorageException.class);
    assertThat(((StorageException) e.getCause()).getCode()).isEqualTo(404);
    verify(mockStorage)
        .get(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)), any(Storage.BlobGetOption[].class));
    verify(mockStorage, never())
        .get(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), any(Storage.BlobGetOption[].class));
  }

  @Test
  void getGcsItemInfo_pinnedGeneration_storageThrows403_throwsAccessDeniedException() {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)), any(Storage.BlobGetOption[].class)))
        .thenThrow(new StorageException(403, "Forbidden"));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId pinnedItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(1L)
            .build();

    AccessDeniedException e =
        assertThrows(
            AccessDeniedException.class, () -> clientWithMock.getGcsItemInfo(pinnedItemId));

    assertThat(e).hasMessageThat().contains("Access denied to object during metadata lookup");
    assertThat(e.getCause()).isInstanceOf(StorageException.class);
    assertThat(((StorageException) e.getCause()).getCode()).isEqualTo(403);
    verify(mockStorage)
        .get(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)), any(Storage.BlobGetOption[].class));
    verify(mockStorage, never())
        .get(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), any(Storage.BlobGetOption[].class));
  }

  @Test
  void getGcsItemInfo_zeroContentGeneration_requestsUnversionedBlobIdAndReturnsLiveInfo()
      throws IOException {
    Blob liveBlob = createVersionedBlob(TEST_BUCKET, TEST_OBJECT, 2L, 22L);
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), any(Storage.BlobGetOption[].class)))
        .thenReturn(liveBlob);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId zeroGenItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(0L)
            .build();

    GcsItemInfo itemInfo = clientWithMock.getGcsItemInfo(zeroGenItemId);

    assertThat(itemInfo.getContentGeneration()).hasValue(2L);
    assertThat(itemInfo.getItemId().getContentGeneration()).hasValue(2L);
    assertThat(itemInfo.getSize()).isEqualTo(22L);
    verify(mockStorage)
        .get(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), any(Storage.BlobGetOption[].class));
    verify(mockStorage, never())
        .get(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 0L)), any(Storage.BlobGetOption[].class));
  }

  @Test
  void openReadChannel_gcsObjectExists_returnsChannelWithCorrectSizeAndContent()
      throws IOException {
    String objectData = "hello world";
    GcsReadOptions readOptions = GcsReadOptions.builder().setUserProjectId(TEST_PROJECT).build();
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName(TEST_OBJECT_NAME).build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L), objectData);
    ByteBuffer buffer = ByteBuffer.allocate(objectData.length());

    SeekableByteChannel channel = gcsClient.openReadChannel(itemInfo, readOptions);
    int bytesRead = channel.read(buffer);

    assertThat(channel.size()).isEqualTo(objectData.length());
    assertThat(bytesRead).isEqualTo(objectData.length());
    assertThat(new String(buffer.array(), UTF_8)).isEqualTo(objectData);
  }

  @Test
  void openReadChannel_itemId_gcsObjectExists_returnsChannelWithCorrectSizeAndContent()
      throws IOException {
    String objectData = "hello world";
    GcsReadOptions readOptions = GcsReadOptions.builder().setUserProjectId(TEST_PROJECT).build();
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName(TEST_OBJECT_NAME).build();
    // The lazy size lookup sends fields and userProject together, which the strict fake rejects.
    Storage lenientStorage = LocalStorageHelper.customOptions(false).getService();
    StorageTestUtils.createBlobInStorage(
        lenientStorage,
        BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L),
        objectData);
    GcsClient client = createClientWithMockStorage(lenientStorage);
    ByteBuffer buffer = ByteBuffer.allocate(objectData.length());

    SeekableByteChannel channel = client.openReadChannel(itemId, readOptions);
    int bytesRead = channel.read(buffer);

    assertThat(channel.size()).isEqualTo(objectData.length());
    assertThat(channel.size())
        .isEqualTo(objectData.length()); // Call twice to cover cached size branch
    assertThat(bytesRead).isEqualTo(objectData.length());
    assertThat(new String(buffer.array(), UTF_8)).isEqualTo(objectData);
  }

  @Test
  void openReadChannel_pinnedGeneration_sizeThenRandomReadUsesPinnedGeneration()
      throws IOException {
    String pinnedPayload = "version-one";
    String livePayload = "version-two";
    Blob pinnedBlob = createVersionedBlob(TEST_BUCKET, TEST_OBJECT, 1L, pinnedPayload.length());
    Blob liveBlob = createVersionedBlob(TEST_BUCKET, TEST_OBJECT, 2L, livePayload.length());
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), any(Storage.BlobGetOption[].class)))
        .thenReturn(liveBlob);
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)), any(Storage.BlobGetOption[].class)))
        .thenReturn(pinnedBlob);
    ReadChannel pinnedReadChannel = createMockReadChannel(pinnedPayload);
    ReadChannel liveReadChannel = createMockReadChannel(livePayload);
    when(mockStorage.reader(
            eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)), any(Storage.BlobSourceOption[].class)))
        .thenReturn(pinnedReadChannel);
    when(mockStorage.reader(
            eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 2L)), any(Storage.BlobSourceOption[].class)))
        .thenReturn(liveReadChannel);

    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId pinnedItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(1L)
            .build();
    GcsReadOptions readOptions =
        GcsReadOptions.builder().setFileAccessPattern(FileAccessPattern.RANDOM).build();

    try (SeekableByteChannel channel = clientWithMock.openReadChannel(pinnedItemId, readOptions)) {
      assertThat(channel.size()).isEqualTo(pinnedPayload.length());

      ByteBuffer buffer = ByteBuffer.allocate(pinnedPayload.length());
      int bytesRead = channel.read(buffer);

      assertThat(bytesRead).isEqualTo(pinnedPayload.length());
      assertThat(new String(buffer.array(), UTF_8)).isEqualTo(pinnedPayload);
    }

    verify(mockStorage)
        .reader(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)), any(Storage.BlobSourceOption[].class));
    verify(mockStorage, never())
        .reader(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 2L)), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void openReadChannel_zeroContentGeneration_sizeAndRandomReadUseLiveObject() throws IOException {
    String livePayload = "version-two";
    Blob liveBlob = createVersionedBlob(TEST_BUCKET, TEST_OBJECT, 2L, livePayload.length());
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), any(Storage.BlobGetOption[].class)))
        .thenReturn(liveBlob);
    ReadChannel liveReadChannel = createMockReadChannel(livePayload);
    when(mockStorage.reader(
            eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 2L)), any(Storage.BlobSourceOption[].class)))
        .thenReturn(liveReadChannel);

    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId zeroGenItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(0L)
            .build();
    GcsReadOptions readOptions =
        GcsReadOptions.builder().setFileAccessPattern(FileAccessPattern.RANDOM).build();

    try (SeekableByteChannel channel = clientWithMock.openReadChannel(zeroGenItemId, readOptions)) {
      assertThat(channel.size()).isEqualTo(livePayload.length());

      ByteBuffer buffer = ByteBuffer.allocate(livePayload.length());
      int bytesRead = channel.read(buffer);

      assertThat(bytesRead).isEqualTo(livePayload.length());
      assertThat(new String(buffer.array(), UTF_8)).isEqualTo(livePayload);
    }

    verify(mockStorage)
        .get(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), any(Storage.BlobGetOption[].class));
    verify(mockStorage, never())
        .get(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 0L)), any(Storage.BlobGetOption[].class));
    verify(mockStorage)
        .reader(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 2L)), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void openReadChannel_zeroContentGeneration_defaultAutoSequentialSizeThenReadUsesLiveObject()
      throws IOException {
    String livePayload = "version-two";
    Blob liveBlob = createVersionedBlob(TEST_BUCKET, TEST_OBJECT, 2L, livePayload.length());
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), any(Storage.BlobGetOption[].class)))
        .thenReturn(liveBlob);
    ReadChannel unreadUnversionedChannel = mock(ReadChannel.class);
    when(unreadUnversionedChannel.isOpen()).thenReturn(true);
    ReadChannel liveReadChannel = createMockReadChannel(livePayload);
    when(mockStorage.reader(
            eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), any(Storage.BlobSourceOption[].class)))
        .thenReturn(unreadUnversionedChannel);
    when(mockStorage.reader(
            eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 2L)), any(Storage.BlobSourceOption[].class)))
        .thenReturn(liveReadChannel);

    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId zeroGenItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(0L)
            .build();
    GcsReadOptions defaultOptions = GcsReadOptions.builder().build();

    try (SeekableByteChannel channel =
        clientWithMock.openReadChannel(zeroGenItemId, defaultOptions)) {
      assertThat(channel.size()).isEqualTo(livePayload.length());

      ByteBuffer buffer = ByteBuffer.allocate(livePayload.length());
      int bytesRead = channel.read(buffer);

      assertThat(bytesRead).isEqualTo(livePayload.length());
      assertThat(new String(buffer.array(), UTF_8)).isEqualTo(livePayload);
    }

    verify(unreadUnversionedChannel).close();
    verify(unreadUnversionedChannel, never()).read(any(ByteBuffer.class));
    verify(mockStorage)
        .get(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), any(Storage.BlobGetOption[].class));
    verify(mockStorage, never())
        .get(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 0L)), any(Storage.BlobGetOption[].class));
    verify(mockStorage, never())
        .reader(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 0L)), any(Storage.BlobSourceOption[].class));
    verify(mockStorage)
        .reader(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 2L)), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void
      getGcsItemInfo_negativeContentGeneration_throwsIllegalArgumentExceptionWithoutCallingStorage() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId negativeGenItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(-1L)
            .build();

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> clientWithMock.getGcsItemInfo(negativeGenItemId));

    assertThat(e).hasMessageThat().contains("contentGeneration");
    verifyNoInteractions(mockStorage);
  }

  @Test
  void
      openReadChannel_negativeContentGeneration_throwsIllegalArgumentExceptionWithoutCallingStorage() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId negativeGenItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(-1L)
            .build();

    IllegalArgumentException sequentialException =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                clientWithMock.openReadChannel(
                    negativeGenItemId, GcsReadOptions.builder().build()));
    IllegalArgumentException randomException =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                clientWithMock.openReadChannel(
                    negativeGenItemId,
                    GcsReadOptions.builder()
                        .setFileAccessPattern(FileAccessPattern.RANDOM)
                        .build()));
    assertThat(sequentialException).hasMessageThat().contains("contentGeneration");
    assertThat(randomException).hasMessageThat().contains("contentGeneration");
    verifyNoInteractions(mockStorage);
  }

  private static Blob createVersionedBlob(
      String bucket, String object, long generation, long size) {
    Blob blob = mock(Blob.class);
    when(blob.getBucket()).thenReturn(bucket);
    when(blob.getName()).thenReturn(object);
    when(blob.getGeneration()).thenReturn(generation);
    when(blob.getSize()).thenReturn(size);
    return blob;
  }

  private static ReadChannel createMockReadChannel(String content) throws IOException {
    byte[] data = content.getBytes(UTF_8);
    AtomicInteger offset = new AtomicInteger(0);
    ReadChannel mockReadChannel = mock(ReadChannel.class);
    when(mockReadChannel.isOpen()).thenReturn(true);
    when(mockReadChannel.read(any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              int currentOffset = offset.get();
              if (currentOffset >= data.length) {
                return -1;
              }
              ByteBuffer dst = invocation.getArgument(0);
              int bytesToCopy = Math.min(dst.remaining(), data.length - currentOffset);
              dst.put(data, currentOffset, bytesToCopy);
              offset.addAndGet(bytesToCopy);
              return bytesToCopy;
            });
    return mockReadChannel;
  }

  @Test
  void openReadChannel_nullItemId_throwsNullPointerException() {
    GcsReadOptions readOptions = GcsReadOptions.builder().setUserProjectId(TEST_PROJECT).build();

    NullPointerException e =
        assertThrows(
            NullPointerException.class,
            () -> gcsClient.openReadChannel((GcsItemId) null, readOptions));
    assertThat(e).hasMessageThat().isEqualTo("gcsItemId should not be null");
  }

  @Test
  void openReadChannel_nullItemInfo_throwsNullPointerException() {
    GcsReadOptions readOptions = GcsReadOptions.builder().setUserProjectId(TEST_PROJECT).build();

    NullPointerException e =
        assertThrows(
            NullPointerException.class,
            () -> gcsClient.openReadChannel((GcsItemInfo) null, readOptions));
    assertThat(e).hasMessageThat().isEqualTo("itemInfo should not be null");
  }

  @Test
  void openReadChannel_nullReadOptions_throwsNullPointerException() {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName(TEST_OBJECT).build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(0L).setContentGeneration(0L).build();

    NullPointerException e =
        assertThrows(NullPointerException.class, () -> gcsClient.openReadChannel(itemInfo, null));
    assertThat(e).hasMessageThat().isEqualTo("readOptions should not be null");
  }

  @Test
  void openReadChannel_itemInfoPointsToDirectory_throwsIllegalArgumentException() {
    GcsItemId directoryItemId = GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build();
    GcsItemInfo directoryItemInfo =
        GcsItemInfo.builder()
            .setItemId(directoryItemId)
            .setSize(0L)
            .setContentGeneration(-1L)
            .build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setUserProjectId(TEST_PROJECT).build();

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> gcsClient.openReadChannel(directoryItemInfo, readOptions));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo("Expected GCS object to be provided. But got: " + directoryItemId);
  }

  @Test
  void getUserAgent_noOptionalUserAgent() throws Exception {
    GcsClientImpl client =
        new GcsClientImpl(
            TEST_GCS_CLIENT_OPTIONS,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache());

    String userAgent = client.getUserAgent();

    assertThat(userAgent).isEqualTo("gcs-analytics-core/" + VersionHelper.VERSION);
  }

  @Test
  void getUserAgent_withOptionalUserAgent() throws Exception {
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setProjectId(TEST_PROJECT)
            .setUserAgent("custom-app/1.0")
            .build();
    GcsClientImpl client =
        new GcsClientImpl(options, executorServiceSupplier, telemetry, newBucketPropertiesCache());

    String userAgent = client.getUserAgent();

    assertThat(userAgent)
        .isEqualTo("gcs-analytics-core/" + VersionHelper.VERSION + " custom-app/1.0");
  }

  @Test
  void createStorage_withCredentials_usesProvidedCredentials() throws IOException {
    Credentials credentials = NoCredentials.getInstance();

    GcsClientImpl client =
        new GcsClientImpl(
            credentials,
            TEST_GCS_CLIENT_OPTIONS,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache());

    assertThat(client.storage.getOptions().getCredentials()).isEqualTo(credentials);
  }

  @ParameterizedTest
  @EnumSource(GcsClientOptions.Protocol.class)
  void createStorage_withoutRetryOverrides_usesLibraryDefaultRetrySettings(
      GcsClientOptions.Protocol protocol) throws IOException {
    GcsClientImpl client =
        new GcsClientImpl(
            NoCredentials.getInstance(),
            GcsClientOptions.builder().setProtocol(protocol).build(),
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache());

    assertThat(client.storage.getOptions().getRetrySettings())
        .isEqualTo(StorageOptions.getDefaultRetrySettings());
  }

  @ParameterizedTest
  @EnumSource(GcsClientOptions.Protocol.class)
  void createStorage_withRetryOverrides_appliesRetrySettings(GcsClientOptions.Protocol protocol)
      throws IOException {
    GcsRetryOptions retryOptions =
        GcsRetryOptions.builder()
            .setMaxAttempts(11)
            .setInitialRetryDelay(Duration.ofMillis(200))
            .setTotalTimeout(Duration.ofMinutes(1))
            .build();
    GcsClientOptions clientOptions =
        GcsClientOptions.builder().setProtocol(protocol).setGcsRetryOptions(retryOptions).build();

    GcsClientImpl client =
        new GcsClientImpl(
            NoCredentials.getInstance(),
            clientOptions,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache());

    assertThat(client.storage.getOptions().getRetrySettings())
        .isEqualTo(retryOptions.applyTo(StorageOptions.getDefaultRetrySettings()));
  }

  @Test
  void createStorage_withMaxDelayBelowDefaultInitialDelay_throwsIllegalArgumentException() {
    GcsClientOptions clientOptions =
        GcsClientOptions.builder()
            .setGcsRetryOptions(
                GcsRetryOptions.builder().setMaxRetryDelay(Duration.ofMillis(500)).build())
            .build();

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new GcsClientImpl(
                    NoCredentials.getInstance(),
                    clientOptions,
                    executorServiceSupplier,
                    telemetry,
                    newBucketPropertiesCache()));

    assertThat(e).hasMessageThat().contains("analytics-core.retry.max-delay-ms=500");
  }

  @Test
  void createStorage_withProxy_sendsRequestsThroughProxy() throws IOException {
    List<String> proxiedRequests = new CopyOnWriteArrayList<>();
    HttpServer proxy = startNotFoundServer(proxiedRequests);
    try {
      String serviceHost = "http://storage.example.invalid";
      GcsClientOptions clientOptions =
          GcsClientOptions.builder()
              .setProjectId("test-project")
              .setServiceHost(serviceHost)
              .build();
      GcsAuthOptions authOptions =
          GcsAuthOptions.builder()
              .setProxyAddress("localhost:" + proxy.getAddress().getPort())
              .build();
      GcsClientImpl client =
          new GcsClientImpl(
              NoCredentials.getInstance(),
              clientOptions,
              executorServiceSupplier,
              telemetry,
              newBucketPropertiesCache(),
              authOptions);

      client.storage.get(BlobId.of("test-bucket", "test-object"));

      assertThat(proxiedRequests)
          .containsExactly(
              "GET " + serviceHost + "/storage/v1/b/test-bucket/o/test-object?projection=full");
    } finally {
      proxy.stop(0);
    }
  }

  @Test
  void createStorage_httpProtocol_appliesConfiguredTimeouts() {
    GcsAuthOptions authOptions =
        GcsAuthOptions.builder()
            .setHttpConnectTimeout(Duration.ofSeconds(12))
            .setHttpReadTimeout(Duration.ofSeconds(34))
            .build();

    GcsClientImpl client =
        new GcsClientImpl(
            NoCredentials.getInstance(),
            TEST_GCS_CLIENT_OPTIONS,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache(),
            authOptions);

    HttpTransportOptions transportOptions =
        (HttpTransportOptions) client.storage.getOptions().getTransportOptions();
    assertThat(new int[] {transportOptions.getConnectTimeout(), transportOptions.getReadTimeout()})
        .asList()
        .containsExactly(12_000, 34_000)
        .inOrder();
  }

  @Test
  void createStorage_withoutProxy_keepsDefaultTransportFactory() {
    GcsClientImpl client =
        new GcsClientImpl(
            NoCredentials.getInstance(),
            TEST_GCS_CLIENT_OPTIONS,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache(),
            GcsAuthOptions.builder().build());

    HttpTransportOptions transportOptions =
        (HttpTransportOptions) client.storage.getOptions().getTransportOptions();
    assertThat(transportOptions.getHttpTransportFactory())
        .isInstanceOf(DefaultHttpTransportFactory.class);
  }

  @Test
  void createStorage_grpcProtocolWithProxy_createsGrpcClient() {
    GcsClientOptions grpcClientOptions =
        GcsClientOptions.builder()
            .setProjectId("test-project")
            .setProtocol(GcsClientOptions.Protocol.GRPC)
            .build();
    GcsAuthOptions authOptions =
        GcsAuthOptions.builder().setProxyAddress("http://proxy.example.com:8080").build();

    GcsClientImpl client =
        new GcsClientImpl(
            NoCredentials.getInstance(),
            grpcClientOptions,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache(),
            authOptions);

    assertThat(client.storage.getOptions()).isInstanceOf(GrpcStorageOptions.class);
  }

  @ParameterizedTest
  @CsvSource(
      value = {
        "configured.goog, environment.goog, configured.goog",
        "null, environment.goog, environment.goog",
        "null, ' environment.goog ', environment.goog",
        "null, '  ', null",
        "null, null, null",
      },
      nullValues = "null")
  void resolveUniverseDomain_prefersConfiguredValueThenEnvironment(
      String configured, String environment, String expected) {
    assertThat(GcsClientImpl.resolveUniverseDomain(Optional.ofNullable(configured), environment))
        .isEqualTo(Optional.ofNullable(expected));
  }

  @Test
  void createStorageControlClient_withUniverseDomain_setsUniverseDomain() throws IOException {
    GcsClientOptions clientOptions =
        GcsClientOptions.builder().setUniverseDomain("custom-universe.goog").build();
    GcsClientImpl client = createClientWithClientOptions(clientOptions);

    try (StorageControlClient storageControlClient =
        client.createStorageControlClient(Optional.of(NoCredentials.getInstance()))) {
      assertThat(storageControlClient.getSettings().getUniverseDomain())
          .isEqualTo("custom-universe.goog");
    }
  }

  @Test
  void createGrpcStorage_withNoCredentials_returnsGrpcBackedStorage() throws Exception {
    GcsClientImpl client =
        new GcsClientImpl(
            NoCredentials.getInstance(),
            TEST_GCS_CLIENT_OPTIONS,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache());
    try (Storage grpcStorage = client.createGrpcStorage(Optional.of(NoCredentials.getInstance()))) {
      assertThat(grpcStorage).isNotNull();
      assertThat(grpcStorage.getOptions()).isInstanceOf(GrpcStorageOptions.class);
    }
  }

  @Test
  void getBucketProperties_nullBucketName_throwsNullPointerException() {
    GcsClientImpl localGcsClient = createClientWithMockStorage(mock(Storage.class));
    NullPointerException e =
        assertThrows(NullPointerException.class, () -> localGcsClient.getBucketProperties(null));
    assertThat(e).hasMessageThat().isEqualTo("bucketName cannot be null");
  }

  @Test
  void getBucketProperties_hnsBucket_returnsTrue() throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl localGcsClient = createClientWithMockStorage(mockStorage);
    Bucket mockBucket = mockBucketWithHns(true);
    doReturn(mockBucket).when(mockStorage).get(eq(TEST_HNS_BUCKET), any(BucketGetOption.class));

    BucketProperties bucketProperties = localGcsClient.getBucketProperties(TEST_HNS_BUCKET);

    assertThat(bucketProperties.isHnsEnabled()).isTrue();
  }

  @Test
  void getBucketProperties_flatBucket_returnsDisabledHnsAndRapid() throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl localGcsClient = createClientWithMockStorage(mockStorage);
    Bucket mockBucket = mockBucketWithHns(false);
    when(mockBucket.getStorageClass()).thenReturn(StorageClass.STANDARD);
    doReturn(mockBucket).when(mockStorage).get(eq(TEST_FLAT_BUCKET), any(BucketGetOption.class));

    BucketProperties bucketProperties = localGcsClient.getBucketProperties(TEST_FLAT_BUCKET);

    assertThat(bucketProperties.isHnsEnabled()).isFalse();
    assertThat(bucketProperties.isRapid()).isFalse();
  }

  @Test
  void getBucketProperties_rapidBucket_returnsRapidEnabled() throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl localGcsClient = createClientWithMockStorage(mockStorage);
    Bucket mockBucket = mockBucketWithHns(true);
    when(mockBucket.getStorageClass()).thenReturn(StorageClass.valueOf(RAPID_STORAGE_CLASS));
    doReturn(mockBucket).when(mockStorage).get(eq(TEST_BUCKET), any(BucketGetOption.class));

    BucketProperties bucketProperties = localGcsClient.getBucketProperties(TEST_BUCKET);

    assertThat(bucketProperties.isHnsEnabled()).isTrue();
    assertThat(bucketProperties.isRapid()).isTrue();
  }

  @Test
  void getBucketProperties_missingHnsProperty_returnsFalse() throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl localGcsClient = createClientWithMockStorage(mockStorage);
    Bucket mockBucket = mockBucketWithHns(null);
    doReturn(mockBucket).when(mockStorage).get(eq(TEST_BUCKET), any(BucketGetOption.class));

    BucketProperties bucketProperties = localGcsClient.getBucketProperties(TEST_BUCKET);

    assertThat(bucketProperties.isHnsEnabled()).isFalse();
  }

  @Test
  void getBucketProperties_bucketNotFound_throwsFileNotFoundException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl localGcsClient = createClientWithMockStorage(mockStorage);
    doReturn(null).when(mockStorage).get(eq(TEST_NON_EXISTENT_BUCKET), any(BucketGetOption.class));

    FileNotFoundException exception =
        assertThrows(
            FileNotFoundException.class,
            () -> localGcsClient.getBucketProperties(TEST_NON_EXISTENT_BUCKET));

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("Bucket not found: " + TEST_NON_EXISTENT_BUCKET);
    assertThat(exception.getCause()).isInstanceOf(StorageException.class);
    assertThat(((StorageException) exception.getCause()).getCode()).isEqualTo(404);
  }

  @Test
  void getBucketProperties_forbiddenAccess_returnsDisabledHnsAndRapid() throws Exception {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl localGcsClient = createClientWithMockStorage(mockStorage);
    doThrow(new StorageException(403, "Forbidden"))
        .when(mockStorage)
        .get(eq(TEST_FORBIDDEN_BUCKET), any(BucketGetOption.class));

    BucketProperties properties = localGcsClient.getBucketProperties(TEST_FORBIDDEN_BUCKET);

    assertThat(properties.isHnsEnabled()).isFalse();
    assertThat(properties.isRapid()).isFalse();
  }

  @Test
  void getBucketProperties_unauthorizedAccess_returnsDisabledHnsAndRapid() throws Exception {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl localGcsClient = createClientWithMockStorage(mockStorage);
    doThrow(new StorageException(401, "Unauthorized"))
        .when(mockStorage)
        .get(eq(TEST_FORBIDDEN_BUCKET), any(BucketGetOption.class));

    BucketProperties properties = localGcsClient.getBucketProperties(TEST_FORBIDDEN_BUCKET);

    assertThat(properties.isHnsEnabled()).isFalse();
    assertThat(properties.isRapid()).isFalse();
  }

  @Test
  void getBucketProperties_storageThrows404_throwsFileNotFoundException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl localGcsClient = createClientWithMockStorage(mockStorage);
    StorageException notFound = new StorageException(404, "Not Found");
    doThrow(notFound)
        .when(mockStorage)
        .get(eq(TEST_NON_EXISTENT_BUCKET), any(BucketGetOption.class));

    FileNotFoundException exception =
        assertThrows(
            FileNotFoundException.class,
            () -> localGcsClient.getBucketProperties(TEST_NON_EXISTENT_BUCKET));

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("Bucket not found: " + TEST_NON_EXISTENT_BUCKET);
    assertThat(exception).hasCauseThat().isSameInstanceAs(notFound);
  }

  @Test
  void getBucketProperties_storageThrows500_throwsIOException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl localGcsClient = createClientWithMockStorage(mockStorage);
    doThrow(new StorageException(500, "Internal Error"))
        .when(mockStorage)
        .get(eq(TEST_ERROR_BUCKET), any(BucketGetOption.class));

    IOException e =
        assertThrows(
            IOException.class, () -> localGcsClient.getBucketProperties(TEST_ERROR_BUCKET));

    assertThat(e).hasMessageThat().contains("Unable to access bucket: " + TEST_ERROR_BUCKET);
  }

  private GcsClientImpl createClientWithMockStorage(Storage mockStorage) {
    return createClientWithMockStorage(mockStorage, TEST_GCS_CLIENT_OPTIONS);
  }

  private static GcsClientOptions bidiClientOptions() {
    return GcsClientOptions.builder()
        .setProjectId(TEST_PROJECT)
        .setProtocol(GcsClientOptions.Protocol.BIDI)
        .build();
  }

  private static AnalyticsCache<String, BucketProperties> newBucketPropertiesCache() {
    return new AnalyticsCacheManager(GcsCacheOptions.builder().build()).getBucketPropertiesCache();
  }

  private GcsClientImpl createClientWithMockStorage(
      Storage mockStorage, GcsClientOptions clientOptions) {
    if (mockingDetails(mockStorage).isMock()
        && mockingDetails(mockStorage).getStubbings().isEmpty()) {
      doReturn(mockBucketWithHns(false))
          .when(mockStorage)
          .get(eq(TEST_BUCKET_NAME), any(BucketGetOption[].class));
    }
    return new GcsClientImpl(
        clientOptions, executorServiceSupplier, telemetry, newBucketPropertiesCache()) {
      @Override
      protected Storage createStorage(Optional<Credentials> credentials) {
        return mockStorage;
      }

      @Override
      protected Storage createGrpcStorage(Optional<Credentials> credentials) {
        return mockStorage;
      }
    };
  }

  private Bucket mockBucketWithHns(Boolean hnsEnabled) {
    Bucket mockBucket = mock(Bucket.class);
    if (hnsEnabled != null) {
      HierarchicalNamespace hns = mock(HierarchicalNamespace.class);
      when(hns.getEnabled()).thenReturn(hnsEnabled);
      when(mockBucket.getHierarchicalNamespace()).thenReturn(hns);
    } else {
      when(mockBucket.getHierarchicalNamespace()).thenReturn(null);
    }
    return mockBucket;
  }

  @Test
  void create_withLocalStorage_writesSuccessfully() throws Exception {
    GcsClientImpl client = createClientWithMockStorage(storage);
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_WRITE_OBJECT).build();
    BlobInfo blobInfo = BlobInfo.newBuilder(BlobId.of(TEST_BUCKET, TEST_WRITE_OBJECT)).build();
    byte[] data = "hello write world".getBytes(StandardCharsets.UTF_8);

    try (WritableByteChannel channel = client.createWriteChannel(itemId, DEFAULT_WRITE_OPTIONS)) {
      int bytesWritten = channel.write(ByteBuffer.wrap(data));
      assertThat(bytesWritten).isEqualTo(data.length);
    }

    assertThat(new String(storage.readAllBytes(blobInfo.getBlobId()), StandardCharsets.UTF_8))
        .isEqualTo("hello write world");
  }

  @Test
  void create_whenAccessDenied_throwsAccessDeniedException() throws Exception {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    StorageException e403 = new StorageException(403, "Forbidden");
    when(mockStorage.blobWriteSession(eq(TEST_BLOB_INFO), any(Storage.BlobWriteOption[].class)))
        .thenThrow(e403);

    assertThrows(
        AccessDeniedException.class,
        () -> clientWithMock.createWriteChannel(TEST_ITEM_ID, DEFAULT_WRITE_OPTIONS));
  }

  @Test
  void create_whenFileExists_throwsIOException() throws Exception {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    StorageException e409 = new StorageException(409, "Conflict");
    when(mockStorage.blobWriteSession(eq(TEST_BLOB_INFO), any(Storage.BlobWriteOption[].class)))
        .thenThrow(e409);

    assertThrows(
        IOException.class,
        () -> clientWithMock.createWriteChannel(TEST_ITEM_ID, DEFAULT_WRITE_OPTIONS));
  }

  @Test
  void create_whenPreconditionFailedAndNoOverwrite_throwsFileAlreadyExistsException()
      throws Exception {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsWriteOptions writeOptions = GcsWriteOptions.builder().setOverwriteExisting(false).build();
    StorageException e412 = new StorageException(412, "Precondition Failed");
    when(mockStorage.blobWriteSession(eq(TEST_BLOB_INFO), any(Storage.BlobWriteOption[].class)))
        .thenThrow(e412);

    FileAlreadyExistsException exception =
        assertThrows(
            FileAlreadyExistsException.class,
            () -> clientWithMock.createWriteChannel(TEST_ITEM_ID, writeOptions));

    assertThat(exception).hasCauseThat().isSameInstanceAs(e412);
  }

  @Test
  void create_whenGenerationMismatch_throwsIOException() throws Exception {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId itemIdWithGen =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(12345L)
            .build();
    BlobInfo blobInfoWithGen =
        BlobInfo.newBuilder(BlobId.of(TEST_BUCKET, TEST_OBJECT, 12345L))
            .setContentType("application/octet-stream")
            .build();
    StorageException e412 = new StorageException(412, "Precondition Failed");
    when(mockStorage.blobWriteSession(eq(blobInfoWithGen), any(Storage.BlobWriteOption[].class)))
        .thenThrow(e412);

    IOException exception =
        assertThrows(
            IOException.class,
            () -> clientWithMock.createWriteChannel(itemIdWithGen, DEFAULT_WRITE_OPTIONS));

    assertThat(exception).hasMessageThat().contains("Generation mismatch for object");
    assertThat(exception).hasCauseThat().isSameInstanceAs(e412);
  }

  @Test
  void create_whenBucketOrObjectNotFound_throwsFileNotFoundException() throws Exception {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName(TEST_NON_EXISTENT_BUCKET)
            .setObjectName(TEST_NON_EXISTENT_OBJECT)
            .build();
    BlobInfo blobInfo =
        BlobInfo.newBuilder(BlobId.of(TEST_NON_EXISTENT_BUCKET, TEST_NON_EXISTENT_OBJECT))
            .setContentType("application/octet-stream")
            .build();
    StorageException e404 = new StorageException(404, "Not Found");
    when(mockStorage.blobWriteSession(eq(blobInfo), any(Storage.BlobWriteOption[].class)))
        .thenThrow(e404);

    FileNotFoundException exception =
        assertThrows(
            FileNotFoundException.class,
            () -> clientWithMock.createWriteChannel(itemId, DEFAULT_WRITE_OPTIONS));

    assertThat(exception).hasCauseThat().isSameInstanceAs(e404);
  }

  @Test
  void create_whenStorageExceptionOccurs_throwsIOException() throws Exception {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    StorageException e500 = new StorageException(500, "Internal Server Error");
    when(mockStorage.blobWriteSession(eq(TEST_BLOB_INFO), any(Storage.BlobWriteOption[].class)))
        .thenThrow(e500);

    IOException thrown =
        assertThrows(
            IOException.class,
            () -> clientWithMock.createWriteChannel(TEST_ITEM_ID, DEFAULT_WRITE_OPTIONS));

    assertThat(thrown).hasMessageThat().contains("Error during initialization to GCS");
  }

  @Test
  void create_whenOpenThrowsIOExceptionWrappingStorageException_translatesStorageException()
      throws Exception {
    Storage mockStorage = mock(Storage.class);
    BlobWriteSession mockSession = mockBlobWriteSession(mockStorage);
    StorageException nestedStorageException = new StorageException(404, "Not Found");
    IOException wrappingException = new IOException(nestedStorageException);
    when(mockSession.open()).thenThrow(wrappingException);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    IOException exception =
        assertThrows(
            IOException.class, () -> clientWithMock.createWriteChannel(TEST_ITEM_ID, null));

    assertThat(exception).isInstanceOf(FileNotFoundException.class);
    assertThat(exception).hasCauseThat().isSameInstanceAs(nestedStorageException);
  }

  @Test
  void create_nullWriteOptions_usesDefaultWriteOptions() throws Exception {
    Storage mockStorage = mock(Storage.class);
    BlobWriteSession mockSession = mockBlobWriteSession(mockStorage);
    WritableByteChannel mockChannel = mock(WritableByteChannel.class);
    when(mockSession.open()).thenReturn(mockChannel);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    WritableByteChannel returnedChannel = clientWithMock.createWriteChannel(TEST_ITEM_ID, null);

    assertThat(returnedChannel).isInstanceOf(GcsWriteChannel.class);
    ByteBuffer buffer = ByteBuffer.wrap(new byte[] {1, 2, 3});
    when(mockChannel.isOpen()).thenReturn(true);
    returnedChannel.write(buffer);
    verify(mockChannel).write(buffer);
  }

  @Test
  void create_withMetadata_base64EncodesMetadata() throws Exception {
    Storage mockStorage = mock(Storage.class);
    BlobWriteSession mockSession = mockBlobWriteSession(mockStorage);
    when(mockSession.open()).thenReturn(mock(WritableByteChannel.class));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    Map<String, byte[]> customMetadata = new HashMap<>();
    customMetadata.put("key1", "value1".getBytes(StandardCharsets.UTF_8));
    customMetadata.put("key2", new byte[] {0, 1, 2, 3});

    GcsWriteOptions options =
        GcsWriteOptions.builder()
            .setMetadata(customMetadata)
            .setContentType("text/plain")
            .setContentEncoding("gzip")
            .build();
    ArgumentCaptor<BlobInfo> blobInfoCaptor = ArgumentCaptor.forClass(BlobInfo.class);

    clientWithMock.createWriteChannel(TEST_ITEM_ID, options);

    verify(mockStorage).blobWriteSession(blobInfoCaptor.capture(), any());
    BlobInfo capturedBlobInfo = blobInfoCaptor.getValue();
    assertThat(capturedBlobInfo.getMetadata()).containsEntry("key1", "dmFsdWUx");
    assertThat(capturedBlobInfo.getMetadata()).containsEntry("key2", "AAECAw==");
    assertThat(capturedBlobInfo.getContentType()).isEqualTo("text/plain");
    assertThat(capturedBlobInfo.getContentEncoding()).isEqualTo("gzip");
  }

  @Test
  void create_rootItemId_throwsIllegalArgumentException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> clientWithMock.createWriteChannel(GcsItemId.ROOT, DEFAULT_WRITE_OPTIONS));

    assertThat(e).hasMessageThat().contains("Bucket name must not be empty");
    verifyNoInteractions(mockStorage);
  }

  @Test
  void create_emptyBucketName_throwsIllegalArgumentException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId itemIdWithEmptyBucket =
        GcsItemId.builder().setBucketName("").setObjectName(TEST_OBJECT).build();

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> clientWithMock.createWriteChannel(itemIdWithEmptyBucket, DEFAULT_WRITE_OPTIONS));

    assertThat(e).hasMessageThat().contains("Bucket name must not be empty");
    verifyNoInteractions(mockStorage);
  }

  @Test
  void create_emptyObjectName_throwsIllegalArgumentException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId itemIdWithEmptyObject =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("").build();

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> clientWithMock.createWriteChannel(itemIdWithEmptyObject, DEFAULT_WRITE_OPTIONS));

    assertThat(e).hasMessageThat().contains("Object name must be present");
    verifyNoInteractions(mockStorage);
  }

  @Test
  void create_withoutObjectName_throwsIllegalArgumentException() {
    GcsClientImpl client =
        new GcsClientImpl(
            TEST_GCS_CLIENT_OPTIONS,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache());
    GcsItemId itemIdWithoutName = GcsItemId.builder().setBucketName(TEST_BUCKET).build();

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> client.createWriteChannel(itemIdWithoutName, DEFAULT_WRITE_OPTIONS));
    assertThat(e).hasMessageThat().contains("Object name must be present");
  }

  @Test
  void create_allWriteOptionsEnabled_generatesCorrectBlobWriteOptions() throws Exception {
    Storage mockStorage = mock(Storage.class);
    BlobWriteSession mockSession = mockBlobWriteSession(mockStorage);
    when(mockSession.open()).thenReturn(mock(WritableByteChannel.class));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsWriteOptions allOptions =
        GcsWriteOptions.builder()
            .setChecksumValidationEnabled(true)
            .setDisableGzipContent(true)
            .setOverwriteExisting(false)
            .setKmsKeyName("kms-key")
            .setEncryptionKey("MDEyMzQ1Njc4OUFCQ0RFRkdISUpLTE1OT1BRUlNUVVU=")
            .setUserProject("user-project")
            .build();

    clientWithMock.createWriteChannel(TEST_ITEM_ID, allOptions);

    String capturedOptionsString = captureBlobWriteOptions(mockStorage, TEST_BLOB_INFO);
    assertThat(capturedOptionsString).contains("Crc32cMatchExtractor");
    assertThat(capturedOptionsString).contains("IF_GENERATION_MATCH");
    assertThat(capturedOptionsString).contains("KMS_KEY_NAME");
    assertThat(capturedOptionsString).contains("CUSTOMER_SUPPLIED_KEY");
  }

  @Test
  void create_withDisableGzipContentFalse_doesNotAddDisableGzipOption() throws Exception {
    Storage mockStorage = mock(Storage.class);
    BlobWriteSession mockSession = mockBlobWriteSession(mockStorage);
    when(mockSession.open()).thenReturn(mock(WritableByteChannel.class));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsWriteOptions writeOptions = GcsWriteOptions.builder().setDisableGzipContent(false).build();

    clientWithMock.createWriteChannel(TEST_ITEM_ID, writeOptions);

    String capturedOptionsString = captureBlobWriteOptions(mockStorage, TEST_BLOB_INFO);
    assertThat(capturedOptionsString).doesNotContain("disableGzipContent");
  }

  @Test
  void create_withGenerationId_generatesGenerationMatchOption() throws Exception {
    Storage mockStorage = mock(Storage.class);
    BlobWriteSession mockSession = mockBlobWriteSession(mockStorage);
    when(mockSession.open()).thenReturn(mock(WritableByteChannel.class));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId itemIdWithGen =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(12345L)
            .build();
    BlobInfo blobInfoWithGen =
        BlobInfo.newBuilder(BlobId.of(TEST_BUCKET, TEST_OBJECT, 12345L))
            .setContentType("application/octet-stream")
            .build();

    clientWithMock.createWriteChannel(itemIdWithGen, DEFAULT_WRITE_OPTIONS);

    String capturedOptionsString = captureBlobWriteOptions(mockStorage, blobInfoWithGen);
    assertThat(capturedOptionsString)
        .contains("GenerationMatch{key=IF_GENERATION_MATCH, val=12345}");
  }

  @ParameterizedTest
  @EnumSource(GcsClientOptions.PartFileCleanupType.class)
  void createStorage_withParallelCompositeUpload_setsPcuSessionConfig(
      GcsClientOptions.PartFileCleanupType cleanupType) throws Exception {
    GcsClientOptions clientOptions =
        GcsClientOptions.builder()
            .setUploadType(GcsClientOptions.UploadType.PARALLEL_COMPOSITE_UPLOAD)
            .setPcuBufferCount(5)
            .setPcuBufferCapacity(128 * MB)
            .setPcuPartFileCleanupType(cleanupType)
            .setPcuPartFileNamePrefix("custom-prefix-")
            .build();

    assertPcuSessionConfig(clientOptions);
  }

  @Test
  void createStorage_withWriteToDiskThenUpload_setsBufferToDiskSessionConfig() throws Exception {
    GcsClientOptions clientOptions =
        GcsClientOptions.builder()
            .setUploadType(GcsClientOptions.UploadType.WRITE_TO_DISK_THEN_UPLOAD)
            .setTemporaryPaths(ImmutableList.of("/tmp/path1"))
            .build();

    GcsClientImpl client = createClientWithClientOptions(clientOptions);

    assertThat(getBlobWriteSessionConfig(client.storage.getOptions()))
        .isInstanceOf(BufferToDiskThenUpload.class);
  }

  @Test
  void createStorage_whenBufferToTempDirThrowsIOException_throwsUncheckedIOException() {
    GcsClientOptions clientOptions =
        GcsClientOptions.builder()
            .setUploadType(GcsClientOptions.UploadType.WRITE_TO_DISK_THEN_UPLOAD)
            .build();

    try (MockedStatic<BlobWriteSessionConfigs> mocked = mockStatic(BlobWriteSessionConfigs.class)) {
      mocked
          .when(BlobWriteSessionConfigs::bufferToTempDirThenUpload)
          .thenThrow(new IOException("mock error"));
      UncheckedIOException e =
          assertThrows(
              UncheckedIOException.class, () -> createClientWithClientOptions(clientOptions));
      assertThat(e).hasMessageThat().contains("Failed while initializing configs");
    }
  }

  @Test
  void createStorage_withJournalingOnHttp_throwsUnsupportedOperationException() {
    GcsClientOptions clientOptions =
        GcsClientOptions.builder()
            .setUploadType(GcsClientOptions.UploadType.JOURNALING)
            .setTemporaryPaths(ImmutableList.of("/tmp/path1"))
            .build();

    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class,
            () -> createClientWithClientOptions(clientOptions));

    assertThat(e).hasMessageThat().contains("JOURNALING upload type is not supported");
  }

  @Test
  void getGcsItemInfo_storageThrows500_throwsIOException() throws Exception {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    when(mockStorage.get(any(BlobId.class), any(Storage.BlobGetOption[].class)))
        .thenThrow(new StorageException(500, "Internal Server Error"));

    IOException e = assertThrows(IOException.class, () -> clientWithMock.getGcsItemInfo(itemId));

    assertThat(e).hasMessageThat().contains("Error during metadata lookup");
  }

  @Test
  void getGcsItemInfo_storageThrows404_throwsFileNotFoundException() throws Exception {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("non-existent-bucket").setObjectName(TEST_OBJECT).build();
    when(mockStorage.get(any(BlobId.class), any(Storage.BlobGetOption[].class)))
        .thenThrow(new StorageException(404, "Not Found"));

    FileNotFoundException e =
        assertThrows(FileNotFoundException.class, () -> clientWithMock.getGcsItemInfo(itemId));

    assertThat(((StorageException) e.getCause()).getCode()).isEqualTo(404);
  }

  @Test
  void getGcsItemInfo_storageThrows403_throwsAccessDeniedException() throws Exception {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    when(mockStorage.get(any(BlobId.class), any(Storage.BlobGetOption[].class)))
        .thenThrow(new StorageException(403, "Forbidden"));

    AccessDeniedException e =
        assertThrows(AccessDeniedException.class, () -> clientWithMock.getGcsItemInfo(itemId));

    assertThat(e).hasMessageThat().contains("Access denied to object during metadata lookup");
  }

  @Test
  void create_whenOpenThrowsIOException_propagatesIOException() throws Exception {
    Storage mockStorage = mock(Storage.class);
    BlobWriteSession mockSession = mockBlobWriteSession(mockStorage);
    IOException ioException = new IOException("Open failed");
    when(mockSession.open()).thenThrow(ioException);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    IOException thrown =
        assertThrows(
            IOException.class,
            () -> clientWithMock.createWriteChannel(TEST_ITEM_ID, DEFAULT_WRITE_OPTIONS));

    assertThat(thrown).isSameInstanceAs(ioException);
  }

  @Test
  void createStorage_withWriteToDiskAndNoTempPaths_setsBufferToTempDirSessionConfig()
      throws Exception {
    GcsClientOptions clientOptions =
        GcsClientOptions.builder()
            .setUploadType(GcsClientOptions.UploadType.WRITE_TO_DISK_THEN_UPLOAD)
            .setTemporaryPaths(ImmutableList.of()) // Empty paths
            .build();

    GcsClientImpl client = createClientWithClientOptions(clientOptions);

    assertThat(getBlobWriteSessionConfig(client.storage.getOptions()))
        .isInstanceOf(BufferToDiskThenUpload.class);
  }

  @Test
  void createStorage_withUniverseDomain_setsUniverseDomainOnStorageOptions() {
    GcsClientOptions clientOptions =
        GcsClientOptions.builder().setUniverseDomain("custom-universe.goog").build();

    GcsClientImpl client = createClientWithClientOptions(clientOptions);

    assertThat(client.storage.getOptions().getUniverseDomain()).isEqualTo("custom-universe.goog");
  }

  @Test
  void createStorage_withChunkUpload_setsDefaultSessionConfig() throws Exception {
    int customChunkSize = 2 * MB;
    GcsClientOptions clientOptions =
        GcsClientOptions.builder()
            .setUploadType(GcsClientOptions.UploadType.CHUNK_UPLOAD)
            .setUploadChunkSize(customChunkSize)
            .build();

    GcsClientImpl client = createClientWithClientOptions(clientOptions);

    BlobWriteSessionConfig config = getBlobWriteSessionConfig(client.storage.getOptions());
    assertThat(config).isInstanceOf(DefaultBlobWriteSessionConfig.class);
    assertThat(((DefaultBlobWriteSessionConfig) config).getChunkSize()).isEqualTo(customChunkSize);
  }

  @Test
  void create_whenPreconditionFailedAndNullWriteOptions_throwsIOException() throws Exception {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    StorageException e412 = new StorageException(412, "Precondition Failed");
    when(mockStorage.blobWriteSession(eq(TEST_BLOB_INFO), any(Storage.BlobWriteOption[].class)))
        .thenThrow(e412);

    IOException exception =
        assertThrows(
            IOException.class, () -> clientWithMock.createWriteChannel(TEST_ITEM_ID, null));

    assertThat(exception).hasCauseThat().isSameInstanceAs(e412);
  }

  @Test
  void create_whenPreconditionFailedAndDefaultOverwrite_throwsIOException() throws Exception {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsWriteOptions writeOptions = GcsWriteOptions.builder().setOverwriteExisting(true).build();
    StorageException e412 = new StorageException(412, "Precondition Failed");
    when(mockStorage.blobWriteSession(eq(TEST_BLOB_INFO), any(Storage.BlobWriteOption[].class)))
        .thenThrow(e412);

    IOException exception =
        assertThrows(
            IOException.class, () -> clientWithMock.createWriteChannel(TEST_ITEM_ID, writeOptions));

    assertThat(exception).hasCauseThat().isSameInstanceAs(e412);
  }

  @Test
  void create_whenRuntimeExceptionOccurs_directlyPropagates() throws Exception {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    RuntimeException runtimeException = new NullPointerException("mock null pointer exception");
    when(mockStorage.blobWriteSession(eq(TEST_BLOB_INFO), any(Storage.BlobWriteOption[].class)))
        .thenThrow(runtimeException);

    RuntimeException exception =
        assertThrows(
            RuntimeException.class,
            () -> clientWithMock.createWriteChannel(TEST_ITEM_ID, DEFAULT_WRITE_OPTIONS));

    assertThat(exception).isSameInstanceAs(runtimeException);
  }

  private BlobWriteSessionConfig getBlobWriteSessionConfig(StorageOptions options) {
    Class<?> clazz = options.getClass();
    while (clazz != null) {
      try {
        Field field = clazz.getDeclaredField(BLOB_WRITE_SESSION_CONFIG_FIELD);
        field.setAccessible(true);
        return (BlobWriteSessionConfig) field.get(options);
      } catch (NoSuchFieldException e) {
        clazz = clazz.getSuperclass();
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }
    throw new RuntimeException(
        new NoSuchFieldException(
            "Field " + BLOB_WRITE_SESSION_CONFIG_FIELD + " not found in options hierarchy"));
  }

  private void assertPcuSessionConfig(GcsClientOptions clientOptions) throws Exception {
    GcsClientImpl client = createClientWithClientOptions(clientOptions);

    assertThat(getBlobWriteSessionConfig(client.storage.getOptions()))
        .isInstanceOf(ParallelCompositeUploadBlobWriteSessionConfig.class);
  }

  private GcsClientImpl createClientWithClientOptions(GcsClientOptions clientOptions) {
    return new GcsClientImpl(
        clientOptions, executorServiceSupplier, telemetry, newBucketPropertiesCache());
  }

  /** Starts a local HTTP server that records each request line and answers 404 Not Found. */
  private static HttpServer startNotFoundServer(List<String> requests) throws IOException {
    return startNotFoundServer(
        exchange -> requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI()));
  }

  /** Starts a local HTTP server that passes each request to {@code recorder} and answers 404. */
  private static HttpServer startNotFoundServer(Consumer<HttpExchange> recorder)
      throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          recorder.accept(exchange);
          byte[] body = "{\"error\":{\"code\":404,\"message\":\"Not Found\"}}".getBytes(UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(404, body.length);
          try (OutputStream responseBody = exchange.getResponseBody()) {
            responseBody.write(body);
          }
        });
    server.start();
    return server;
  }

  private BlobWriteSession mockBlobWriteSession(Storage mockStorage) {
    BlobWriteSession mockSession = mock(BlobWriteSession.class);
    when(mockStorage.blobWriteSession(any(BlobInfo.class), any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockSession);
    return mockSession;
  }

  private String captureBlobWriteOptions(Storage mockStorage, BlobInfo blobInfo) {
    ArgumentCaptor<Storage.BlobWriteOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.BlobWriteOption[].class);
    verify(mockStorage).blobWriteSession(eq(blobInfo), optionsCaptor.capture());
    return Arrays.toString(optionsCaptor.getValue());
  }

  @Test
  void createStorage_bidiDisabled_usesHttpTransport() throws IOException {
    GcsClientImpl client =
        new GcsClientImpl(
            NoCredentials.getInstance(),
            TEST_GCS_CLIENT_OPTIONS,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache());
    assertThat(client.storage.getOptions()).isInstanceOf(HttpStorageOptions.class);
  }

  @Test
  void createStorage_grpcProtocol_usesGrpcTransport() throws IOException {
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setProjectId(TEST_PROJECT)
            .setProtocol(GcsClientOptions.Protocol.GRPC)
            .build();

    GcsClientImpl client =
        new GcsClientImpl(
            NoCredentials.getInstance(),
            options,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache());

    assertThat(client.storage.getOptions()).isInstanceOf(GrpcStorageOptions.class);
  }

  @Test
  void createStorage_bidiProtocolWithBidiWrite_usesGrpcTransport() throws IOException {
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setProjectId(TEST_PROJECT)
            .setProtocol(GcsClientOptions.Protocol.BIDI)
            .setGcsWriteOptions(GcsWriteOptions.builder().setBidiWriteEnabled(true).build())
            .build();

    GcsClientImpl client =
        new GcsClientImpl(
            NoCredentials.getInstance(),
            options,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache());

    assertThat(client.storage.getOptions()).isInstanceOf(GrpcStorageOptions.class);
  }

  @Test
  void openReadChannel_bidiProtocol_returnsGcsBidiReadChannel() throws IOException {
    GcsReadOptions readOptions = GcsReadOptions.builder().setUserProjectId(TEST_PROJECT).build();
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName(TEST_OBJECT_NAME).build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(100L).setContentGeneration(0L).build();
    Storage mockStorage = mock(Storage.class);
    ApiFuture<BlobReadSession> mockSessionFuture = mock(ApiFuture.class);
    when(mockStorage.blobReadSession(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockSessionFuture);
    GcsClient bidiClient = createClientWithMockStorage(mockStorage, bidiClientOptions());

    VectoredSeekableByteChannel channel = bidiClient.openReadChannel(itemInfo, readOptions);

    assertThat(channel).isInstanceOf(GcsBidiReadChannel.class);
    verify(mockStorage)
        .blobReadSession(
            BlobId.of(TEST_BUCKET_NAME, TEST_OBJECT_NAME),
            Storage.BlobSourceOption.userProject(TEST_PROJECT));
  }

  @Test
  void openReadChannel_itemId_bidiProtocol_returnsGcsBidiReadChannel() throws IOException {
    GcsReadOptions readOptions = GcsReadOptions.builder().setUserProjectId(TEST_PROJECT).build();
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName(TEST_OBJECT_NAME).build();
    Storage mockStorage = mock(Storage.class);
    ApiFuture<BlobReadSession> mockSessionFuture = mock(ApiFuture.class);
    when(mockStorage.blobReadSession(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockSessionFuture);
    GcsClient bidiClient = createClientWithMockStorage(mockStorage, bidiClientOptions());

    VectoredSeekableByteChannel channel = bidiClient.openReadChannel(itemId, readOptions);

    assertThat(channel).isInstanceOf(GcsBidiReadChannel.class);
    verify(mockStorage)
        .blobReadSession(
            BlobId.of(TEST_BUCKET_NAME, TEST_OBJECT_NAME),
            Storage.BlobSourceOption.userProject(TEST_PROJECT));
  }

  @Test
  void openReadChannel_grpcProtocol_returnsStandardGcsReadChannel() throws IOException {
    GcsReadOptions readOptions = GcsReadOptions.builder().setUserProjectId(TEST_PROJECT).build();
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName(TEST_OBJECT_NAME).build();
    GcsClientOptions clientOptions =
        GcsClientOptions.builder()
            .setProjectId(TEST_PROJECT)
            .setProtocol(GcsClientOptions.Protocol.GRPC)
            .build();
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.reader(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenReturn(mock(ReadChannel.class));
    GcsClient client = createClientWithMockStorage(mockStorage, clientOptions);

    VectoredSeekableByteChannel channel = client.openReadChannel(itemId, readOptions);

    assertThat(channel).isNotInstanceOf(GcsBidiReadChannel.class);
  }

  @Test
  void getGcsItemInfo_nullItemId_throwsNullPointerException() {
    NullPointerException e =
        assertThrows(NullPointerException.class, () -> gcsClient.getGcsItemInfo(null));

    assertThat(e).hasMessageThat().contains("Item ID must not be null");
  }

  @Test
  void getBucketInfo_nullItemId_throwsNullPointerException() {
    NullPointerException e =
        assertThrows(NullPointerException.class, () -> gcsClient.getBucketInfo(null));

    assertThat(e).hasMessageThat().contains("Item ID must not be null");
  }

  @Test
  void getBucketInfo_notBucketItemId_throwsIllegalArgumentException() {
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> gcsClient.getBucketInfo(TEST_ITEM_ID));

    assertThat(e).hasMessageThat().contains("Expected a bucket itemId");
  }

  @Test
  void getBucketInfo_storageReturnsNull_throwsFileNotFoundException() {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_NON_EXISTENT_BUCKET).build();
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(eq(TEST_NON_EXISTENT_BUCKET), any(Storage.BucketGetOption[].class)))
        .thenReturn(null);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    FileNotFoundException e =
        assertThrows(FileNotFoundException.class, () -> clientWithMock.getBucketInfo(bucketId));

    assertFileNotFoundException(e, bucketId);
  }

  @Test
  void getBucketInfo_bucketExists_returnsBucketInfo() throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    Bucket mockBucket = createMockBucket(TEST_BUCKET);
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(eq(TEST_BUCKET), any(Storage.BucketGetOption[].class)))
        .thenReturn(mockBucket);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    GcsItemInfo itemInfo = clientWithMock.getBucketInfo(bucketId);

    assertThat(itemInfo.getItemId()).isEqualTo(bucketId);
    assertThat(itemInfo.getItemType()).isEqualTo(GcsItemInfo.ItemType.BUCKET);
    assertThat(itemInfo.getSize()).isEqualTo(0L);
    assertThat(itemInfo.getLocation()).hasValue(TEST_LOCATION);
    assertThat(itemInfo.getStorageClass()).hasValue(StorageClass.STANDARD.toString());
    assertThat(itemInfo.getMetaGeneration()).isEqualTo(2L);
    assertThat(itemInfo.getCreationTime())
        .isEqualTo(OffsetDateTime.parse("2026-08-01T10:00:00Z").toInstant().toEpochMilli());
    assertThat(itemInfo.getModificationTime())
        .isEqualTo(OffsetDateTime.parse("2026-08-02T10:00:00Z").toInstant().toEpochMilli());
  }

  @Test
  void getBucketInfo_storageThrows404_throwsFileNotFoundException() {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(eq(TEST_BUCKET), any(Storage.BucketGetOption[].class)))
        .thenThrow(new StorageException(404, "Not Found"));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    FileNotFoundException e =
        assertThrows(FileNotFoundException.class, () -> clientWithMock.getBucketInfo(bucketId));

    assertFileNotFoundException(e, bucketId);
  }

  @Test
  void getBucketInfo_storageThrows500_throwsIOException() {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(eq(TEST_BUCKET), any(Storage.BucketGetOption[].class)))
        .thenThrow(new StorageException(500, "Internal Error"));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    IOException e = assertThrows(IOException.class, () -> clientWithMock.getBucketInfo(bucketId));

    assertThat(e).hasMessageThat().contains("Unable to access bucket: " + TEST_BUCKET);
  }

  @Test
  void getBucketInfo_storageThrows403_throwsAccessDeniedException() {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(eq(TEST_BUCKET), any(Storage.BucketGetOption[].class)))
        .thenThrow(new StorageException(403, "Forbidden"));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    assertThrows(AccessDeniedException.class, () -> clientWithMock.getBucketInfo(bucketId));
  }

  @Test
  void getBucketInfo_storageThrows401_throwsAccessDeniedException() {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(eq(TEST_BUCKET), any(Storage.BucketGetOption[].class)))
        .thenThrow(new StorageException(401, "Unauthorized"));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    assertThrows(AccessDeniedException.class, () -> clientWithMock.getBucketInfo(bucketId));
  }

  @Test
  void getFolderInfo_nullItemId_throwsNullPointerException() {
    NullPointerException e =
        assertThrows(NullPointerException.class, () -> gcsClient.getFolderInfo(null));

    assertThat(e).hasMessageThat().contains("Item ID must not be null");
  }

  @Test
  void getFolderInfo_rootItemId_returnsRootInfo() throws IOException {
    GcsItemInfo itemInfo = gcsClient.getFolderInfo(GcsItemId.ROOT);

    assertThat(itemInfo).isEqualTo(GcsItemInfo.ROOT_INFO);
  }

  @Test
  void getFolderInfo_bucketItemId_returnsBucketInfo() throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    Bucket mockBucket = createMockBucket(TEST_BUCKET);
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.get(eq(TEST_BUCKET), any(Storage.BucketGetOption[].class)))
        .thenReturn(mockBucket);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    GcsItemInfo itemInfo = clientWithMock.getFolderInfo(bucketId);

    assertThat(itemInfo.getItemId()).isEqualTo(bucketId);
    assertThat(itemInfo.getItemType()).isEqualTo(GcsItemInfo.ItemType.BUCKET);
  }

  @Test
  void getFolderInfo_emptyFolderName_throwsIllegalArgumentException() {
    GcsItemId rootSlashId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("/").build();

    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> gcsClient.getFolderInfo(rootSlashId));

    assertThat(e).hasMessageThat().contains("Folder name cannot be empty");
  }

  @Test
  void getFolderInfo_folderExists_returnsFolderInfo() throws IOException {
    GcsItemId folderItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_FOLDER_NAME + "/")
            .build();
    Folder mockFolder = createMockFolder(TEST_BUCKET, TEST_FOLDER_NAME);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.getFolder(any(GetFolderRequest.class))).thenReturn(mockFolder);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    GcsItemInfo itemInfo = clientWithMockControl.getFolderInfo(folderItemId);

    assertThat(itemInfo.getItemId()).isEqualTo(folderItemId);
    assertThat(itemInfo.getItemType()).isEqualTo(GcsItemInfo.ItemType.NATIVE_FOLDER);
    assertThat(itemInfo.getSize()).isEqualTo(0L);
    assertThat(itemInfo.getMetaGeneration()).isEqualTo(3L);
    assertThat(itemInfo.getCreationTime())
        .isEqualTo(Instant.ofEpochSecond(1000, 500).toEpochMilli());
    assertThat(itemInfo.getModificationTime())
        .isEqualTo(Instant.ofEpochSecond(2000, 500).toEpochMilli());
  }

  @Test
  void getFolderInfo_idWithoutTrailingSlash_returnsDirectoryItemId() throws IOException {
    GcsItemId folderItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_FOLDER_NAME).build();
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.getFolder(any(GetFolderRequest.class)))
        .thenReturn(createMockFolder(TEST_BUCKET, TEST_FOLDER_NAME));
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    GcsItemInfo itemInfo = clientWithMockControl.getFolderInfo(folderItemId);

    assertThat(itemInfo.getItemId())
        .isEqualTo(
            GcsItemId.builder()
                .setBucketName(TEST_BUCKET)
                .setObjectName(TEST_FOLDER_NAME + "/")
                .build());
  }

  @ParameterizedTest
  @MethodSource("verbatimFolderNames")
  void getFolderInfo_folderName_sendsVerbatimResourceName(
      String objectName, String expectedFolderName) throws IOException {
    GcsItemId folderId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName(objectName).build();
    GetFolderRequest expectedRequest =
        GetFolderRequest.newBuilder()
            .setName("projects/_/buckets/" + TEST_BUCKET_NAME + "/folders/" + expectedFolderName)
            .build();
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.getFolder(expectedRequest))
        .thenReturn(createMockFolder(TEST_BUCKET_NAME, expectedFolderName));
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    GcsItemInfo itemInfo = clientWithMockControl.getFolderInfo(folderId);

    assertThat(itemInfo.getItemType()).isEqualTo(GcsItemInfo.ItemType.NATIVE_FOLDER);
    assertThat(itemInfo.getItemId())
        .isEqualTo(
            GcsItemId.builder()
                .setBucketName(TEST_BUCKET_NAME)
                .setObjectName(expectedFolderName)
                .build());
    verify(mockControlClient).getFolder(expectedRequest);
  }

  @Test
  void getFolderInfo_folderWithoutCreateOrUpdateTime_setsTimestampsToZero() throws IOException {
    GcsItemId folderItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_FOLDER_NAME + "/")
            .build();
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.getFolder(any(GetFolderRequest.class)))
        .thenReturn(Folder.getDefaultInstance());
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    GcsItemInfo itemInfo = clientWithMockControl.getFolderInfo(folderItemId);

    assertThat(itemInfo.getCreationTime()).isEqualTo(0L);
    assertThat(itemInfo.getModificationTime()).isEqualTo(0L);
  }

  @Test
  void close_withStorageControlClient_closesBoth() throws Exception {
    Storage mockStorage = mock(Storage.class);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl localClient = createClientWithMockStorage(mockStorage);
    localClient.storageControlClient = mockControlClient;

    localClient.close();

    verify(mockStorage).close();
    verify(mockControlClient).close();
  }

  @Test
  void close_whenUnderlyingClientsThrowException_suppressesException() throws Exception {
    Storage mockStorage = mock(Storage.class);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    doThrow(new RuntimeException("storage close error")).when(mockStorage).close();
    doThrow(new RuntimeException("control client close error")).when(mockControlClient).close();
    GcsClientImpl localClient = createClientWithMockStorage(mockStorage);
    localClient.storageControlClient = mockControlClient;

    localClient.close();

    verify(mockStorage).close();
    verify(mockControlClient).close();
  }

  @Test
  void close_whenGrpcStorageCloseThrows_suppressesExceptionAndNullsReference() throws Exception {
    Storage mockStorage = mock(Storage.class);
    Storage mockGrpcStorage = mock(Storage.class);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    doThrow(new RuntimeException("grpc close error")).when(mockGrpcStorage).close();
    GcsClientImpl localClient = createClientWithMockStorage(mockStorage);
    localClient.grpcStorage = mockGrpcStorage;
    localClient.storageControlClient = mockControlClient;

    localClient.close();

    verify(mockStorage).close();
    verify(mockGrpcStorage).close();
    verify(mockControlClient).close();
    assertThat(localClient.grpcStorage).isNull();
    assertThat(localClient.storageControlClient).isNull();
  }

  @Test
  void close_idempotent_closesStorageControlClientOnlyOnce() throws Exception {
    Storage mockStorage = mock(Storage.class);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl localClient = createClientWithMockStorage(mockStorage);
    localClient.storageControlClient = mockControlClient;

    localClient.close();
    localClient.close();

    verify(mockControlClient, times(1)).close();
  }

  @Test
  void lazyGetStorageControlClient_afterClose_throwsIOException() throws Exception {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl localClient = createClientWithMockStorage(mockStorage);

    localClient.close();

    IOException e =
        assertThrows(IOException.class, () -> localClient.lazyGetStorageControlClient());
    assertThat(e).hasMessageThat().contains("StorageControlClient is closed");
  }

  @Test
  void lazyGetStorageControlClient_closedWhileWaitingForLock_throwsIOException() throws Exception {
    GcsClientImpl client = createClientWithMockStorage(mock(Storage.class));
    CountDownLatch started = new CountDownLatch(1);
    AtomicReference<IOException> thrown = new AtomicReference<>();

    CompletableFuture<Void> future;
    synchronized (client) {
      future =
          CompletableFuture.runAsync(
              () -> {
                started.countDown();
                thrown.set(assertThrows(IOException.class, client::lazyGetStorageControlClient));
              });
      started.await(5, TimeUnit.SECONDS);
      Thread.sleep(50);
      client.close();
    }
    future.get(5, TimeUnit.SECONDS);

    assertThat(thrown.get()).hasMessageThat().contains("StorageControlClient is closed");
  }

  @Test
  void createStorageControlClient_withCredentials_createsClient() throws Exception {
    GcsClientImpl localClient = createClientWithMockStorage(mock(Storage.class));

    try (StorageControlClient controlClient =
        localClient.createStorageControlClient(Optional.of(NoCredentials.getInstance()))) {
      assertThat(controlClient).isNotNull();
      assertThat(controlClient.getSettings().getHeaderProvider().getHeaders())
          .containsEntry("User-Agent", localClient.getUserAgent());
    }
  }

  @Test
  void createStorageControlClient_withoutCredentials_createsClient() throws Exception {
    GcsClientImpl localClient = createClientWithMockStorage(mock(Storage.class));
    StorageControlClient mockControlClient = mock(StorageControlClient.class);

    try (MockedStatic<StorageControlClient> mocked = mockStatic(StorageControlClient.class)) {
      ArgumentCaptor<StorageControlSettings> settingsCaptor =
          ArgumentCaptor.forClass(StorageControlSettings.class);
      mocked
          .when(() -> StorageControlClient.create(settingsCaptor.capture()))
          .thenReturn(mockControlClient);

      assertThat(localClient.createStorageControlClient(Optional.empty()))
          .isSameInstanceAs(mockControlClient);
      assertThat(settingsCaptor.getValue().getHeaderProvider().getHeaders())
          .containsEntry("User-Agent", localClient.getUserAgent());
    }
  }

  @Test
  void createStorageControlClient_withCustomUserAgent_setsUserAgentHeader() throws Exception {
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setProjectId(TEST_PROJECT)
            .setUserAgent("custom-app/1.0")
            .build();
    GcsClientImpl localClient = createClientWithMockStorage(mock(Storage.class), options);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);

    try (MockedStatic<StorageControlClient> mocked = mockStatic(StorageControlClient.class)) {
      ArgumentCaptor<StorageControlSettings> settingsCaptor =
          ArgumentCaptor.forClass(StorageControlSettings.class);
      mocked
          .when(() -> StorageControlClient.create(settingsCaptor.capture()))
          .thenReturn(mockControlClient);

      assertThat(localClient.createStorageControlClient(Optional.empty()))
          .isSameInstanceAs(mockControlClient);
      assertThat(settingsCaptor.getValue().getHeaderProvider().getHeaders())
          .containsEntry(
              "User-Agent", "gcs-analytics-core/" + VersionHelper.VERSION + " custom-app/1.0");
    }
  }

  @Test
  void lazyGetStorageControlClient_initializesWhenNullAndReusesInstance() throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl mockClient = createClientWithMockControl(mockControlClient);

    StorageControlClient createdInstance = mockClient.lazyGetStorageControlClient();
    StorageControlClient cachedInstance = mockClient.lazyGetStorageControlClient();

    assertThat(createdInstance).isSameInstanceAs(mockControlClient);
    assertThat(cachedInstance).isSameInstanceAs(mockControlClient);
  }

  @Test
  void lazyGetStorageControlClient_concurrentCalls_instantiatesExactlyOnce() throws Exception {
    StorageControlClient mockClientInstance = mock(StorageControlClient.class);
    AtomicInteger factoryInvocations = new AtomicInteger();
    GcsClientImpl client =
        new GcsClientImpl(
            TEST_GCS_CLIENT_OPTIONS,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache()) {
          @Override
          protected StorageControlClient createStorageControlClient(
              Optional<Credentials> credentials) {
            factoryInvocations.incrementAndGet();
            try {
              Thread.sleep(50);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            return mockClientInstance;
          }
        };
    ExecutorService executor = Executors.newFixedThreadPool(2);
    CountDownLatch ready = new CountDownLatch(2);
    CountDownLatch start = new CountDownLatch(1);
    Callable<StorageControlClient> task =
        () -> {
          ready.countDown();
          start.await();
          return client.lazyGetStorageControlClient();
        };

    try {
      Future<StorageControlClient> f1 = executor.submit(task);
      Future<StorageControlClient> f2 = executor.submit(task);
      ready.await(5, TimeUnit.SECONDS);
      start.countDown();
      StorageControlClient result1 = f1.get(5, TimeUnit.SECONDS);
      StorageControlClient result2 = f2.get(5, TimeUnit.SECONDS);

      assertThat(result1).isSameInstanceAs(mockClientInstance);
      assertThat(result2).isSameInstanceAs(mockClientInstance);
      assertThat(factoryInvocations.get()).isEqualTo(1);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void getFolderInfo_notFound_throwsFileNotFoundException() {
    GcsItemId folderItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_NON_EXISTENT_OBJECT)
            .build();
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    NotFoundException notFoundException = mock(NotFoundException.class);
    when(mockControlClient.getFolder(any(GetFolderRequest.class))).thenThrow(notFoundException);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class, () -> clientWithMockControl.getFolderInfo(folderItemId));

    assertFileNotFoundException(e, folderItemId);
  }

  @Test
  void getFolderInfo_permissionDenied_throwsAccessDeniedException() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.getFolder(any(GetFolderRequest.class)))
        .thenThrow(mock(PermissionDeniedException.class));
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    assertThrows(
        AccessDeniedException.class, () -> clientWithMockControl.getFolderInfo(TEST_ITEM_ID));
  }

  @Test
  void getFolderInfo_unauthenticated_throwsAccessDeniedException() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.getFolder(any(GetFolderRequest.class)))
        .thenThrow(mock(UnauthenticatedException.class));
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    assertThrows(
        AccessDeniedException.class, () -> clientWithMockControl.getFolderInfo(TEST_ITEM_ID));
  }

  @Test
  void getFolderInfo_otherRpcException_throwsIOException() throws IOException {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.getFolder(any(GetFolderRequest.class)))
        .thenThrow(new RuntimeException("RPC error"));
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(IOException.class, () -> clientWithMockControl.getFolderInfo(TEST_ITEM_ID));

    assertThat(e).hasMessageThat().contains("Failed to get folder info for: " + TEST_ITEM_ID);
  }

  private static Stream<Arguments> renameFolderVerbatimNames() {
    return Stream.of(
        Arguments.of("src", "dst", "src/", "dst/"),
        Arguments.of("src/", "dst/", "src/", "dst/"),
        Arguments.of("parent/src/", "parent/dst", "parent/src/", "parent/dst/"),
        Arguments.of(" src/", " dst/", " src/", " dst/"),
        Arguments.of("src /", "dst /", "src /", "dst /"),
        Arguments.of("a/ b/", "a/ c/", "a/ b/", "a/ c/"),
        Arguments.of("   ", "dst", "   /", "dst/"),
        Arguments.of("x//", "y//", "x//", "y//"));
  }

  @ParameterizedTest
  @MethodSource("renameFolderVerbatimNames")
  void renameFolder_folderNames_sendsVerbatimNamesWithTrailingSlash(
      String srcObjectName,
      String dstObjectName,
      String expectedSrcFolder,
      String expectedDstFolderId)
      throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderMockFuture(mockControlClient);
    when(future.get()).thenReturn(Folder.getDefaultInstance());
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    RenameFolderRequest expectedRequest =
        RenameFolderRequest.newBuilder()
            .setName("projects/_/buckets/" + TEST_BUCKET + "/folders/" + expectedSrcFolder)
            .setDestinationFolderId(expectedDstFolderId)
            .build();

    clientWithMockControl.renameFolder(
        renameFolderTestId(srcObjectName), renameFolderTestId(dstObjectName));

    verify(mockControlClient).renameFolderAsync(expectedRequest);
  }

  @Test
  void renameFolder_renameStarted_waitsForTheOperationToFinish() throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderMockFuture(mockControlClient);
    when(future.get()).thenReturn(Folder.getDefaultInstance());
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    clientWithMockControl.renameFolder(renameFolderTestId("src/"), renameFolderTestId("dst/"));

    verify(future).get();
  }

  @Test
  void renameFolder_folderIdsWithContentGeneration_sendsRequestWithoutGeneration()
      throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderMockFuture(mockControlClient);
    when(future.get()).thenReturn(Folder.getDefaultInstance());
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    RenameFolderRequest expectedRequest =
        RenameFolderRequest.newBuilder()
            .setName("projects/_/buckets/" + TEST_BUCKET + "/folders/src/")
            .setDestinationFolderId("dst/")
            .build();

    clientWithMockControl.renameFolder(
        renameFolderTestId("src/", TEST_CONTENT_GENERATION),
        renameFolderTestId("dst/", TEST_CONTENT_GENERATION));

    verify(mockControlClient).renameFolderAsync(expectedRequest);
  }

  @Test
  void renameFolder_sourceWithContentGenerationNotFound_reportsSourceWithoutGeneration()
      throws Exception {
    GcsClientImpl clientWithMockControl =
        renameFolderClientFailingWith(new ExecutionException(mock(NotFoundException.class)));

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/", TEST_CONTENT_GENERATION),
                    renameFolderTestId("dst/")));

    assertFileNotFoundException(e, renameFolderTestId("src/"));
  }

  @Test
  void renameFolder_destinationWithContentGenerationExists_reportsDestinationWithoutGeneration()
      throws Exception {
    AlreadyExistsException alreadyExists = mock(AlreadyExistsException.class);
    GcsClientImpl clientWithMockControl =
        renameFolderClientFailingWith(new ExecutionException(alreadyExists));

    FileAlreadyExistsException e =
        assertThrows(
            FileAlreadyExistsException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"),
                    renameFolderTestId("dst/", TEST_CONTENT_GENERATION)));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/dst/");
  }

  @Test
  void renameFolder_destinationExists_throwsFileAlreadyExistsExceptionForDestination()
      throws Exception {
    AlreadyExistsException alreadyExists = mock(AlreadyExistsException.class);
    GcsClientImpl clientWithMockControl =
        renameFolderClientFailingWith(new ExecutionException(alreadyExists));

    FileAlreadyExistsException e =
        assertThrows(
            FileAlreadyExistsException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/dst/");
    assertThat(e).hasCauseThat().isSameInstanceAs(alreadyExists);
  }

  @Test
  void renameFolder_sourceNotFound_throwsFileNotFoundExceptionForSource() throws Exception {
    GcsClientImpl clientWithMockControl =
        renameFolderClientFailingWith(new ExecutionException(mock(NotFoundException.class)));

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertFileNotFoundException(e, renameFolderTestId("src/"));
  }

  @ParameterizedTest
  @ValueSource(classes = {PermissionDeniedException.class, UnauthenticatedException.class})
  void renameFolder_accessDenied_throwsAccessDeniedExceptionForSource(
      Class<? extends Exception> exceptionClass) throws Exception {
    GcsClientImpl clientWithMockControl =
        renameFolderClientFailingWith(new ExecutionException(mock(exceptionClass)));

    AccessDeniedException e =
        assertThrows(
            AccessDeniedException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/src/");
  }

  @Test
  void renameFolder_otherFailure_throwsIOExceptionWithCause() throws Exception {
    RuntimeException failure = new RuntimeException("RPC error");
    GcsClientImpl clientWithMockControl =
        renameFolderClientFailingWith(new ExecutionException(failure));

    IOException e =
        assertThrows(
            IOException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Failed to rename folder gs://"
                + TEST_BUCKET
                + "/src/ to gs://"
                + TEST_BUCKET
                + "/dst/");
    assertThat(e).hasCauseThat().isSameInstanceAs(failure);
  }

  @Test
  void renameFolder_errorCause_rethrowsError() throws Exception {
    Error error = new Error("fatal");
    GcsClientImpl clientWithMockControl =
        renameFolderClientFailingWith(new ExecutionException(error));

    Error e =
        assertThrows(
            Error.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertThat(e).isSameInstanceAs(error);
  }

  @Test
  void renameFolder_renameFolderAsyncThrows_throwsTranslatedException() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.renameFolderAsync(any(RenameFolderRequest.class)))
        .thenThrow(mock(NotFoundException.class));
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertFileNotFoundException(e, renameFolderTestId("src/"));
  }

  @Test
  void renameFolder_interruptedWhileWaiting_cancelsPollingAndThrowsInterruptedIOException()
      throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderMockFuture(mockControlClient);
    InterruptedException interrupted = new InterruptedException("interrupted");
    when(future.get()).thenThrow(interrupted);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    InterruptedIOException e;
    boolean interruptFlagRestored;
    try {
      e =
          assertThrows(
              InterruptedIOException.class,
              () ->
                  clientWithMockControl.renameFolder(
                      renameFolderTestId("src/"), renameFolderTestId("dst/")));
    } finally {
      // Thread.interrupted() also clears the flag so that it cannot leak into later tests.
      interruptFlagRestored = Thread.interrupted();
    }

    assertThat(interruptFlagRestored).isTrue();
    assertThat(e).hasCauseThat().isSameInstanceAs(interrupted);
    assertThat(e).hasMessageThat().contains("the rename may still complete on the server");
    verify(future).cancel(true);
  }

  @Test
  void renameFolder_preInterruptedThread_throwsInterruptedIOExceptionWithoutSendingRequest() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    InterruptedIOException e;
    boolean interruptFlagKept;
    Thread.currentThread().interrupt();
    try {
      e =
          assertThrows(
              InterruptedIOException.class,
              () ->
                  clientWithMockControl.renameFolder(
                      renameFolderTestId("src/"), renameFolderTestId("dst/")));
    } finally {
      interruptFlagKept = Thread.interrupted();
    }

    assertThat(interruptFlagKept).isTrue();
    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Interrupted before renaming folder gs://"
                + TEST_BUCKET
                + "/src/ to gs://"
                + TEST_BUCKET
                + "/dst/");
    assertThat(e).hasCauseThat().isNull();
    verify(mockControlClient, never()).renameFolderAsync(any(RenameFolderRequest.class));
  }

  @Test
  void renameFolder_pollingThreadInterrupted_throwsPollingIOExceptionWithoutInterruptingCaller() {
    String operationName = "projects/_/buckets/" + TEST_BUCKET + "/operations/rename-1";
    InterruptedException interrupted = new InterruptedException("polling thread interrupted");
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderOperationFuture(
            renameFolderAcceptedOperation(operationName),
            ApiFutures.immediateFailedFuture(interrupted),
            snapshot -> Folder.getDefaultInstance());
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.renameFolderAsync(any(RenameFolderRequest.class))).thenReturn(future);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e;
    boolean callerInterrupted;
    try {
      e =
          assertThrows(
              IOException.class,
              () ->
                  clientWithMockControl.renameFolder(
                      renameFolderTestId("src/"), renameFolderTestId("dst/")));
    } finally {
      // Reads and clears the flag so that it cannot leak into later tests.
      callerInterrupted = Thread.interrupted();
    }

    assertThat(callerInterrupted).isFalse();
    assertThat(e.getClass()).isEqualTo(IOException.class);
    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Failed while polling rename of folder gs://"
                + TEST_BUCKET
                + "/src/ to gs://"
                + TEST_BUCKET
                + "/dst/; the rename may still complete on the server (operation: "
                + operationName
                + ")");
    assertThat(e).hasCauseThat().isSameInstanceAs(interrupted);
  }

  @Test
  void renameFolder_startRequestFailedWithInterrupt_throwsIOExceptionWithoutInterruptingCaller() {
    InterruptedException interrupted = new InterruptedException("start interrupted");
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderOperationFuture(
            ApiFutures.immediateFailedFuture(interrupted),
            ApiFutures.immediateFailedFuture(interrupted),
            snapshot -> Folder.getDefaultInstance());
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.renameFolderAsync(any(RenameFolderRequest.class))).thenReturn(future);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e;
    boolean callerInterrupted;
    try {
      e =
          assertThrows(
              IOException.class,
              () ->
                  clientWithMockControl.renameFolder(
                      renameFolderTestId("src/"), renameFolderTestId("dst/")));
    } finally {
      // Reads and clears the flag so that it cannot leak into later tests.
      callerInterrupted = Thread.interrupted();
    }

    assertThat(callerInterrupted).isFalse();
    assertThat(e.getClass()).isEqualTo(IOException.class);
    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Failed to rename folder gs://"
                + TEST_BUCKET
                + "/src/ to gs://"
                + TEST_BUCKET
                + "/dst/");
    assertThat(e).hasCauseThat().isSameInstanceAs(interrupted);
  }

  @Test
  void renameFolder_cancelThrowsOnInterrupt_stillRestoresInterruptFlag() throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderMockFuture(mockControlClient);
    RuntimeException cancelFailure = new RuntimeException("cancel failed");
    when(future.get()).thenThrow(new InterruptedException("interrupted"));
    when(future.cancel(true)).thenThrow(cancelFailure);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    RuntimeException e;
    boolean interruptFlagRestored;
    try {
      e =
          assertThrows(
              RuntimeException.class,
              () ->
                  clientWithMockControl.renameFolder(
                      renameFolderTestId("src/"), renameFolderTestId("dst/")));
    } finally {
      interruptFlagRestored = Thread.interrupted();
    }

    assertThat(e).isSameInstanceAs(cancelFailure);
    assertThat(interruptFlagRestored).isTrue();
  }

  @Test
  void renameFolder_pollingFailsWithNotFound_throwsGenericIOExceptionNotFileNotFound() {
    NotFoundException notFound = mock(NotFoundException.class);
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderOperationFuture(
            ApiFutures.immediateFuture(mock(OperationSnapshot.class)),
            ApiFutures.immediateFailedFuture(notFound),
            snapshot -> Folder.getDefaultInstance());
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.renameFolderAsync(any(RenameFolderRequest.class))).thenReturn(future);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(
            IOException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertThat(e.getClass()).isEqualTo(IOException.class);
    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Failed while polling rename of folder gs://"
                + TEST_BUCKET
                + "/src/ to gs://"
                + TEST_BUCKET
                + "/dst/; the rename may still complete on the server");
    assertThat(e).hasCauseThat().isSameInstanceAs(notFound);
  }

  @Test
  void renameFolder_pollingFailsWithPermissionDenied_throwsAccessDeniedWithPollingContext() {
    PermissionDeniedException permissionDenied = mock(PermissionDeniedException.class);
    when(permissionDenied.getMessage()).thenReturn("Permission denied");
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderOperationFuture(
            ApiFutures.immediateFuture(mock(OperationSnapshot.class)),
            ApiFutures.immediateFailedFuture(permissionDenied),
            snapshot -> Folder.getDefaultInstance());
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.renameFolderAsync(any(RenameFolderRequest.class))).thenReturn(future);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    AccessDeniedException e =
        assertThrows(
            AccessDeniedException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/src/");
    assertThat(e).hasMessageThat().contains("polling rename");
    assertThat(e).hasMessageThat().contains("the rename may still complete on the server");
    assertThat(e).hasCauseThat().isSameInstanceAs(permissionDenied);
  }

  @Test
  void renameFolder_operationFinishesWithNotFoundError_throwsFileNotFoundException() {
    NotFoundException notFound = mock(NotFoundException.class);
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderOperationFuture(
            ApiFutures.immediateFuture(mock(OperationSnapshot.class)),
            ApiFutures.immediateFuture(mock(OperationSnapshot.class)),
            snapshot -> {
              throw notFound;
            });
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.renameFolderAsync(any(RenameFolderRequest.class))).thenReturn(future);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertFileNotFoundException(e, renameFolderTestId("src/"));
  }

  @Test
  void renameFolder_initialFutureFailsWithNotFound_throwsFileNotFoundException() {
    NotFoundException notFound = mock(NotFoundException.class);
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderOperationFuture(
            ApiFutures.immediateFailedFuture(notFound),
            ApiFutures.immediateFailedFuture(notFound),
            snapshot -> Folder.getDefaultInstance());
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.renameFolderAsync(any(RenameFolderRequest.class))).thenReturn(future);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertFileNotFoundException(e, renameFolderTestId("src/"));
  }

  @Test
  void renameFolder_futureDoesNotExposeInitialFuture_fallsBackToOperationTranslation()
      throws Exception {
    NotFoundException notFound = mock(NotFoundException.class);
    ExecutionException executionException = new ExecutionException(notFound);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderMockFuture(mockControlClient);
    when(future.get()).thenThrow(executionException);
    when(future.getInitialFuture()).thenThrow(new UnsupportedOperationException());
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertFileNotFoundException(e, renameFolderTestId("src/"));
  }

  @Test
  void renameFolder_pollingFutureNotDone_fallsBackToOperationTranslation() throws Exception {
    NotFoundException notFound = mock(NotFoundException.class);
    ExecutionException executionException = new ExecutionException(notFound);
    ApiFuture<OperationSnapshot> initialFuture =
        ApiFutures.immediateFuture(mock(OperationSnapshot.class));
    RetryingFuture<OperationSnapshot> pollingFuture =
        new ImmediateRetryingFuture(SettableApiFuture.create());
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderMockFuture(mockControlClient);
    when(future.get()).thenThrow(executionException);
    when(future.getInitialFuture()).thenReturn(initialFuture);
    when(future.getPollingFuture()).thenReturn(pollingFuture);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertFileNotFoundException(e, renameFolderTestId("src/"));
  }

  @Test
  void renameFolder_afterClose_propagatesIOExceptionDirectly() {
    GcsClientImpl localClient = createClientWithMockStorage(mock(Storage.class));
    localClient.close();

    IOException e =
        assertThrows(
            IOException.class,
            () -> localClient.renameFolder(renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertThat(e).hasMessageThat().isEqualTo("StorageControlClient is closed");
    assertThat(e).hasCauseThat().isNull();
  }

  @Test
  void renameFolder_pollingTimedOut_throwsIOException() throws Exception {
    CancellationException timeout = new CancellationException();
    GcsClientImpl clientWithMockControl = renameFolderClientFailingWith(timeout);

    IOException e =
        assertThrows(
            IOException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Timed out waiting to rename folder gs://"
                + TEST_BUCKET
                + "/src/ to gs://"
                + TEST_BUCKET
                + "/dst/; the rename may still complete on the server");
    assertThat(e).hasCauseThat().isSameInstanceAs(timeout);
  }

  @Test
  void renameFolder_interruptedAfterOperationAccepted_namesOperationInMessage() throws Exception {
    String operationName = "projects/_/buckets/" + TEST_BUCKET + "/operations/rename-1";
    ApiFuture<OperationSnapshot> initialFuture = renameFolderAcceptedOperation(operationName);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderMockFuture(mockControlClient);
    when(future.get()).thenThrow(new InterruptedException("interrupted"));
    when(future.getInitialFuture()).thenReturn(initialFuture);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    InterruptedIOException e;
    try {
      e =
          assertThrows(
              InterruptedIOException.class,
              () ->
                  clientWithMockControl.renameFolder(
                      renameFolderTestId("src/"), renameFolderTestId("dst/")));
    } finally {
      // Clears the restored interrupt flag so that it cannot leak into later tests.
      Thread.interrupted();
    }

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Interrupted while renaming folder gs://"
                + TEST_BUCKET
                + "/src/ to gs://"
                + TEST_BUCKET
                + "/dst/; the rename may still complete on the server (operation: "
                + operationName
                + ")");
  }

  @Test
  void renameFolder_pollingFailsAfterOperationAccepted_namesOperationInMessage() {
    String operationName = "projects/_/buckets/" + TEST_BUCKET + "/operations/rename-1";
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderOperationFuture(
            renameFolderAcceptedOperation(operationName),
            ApiFutures.immediateFailedFuture(mock(NotFoundException.class)),
            snapshot -> Folder.getDefaultInstance());
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.renameFolderAsync(any(RenameFolderRequest.class))).thenReturn(future);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(
            IOException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Failed while polling rename of folder gs://"
                + TEST_BUCKET
                + "/src/ to gs://"
                + TEST_BUCKET
                + "/dst/; the rename may still complete on the server (operation: "
                + operationName
                + ")");
  }

  @Test
  void renameFolder_pollingTimedOutAfterOperationAccepted_namesOperationInMessage()
      throws Exception {
    String operationName = "projects/_/buckets/" + TEST_BUCKET + "/operations/rename-1";
    ApiFuture<OperationSnapshot> initialFuture = renameFolderAcceptedOperation(operationName);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderMockFuture(mockControlClient);
    when(future.get()).thenThrow(new CancellationException());
    when(future.getInitialFuture()).thenReturn(initialFuture);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(
            IOException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Timed out waiting to rename folder gs://"
                + TEST_BUCKET
                + "/src/ to gs://"
                + TEST_BUCKET
                + "/dst/; the rename may still complete on the server (operation: "
                + operationName
                + ")");
  }

  @ParameterizedTest
  @MethodSource("renameFolderInitialFuturesWithoutAcceptedOperation")
  void renameFolder_pollingTimedOutBeforeOperationAccepted_leavesOperationOutOfMessage(
      ApiFuture<OperationSnapshot> initialFuture) throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderMockFuture(mockControlClient);
    when(future.get()).thenThrow(new CancellationException());
    when(future.getInitialFuture()).thenReturn(initialFuture);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(
            IOException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Timed out waiting to rename folder gs://"
                + TEST_BUCKET
                + "/src/ to gs://"
                + TEST_BUCKET
                + "/dst/; the rename may still complete on the server");
  }

  private static Stream<Arguments> renameFolderInitialFuturesWithoutAcceptedOperation() {
    return Stream.of(
        // The request that starts the rename is still in flight.
        Arguments.of(SettableApiFuture.<OperationSnapshot>create()),
        // The request that starts the rename failed or was cancelled.
        Arguments.of(
            ApiFutures.<OperationSnapshot>immediateFailedFuture(
                new IllegalStateException("start failed"))),
        Arguments.of(ApiFutures.<OperationSnapshot>immediateCancelledFuture()));
  }

  @Test
  void renameFolder_pollingTimedOutAndInitialFutureNotExposed_leavesOperationOutOfMessage()
      throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderMockFuture(mockControlClient);
    when(future.get()).thenThrow(new CancellationException());
    when(future.getInitialFuture()).thenThrow(new UnsupportedOperationException());
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(
            IOException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Timed out waiting to rename folder gs://"
                + TEST_BUCKET
                + "/src/ to gs://"
                + TEST_BUCKET
                + "/dst/; the rename may still complete on the server");
  }

  @ParameterizedTest
  @MethodSource("renameFolderInvalidArguments")
  void renameFolder_invalidFolderIds_throwsWithoutSendingRequest(
      GcsItemId srcFolderId,
      GcsItemId dstFolderId,
      Class<? extends RuntimeException> expectedType,
      String expectedMessage) {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    RuntimeException e =
        assertThrows(
            expectedType, () -> clientWithMockControl.renameFolder(srcFolderId, dstFolderId));

    assertThat(e).hasMessageThat().contains(expectedMessage);
    verify(mockControlClient, never()).renameFolderAsync(any(RenameFolderRequest.class));
  }

  private static Stream<Arguments> renameFolderInvalidArguments() {
    GcsItemId srcFolderId = renameFolderTestId("src/");
    GcsItemId dstFolderId = renameFolderTestId("dst/");
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    return Stream.of(
        Arguments.of(null, dstFolderId, NullPointerException.class, "srcFolderId must not be null"),
        Arguments.of(srcFolderId, null, NullPointerException.class, "dstFolderId must not be null"),
        Arguments.of(
            bucketId,
            dstFolderId,
            IllegalArgumentException.class,
            "srcFolderId must have a bucket and a folder path, but got: " + bucketId),
        Arguments.of(
            srcFolderId,
            GcsItemId.ROOT,
            IllegalArgumentException.class,
            "dstFolderId must have a bucket and a folder path, but got: " + GcsItemId.ROOT),
        Arguments.of(
            srcFolderId,
            GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("dst/").build(),
            IllegalArgumentException.class,
            "must be in the same bucket"),
        Arguments.of(
            renameFolderTestId("/"),
            dstFolderId,
            IllegalArgumentException.class,
            "Source folder name cannot be empty"),
        Arguments.of(
            srcFolderId,
            renameFolderTestId("/"),
            IllegalArgumentException.class,
            "Destination folder name cannot be empty"),
        Arguments.of(
            srcFolderId,
            renameFolderTestId("src"),
            IllegalArgumentException.class,
            "Source and destination folders must differ"));
  }

  @Test
  void renameFolder_success_recordsTelemetryOperationAndDuration() throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderMockFuture(mockControlClient);
    when(future.get()).thenReturn(Folder.getDefaultInstance());
    GcsFileSystemImplTelemetryTest.CapturingOperationListener listener =
        new GcsFileSystemImplTelemetryTest.CapturingOperationListener();
    GcsClientImpl clientWithMockControl =
        createClientWithMockControl(mockControlClient, new Telemetry(ImmutableList.of(listener)));

    clientWithMockControl.renameFolder(renameFolderTestId("src/"), renameFolderTestId("dst/"));

    GcsFileSystemImplTelemetryTest.assertSingleOperationRecorded(
        listener,
        GcsAnalyticsCoreTelemetryConstants.Operation.RENAME_FOLDER,
        GcsAnalyticsCoreTelemetryConstants.Metric.RENAME_FOLDER_DURATION);
  }

  @Test
  void renameFolder_failure_propagatesExceptionAndRecordsTelemetryDuration() throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderMockFuture(mockControlClient);
    NotFoundException notFound = mock(NotFoundException.class);
    ExecutionException failure = new ExecutionException(notFound);
    when(future.get()).thenThrow(failure);
    GcsFileSystemImplTelemetryTest.CapturingOperationListener listener =
        new GcsFileSystemImplTelemetryTest.CapturingOperationListener();
    GcsClientImpl clientWithMockControl =
        createClientWithMockControl(mockControlClient, new Telemetry(ImmutableList.of(listener)));

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class,
            () ->
                clientWithMockControl.renameFolder(
                    renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertFileNotFoundException(e, renameFolderTestId("src/"));
    GcsFileSystemImplTelemetryTest.assertSingleOperationRecorded(
        listener,
        GcsAnalyticsCoreTelemetryConstants.Operation.RENAME_FOLDER,
        GcsAnalyticsCoreTelemetryConstants.Metric.RENAME_FOLDER_DURATION);
  }

  @Test
  void renameFolder_invalidArguments_doesNotRecordTelemetry() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsFileSystemImplTelemetryTest.CapturingOperationListener listener =
        new GcsFileSystemImplTelemetryTest.CapturingOperationListener();
    GcsClientImpl clientWithMockControl =
        createClientWithMockControl(mockControlClient, new Telemetry(ImmutableList.of(listener)));

    assertThrows(
        NullPointerException.class,
        () -> clientWithMockControl.renameFolder(null, renameFolderTestId("dst/")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            clientWithMockControl.renameFolder(
                renameFolderTestId("same/"), renameFolderTestId("same/")));

    GcsFileSystemImplTelemetryTest.assertNoOperationRecorded(listener);
    verifyNoInteractions(mockControlClient);
  }

  @Test
  void renameFolder_defaultMethodOnUnimplementedClient_throwsUnsupportedOperationException() {
    GcsClient minimalClient = mock(GcsClient.class, Answers.CALLS_REAL_METHODS);

    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class,
            () ->
                minimalClient.renameFolder(renameFolderTestId("src/"), renameFolderTestId("dst/")));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo("renameFolder is not implemented by " + minimalClient.getClass().getName());
  }

  private static GcsItemId renameFolderTestId(String objectName) {
    return GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(objectName).build();
  }

  private static GcsItemId renameFolderTestId(String objectName, long contentGeneration) {
    return GcsItemId.builder()
        .setBucketName(TEST_BUCKET)
        .setObjectName(objectName)
        .setContentGeneration(contentGeneration)
        .build();
  }

  @SuppressWarnings("unchecked")
  private static OperationFuture<Folder, RenameFolderMetadata> renameFolderMockFuture(
      StorageControlClient mockControlClient) {
    OperationFuture<Folder, RenameFolderMetadata> future = mock(OperationFuture.class);
    when(mockControlClient.renameFolderAsync(any(RenameFolderRequest.class))).thenReturn(future);
    return future;
  }

  private GcsClientImpl renameFolderClientFailingWith(Exception failure) throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Folder, RenameFolderMetadata> future =
        renameFolderMockFuture(mockControlClient);
    when(future.get()).thenThrow(failure);
    return createClientWithMockControl(mockControlClient);
  }

  private static OperationFuture<Folder, RenameFolderMetadata> renameFolderOperationFuture(
      ApiFuture<OperationSnapshot> initialFuture,
      ApiFuture<OperationSnapshot> pollingFuture,
      ApiFunction<OperationSnapshot, Folder> responseTransformer) {
    return new OperationFutureImpl<>(
        new ImmediateRetryingFuture(pollingFuture),
        initialFuture,
        responseTransformer,
        snapshot -> RenameFolderMetadata.getDefaultInstance());
  }

  /** Returns the initial future of a rename that the server accepted as {@code operationName}. */
  private static ApiFuture<OperationSnapshot> renameFolderAcceptedOperation(String operationName) {
    OperationSnapshot snapshot = mock(OperationSnapshot.class);
    when(snapshot.getName()).thenReturn(operationName);
    return ApiFutures.immediateFuture(snapshot);
  }

  private static final class ImmediateRetryingFuture extends ForwardingApiFuture<OperationSnapshot>
      implements RetryingFuture<OperationSnapshot> {
    ImmediateRetryingFuture(ApiFuture<OperationSnapshot> delegate) {
      super(delegate);
    }

    @Override
    public void setAttemptFuture(ApiFuture<OperationSnapshot> attemptFuture) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Callable<OperationSnapshot> getCallable() {
      throw new UnsupportedOperationException();
    }

    @Override
    public TimedAttemptSettings getAttemptSettings() {
      throw new UnsupportedOperationException();
    }

    @Override
    public ApiFuture<OperationSnapshot> peekAttemptResult() {
      throw new UnsupportedOperationException();
    }

    @Override
    public ApiFuture<OperationSnapshot> getAttemptResult() {
      throw new UnsupportedOperationException();
    }
  }

  @Test
  void getFolderInfo_afterClose_propagatesIOExceptionDirectly() {
    GcsClientImpl localClient = createClientWithMockStorage(mock(Storage.class));
    localClient.close();

    IOException e =
        assertThrows(IOException.class, () -> localClient.getFolderInfo(TEST_DIR_ITEM_ID));

    assertThat(e).hasMessageThat().isEqualTo("StorageControlClient is closed");
    assertThat(e).hasCauseThat().isNull();
  }

  private static Stream<Arguments> listFoldersRequestCases() {
    ListFoldersRequest bucketRequest =
        ListFoldersRequest.newBuilder()
            .setParent("projects/_/buckets/" + TEST_BUCKET_NAME)
            .setPageSize(5000)
            .build();
    ListFoldersRequest dirRequest = bucketRequest.toBuilder().setPrefix("dir/").build();
    return Stream.of(
        // A bucket lists all of its folders, so no prefix is sent.
        Arguments.of(GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build(), bucketRequest),
        Arguments.of(
            GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("").build(),
            bucketRequest),
        // The prefix is always sent in directory form.
        Arguments.of(
            GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("dir").build(),
            dirRequest),
        Arguments.of(TEST_DIR_ITEM_ID, dirRequest),
        // The content generation is ignored.
        Arguments.of(
            GcsItemId.builder()
                .setBucketName(TEST_BUCKET_NAME)
                .setObjectName("dir")
                .setContentGeneration(TEST_CONTENT_GENERATION)
                .build(),
            dirRequest));
  }

  @ParameterizedTest
  @MethodSource("listFoldersRequestCases")
  void listFolders_bucketOrFolderPrefixId_sendsExpectedRequest(
      GcsItemId prefixId, ListFoldersRequest expectedRequest) throws IOException {
    StorageControlClient mockControlClient = mockControlClientListingFolders(ImmutableList.of());
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    clientWithMockControl.listFolders(prefixId);

    verify(mockControlClient).listFolders(expectedRequest);
  }

  @Test
  void listFolders_multipleFolders_returnsDirectoryFormNativeFoldersInResponseOrder()
      throws IOException {
    Folder subFolder =
        Folder.newBuilder()
            .setName("projects/_/buckets/" + TEST_BUCKET_NAME + "/folders/dir/sub/")
            .setMetageneration(7L)
            .setCreateTime(Timestamp.newBuilder().setSeconds(3000).build())
            .setUpdateTime(Timestamp.newBuilder().setSeconds(4000).build())
            .build();
    // The response is deliberately unsorted ("dir/a" sorts before "dir/sub/"), so a sorted
    // result fails. "dir/a" also has no trailing slash but must map to a directory-form ID.
    GcsClientImpl clientWithMockControl =
        createClientWithMockControl(
            mockControlClientListingFolders(
                ImmutableList.of(
                    createMockFolder(TEST_BUCKET_NAME, TEST_DIR),
                    subFolder,
                    createMockFolder(TEST_BUCKET_NAME, "dir/a"))));
    long createTime = Instant.ofEpochSecond(1000, 500).toEpochMilli();
    long updateTime = Instant.ofEpochSecond(2000, 500).toEpochMilli();

    List<GcsItemInfo> folders = clientWithMockControl.listFolders(TEST_DIR_ITEM_ID);

    assertThat(folders)
        .containsExactly(
            GcsItemInfo.createFolder(TEST_DIR_ITEM_ID, createTime, updateTime, 3L),
            GcsItemInfo.createFolder(
                GcsItemId.builder()
                    .setBucketName(TEST_BUCKET_NAME)
                    .setObjectName("dir/sub/")
                    .build(),
                Instant.ofEpochSecond(3000).toEpochMilli(),
                Instant.ofEpochSecond(4000).toEpochMilli(),
                7L),
            GcsItemInfo.createFolder(
                GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("dir/a/").build(),
                createTime,
                updateTime,
                3L))
        .inOrder();
  }

  private static Stream<Arguments> listFoldersWhitespaceFolderPathCases() {
    return Stream.of(
        // Whitespace next to '/' is part of the folder path; FolderName.parse would trim it.
        Arguments.of("dir/ sub /", "dir/ sub /"),
        Arguments.of(" lead/sub/", " lead/sub/"),
        Arguments.of("trail /", "trail /"),
        Arguments.of("tab\t/", "tab\t/"),
        Arguments.of("nbsp\u00a0/", "nbsp\u00a0/"),
        Arguments.of("ideographic\u3000/", "ideographic\u3000/"),
        // A folder path without a trailing slash keeps its whitespace in directory form.
        Arguments.of("dir/no-slash ", "dir/no-slash /"));
  }

  @ParameterizedTest
  @MethodSource("listFoldersWhitespaceFolderPathCases")
  void listFolders_whitespaceAroundSlashInFolderPath_keepsFolderPathExactly(
      String folderPath, String expectedObjectName) throws IOException {
    GcsClientImpl clientWithMockControl =
        createClientWithMockControl(
            mockControlClientListingFolders(
                ImmutableList.of(createMockFolder(TEST_BUCKET_NAME, folderPath))));

    List<GcsItemInfo> folders =
        clientWithMockControl.listFolders(
            GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build());

    assertThat(folders).hasSize(1);
    assertThat(folders.get(0).getItemId())
        .isEqualTo(
            GcsItemId.builder()
                .setBucketName(TEST_BUCKET_NAME)
                .setObjectName(expectedObjectName)
                .build());
  }

  @Test
  void listFolders_noMatchingFolders_returnsEmptyList() throws IOException {
    GcsClientImpl clientWithMockControl =
        createClientWithMockControl(mockControlClientListingFolders(ImmutableList.of()));

    List<GcsItemInfo> folders = clientWithMockControl.listFolders(TEST_DIR_ITEM_ID);

    assertThat(folders).isEmpty();
  }

  @Test
  void listFolders_modifyResult_throwsUnsupportedOperationException() throws IOException {
    GcsClientImpl clientWithMockControl =
        createClientWithMockControl(
            mockControlClientListingFolders(
                ImmutableList.of(createMockFolder(TEST_BUCKET_NAME, TEST_DIR))));
    List<GcsItemInfo> folders = clientWithMockControl.listFolders(TEST_DIR_ITEM_ID);

    assertThrows(UnsupportedOperationException.class, folders::clear);
  }

  @Test
  void listFolders_bucketNotFound_throwsFileNotFoundException() {
    NotFoundException notFound = mock(NotFoundException.class);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.listFolders(any(ListFoldersRequest.class))).thenThrow(notFound);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class, () -> clientWithMockControl.listFolders(TEST_DIR_ITEM_ID));

    assertThat(e).hasMessageThat().isEqualTo("Bucket not found: " + TEST_BUCKET_NAME);
    assertThat(e.getCause()).isInstanceOf(StorageException.class);
    assertThat(((StorageException) e.getCause()).getCode()).isEqualTo(404);
    assertThat(e.getCause().getCause()).isSameInstanceAs(notFound);
  }

  @Test
  void listFolders_bucketNotFoundForPrefixIdWithGeneration_reportsBucketWithoutGeneration() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.listFolders(any(ListFoldersRequest.class)))
        .thenThrow(mock(NotFoundException.class));
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    GcsItemId prefixId = listFoldersDirIdWithGeneration();

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class, () -> clientWithMockControl.listFolders(prefixId));

    // Listing ignores the content generation, and ListFolders 404 means the bucket is missing.
    assertThat(e).hasMessageThat().isEqualTo("Bucket not found: " + TEST_BUCKET_NAME);
  }

  @ParameterizedTest
  @ValueSource(classes = {PermissionDeniedException.class, UnauthenticatedException.class})
  void listFolders_accessDenied_throwsAccessDeniedException(
      Class<? extends RuntimeException> exceptionType) {
    RuntimeException accessError = mock(exceptionType);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.listFolders(any(ListFoldersRequest.class))).thenThrow(accessError);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    AccessDeniedException e =
        assertThrows(
            AccessDeniedException.class, () -> clientWithMockControl.listFolders(TEST_DIR_ITEM_ID));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
    assertThat(e).hasCauseThat().isSameInstanceAs(accessError);
  }

  @ParameterizedTest
  @ValueSource(classes = {PermissionDeniedException.class, UnauthenticatedException.class})
  void listFolders_accessDeniedForPrefixIdWithGeneration_reportsLocationWithoutGeneration(
      Class<? extends RuntimeException> exceptionType) {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.listFolders(any(ListFoldersRequest.class)))
        .thenThrow(mock(exceptionType));
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    GcsItemId prefixId = listFoldersDirIdWithGeneration();

    AccessDeniedException e =
        assertThrows(
            AccessDeniedException.class, () -> clientWithMockControl.listFolders(prefixId));

    // Listing ignores the content generation, so the location has no "#123" suffix.
    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
    assertThat(e).hasMessageThat().doesNotContain("#" + TEST_CONTENT_GENERATION);
  }

  @Test
  void listFolders_otherRpcException_throwsIOExceptionWithCause() {
    RuntimeException rpcError = new RuntimeException("RPC error");
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.listFolders(any(ListFoldersRequest.class))).thenThrow(rpcError);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(IOException.class, () -> clientWithMockControl.listFolders(TEST_DIR_ITEM_ID));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo("Failed to list folders under: gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
    assertThat(e).hasCauseThat().isSameInstanceAs(rpcError);
  }

  @Test
  void listFolders_nonHnsBucket_throwsIOExceptionWithCause() {
    // GCS rejects ListFolders on a flat (non-HNS) bucket with FAILED_PRECONDITION.
    FailedPreconditionException notHnsError = mock(FailedPreconditionException.class);
    when(notHnsError.getMessage())
        .thenReturn("FAILED_PRECONDITION: The bucket does not support hierarchical namespace.");
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.listFolders(any(ListFoldersRequest.class))).thenThrow(notHnsError);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(IOException.class, () -> clientWithMockControl.listFolders(TEST_DIR_ITEM_ID));

    assertThat(e).isNotInstanceOf(FileNotFoundException.class);
    assertThat(e).isNotInstanceOf(AccessDeniedException.class);
    assertThat(e)
        .hasMessageThat()
        .isEqualTo("Failed to list folders under: gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
    assertThat(e).hasCauseThat().isSameInstanceAs(notHnsError);
  }

  private static Stream<GcsItemId> listFoldersBucketPrefixIds() {
    return Stream.of(
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build(),
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("").build());
  }

  @ParameterizedTest
  @MethodSource("listFoldersBucketPrefixIds")
  void listFolders_bucketNotFoundForBucketPrefixId_reportsBucketName(GcsItemId prefixId) {
    NotFoundException notFound = mock(NotFoundException.class);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.listFolders(any(ListFoldersRequest.class))).thenThrow(notFound);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class, () -> clientWithMockControl.listFolders(prefixId));

    assertThat(e).hasMessageThat().isEqualTo("Bucket not found: " + TEST_BUCKET_NAME);
  }

  @ParameterizedTest
  @MethodSource("listFoldersBucketPrefixIds")
  void listFolders_accessDeniedForBucketPrefixId_reportsBucketLocationWithoutTrailingSlash(
      GcsItemId prefixId) {
    PermissionDeniedException accessError = mock(PermissionDeniedException.class);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.listFolders(any(ListFoldersRequest.class))).thenThrow(accessError);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    AccessDeniedException e =
        assertThrows(
            AccessDeniedException.class, () -> clientWithMockControl.listFolders(prefixId));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET_NAME);
  }

  @ParameterizedTest
  @MethodSource("listFoldersBucketPrefixIds")
  void listFolders_otherRpcExceptionForBucketPrefixId_reportsBucketLocationWithoutTrailingSlash(
      GcsItemId prefixId) {
    RuntimeException rpcError = new RuntimeException("RPC error");
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.listFolders(any(ListFoldersRequest.class))).thenThrow(rpcError);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(IOException.class, () -> clientWithMockControl.listFolders(prefixId));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo("Failed to list folders under: gs://" + TEST_BUCKET_NAME);
  }

  @Test
  void listFolders_nextPageFetchFails_throwsIOExceptionWithCause() {
    RuntimeException nextPageError = new RuntimeException("next page error");
    @SuppressWarnings("unchecked")
    Iterator<Folder> folderIterator = mock(Iterator.class);
    when(folderIterator.hasNext()).thenReturn(true).thenThrow(nextPageError);
    when(folderIterator.next()).thenReturn(createMockFolder(TEST_BUCKET_NAME, TEST_DIR));
    GcsClientImpl clientWithMockControl =
        createClientWithMockControl(mockControlClientListingFolders(() -> folderIterator));

    IOException e =
        assertThrows(IOException.class, () -> clientWithMockControl.listFolders(TEST_DIR_ITEM_ID));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo("Failed to list folders under: gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
    assertThat(e).hasCauseThat().isSameInstanceAs(nextPageError);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        // Another bucket, including one whose name starts with the listed bucket's name.
        "projects/_/buckets/other-bucket/folders/dir/",
        "projects/_/buckets/" + TEST_BUCKET_NAME + "-2/folders/dir/",
        // Another project, or no "/folders/" segment.
        "projects/123/buckets/" + TEST_BUCKET_NAME + "/folders/dir/",
        "projects/_/buckets/" + TEST_BUCKET_NAME + "/dir/",
        // An empty folder path.
        "projects/_/buckets/" + TEST_BUCKET_NAME + "/folders/"
      })
  void listFolders_unexpectedFolderResourceName_throwsIOException(String resourceName) {
    GcsClientImpl clientWithMockControl =
        createClientWithMockControl(
            mockControlClientListingFolders(
                ImmutableList.of(Folder.newBuilder().setName(resourceName).build())));

    IOException e =
        assertThrows(IOException.class, () -> clientWithMockControl.listFolders(TEST_DIR_ITEM_ID));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Unexpected folder resource name '"
                + resourceName
                + "' when listing folders under: gs://"
                + TEST_BUCKET_NAME
                + "/"
                + TEST_DIR);
    assertThat(e).hasCauseThat().isNull();
  }

  @Test
  void listFolders_nullPrefixId_throwsNullPointerException() {
    NullPointerException e =
        assertThrows(NullPointerException.class, () -> gcsClient.listFolders(null));

    assertThat(e).hasMessageThat().contains("prefixId must not be null");
  }

  @ParameterizedTest
  @ValueSource(strings = {"", TEST_DIR})
  void listFolders_rootOrEmptyBucketName_throwsIllegalArgumentException(String objectName) {
    // An empty object name makes prefixId equal to GcsItemId.ROOT.
    GcsItemId prefixId = GcsItemId.builder().setBucketName("").setObjectName(objectName).build();

    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> gcsClient.listFolders(prefixId));

    assertThat(e).hasMessageThat().contains("prefixId must have a non-empty bucket name");
  }

  @Test
  void listFolders_afterClose_propagatesIOExceptionDirectly() {
    GcsClientImpl localClient = createClientWithMockStorage(mock(Storage.class));
    localClient.close();

    IOException e =
        assertThrows(IOException.class, () -> localClient.listFolders(TEST_DIR_ITEM_ID));

    assertThat(e).hasMessageThat().isEqualTo("StorageControlClient is closed");
    assertThat(e).hasCauseThat().isNull();
  }

  @Test
  void listFolders_defaultMethodOnUnimplementedClient_throwsUnsupportedOperationException() {
    GcsClient minimalClient = mock(GcsClient.class, Answers.CALLS_REAL_METHODS);

    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class, () -> minimalClient.listFolders(TEST_DIR_ITEM_ID));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo("listFolders is not implemented by " + minimalClient.getClass().getName());
  }

  private static StorageControlClient mockControlClientListingFolders(Iterable<Folder> folders) {
    StorageControlClient.ListFoldersPagedResponse response =
        mock(StorageControlClient.ListFoldersPagedResponse.class);
    when(response.iterateAll()).thenReturn(folders);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.listFolders(any(ListFoldersRequest.class))).thenReturn(response);
    return mockControlClient;
  }

  private static GcsItemId listFoldersDirIdWithGeneration() {
    return GcsItemId.builder()
        .setBucketName(TEST_BUCKET_NAME)
        .setObjectName(TEST_DIR)
        .setContentGeneration(TEST_CONTENT_GENERATION)
        .build();
  }

  private GcsClientImpl createClientWithMockControl(StorageControlClient mockControlClient) {
    return createClientWithMockControl(mockControlClient, telemetry);
  }

  private GcsClientImpl createClientWithMockControl(
      StorageControlClient mockControlClient, Telemetry clientTelemetry) {
    return new GcsClientImpl(
        TEST_GCS_CLIENT_OPTIONS,
        executorServiceSupplier,
        clientTelemetry,
        newBucketPropertiesCache()) {
      @Override
      protected Storage createStorage(Optional<Credentials> credentials) {
        return GcsClientImplTest.this.storage;
      }

      @Override
      protected StorageControlClient createStorageControlClient(Optional<Credentials> credentials) {
        return mockControlClient;
      }
    };
  }

  @Test
  void listFirstObjectWithPrefix_hasObjects_returnsSingleItem() throws IOException {
    GcsItemId prefixId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_DIR).build();
    Blob mockBlob = createMockBlob(TEST_BUCKET, TEST_DIR + "file.txt");
    Storage mockStorage = createMockStorageWithBlobs(TEST_BUCKET, mockBlob);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    Optional<GcsItemInfo> result = clientWithMock.listFirstObjectWithPrefix(prefixId);

    assertThat(result).isPresent();
    assertThat(result.get().getItemId().getObjectName()).hasValue(TEST_DIR + "file.txt");
    assertThat(result.get().getSize()).isEqualTo(0L);
  }

  @Test
  void listFirstObjectWithPrefix_empty_returnsEmptyList() throws IOException {
    GcsItemId prefixId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_DIR).build();
    Storage mockStorage = createMockStorageWithBlobs(TEST_BUCKET);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    Optional<GcsItemInfo> result = clientWithMock.listFirstObjectWithPrefix(prefixId);

    assertThat(result).isEmpty();
  }

  @Test
  void listFirstObjectWithPrefix_nullPrefixId_throwsNullPointerException() {
    NullPointerException e =
        assertThrows(NullPointerException.class, () -> gcsClient.listFirstObjectWithPrefix(null));

    assertThat(e).hasMessageThat().contains("prefixId must not be null");
  }

  @Test
  void listFirstObjectWithPrefix_storageThrows404_throwsFileNotFoundException() {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenThrow(new StorageException(404, "Bucket not found"));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class,
            () -> clientWithMock.listFirstObjectWithPrefix(TEST_ITEM_ID));

    assertThat(e).hasMessageThat().contains("Bucket not found: " + TEST_BUCKET);
  }

  @Test
  void listFirstObjectWithPrefix_storageThrows404_keepsStorageExceptionAsCause() {
    Storage mockStorage = mock(Storage.class);
    StorageException notFound = new StorageException(404, "The specified bucket does not exist.");
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenThrow(notFound);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class,
            () -> clientWithMock.listFirstObjectWithPrefix(TEST_ITEM_ID));

    assertThat(e).hasCauseThat().isSameInstanceAs(notFound);
  }

  @Test
  void listFirstObjectWithPrefix_noPlaceholderWithDeeplyNestedObject_returnsNestedObject()
      throws IOException {
    GcsItemId prefixId = GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("b/").build();
    Storage mockStorage =
        createMockStorageWithBlobs(
            TEST_BUCKET,
            createMockBlob(TEST_BUCKET, "b/c/obj"),
            createMockBlob(TEST_BUCKET, "b/d/other"));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    ArgumentCaptor<BlobListOption[]> captor = ArgumentCaptor.forClass(BlobListOption[].class);

    Optional<GcsItemInfo> result = clientWithMock.listFirstObjectWithPrefix(prefixId);

    verify(mockStorage).list(eq(TEST_BUCKET), captor.capture());
    assertThat(Arrays.asList(captor.getValue()))
        .containsAtLeast(BlobListOption.prefix("b/"), BlobListOption.pageSize(1));
    assertThat(Arrays.asList(captor.getValue())).doesNotContain(BlobListOption.delimiter("/"));
    assertThat(result).isPresent();
    assertThat(result.get().getItemId().getObjectName()).hasValue("b/c/obj");
    assertThat(result.get().getItemType()).isEqualTo(GcsItemInfo.ItemType.OBJECT);
  }

  @Test
  void listFirstObjectWithPrefix_onlyEmptyPlaceholderDirectoryExists_returnsPlaceholderObject()
      throws IOException {
    String bucket = "placeholder-only-first-bucket";
    StorageTestUtils.createBlobInStorage(storage, BlobId.of(bucket, "b/"), "");
    GcsItemId prefixId = GcsItemId.builder().setBucketName(bucket).setObjectName("b/").build();

    Optional<GcsItemInfo> result = gcsClient.listFirstObjectWithPrefix(prefixId);

    assertThat(result).isPresent();
    assertThat(result.get().getItemId().getObjectName()).hasValue("b/");
    assertThat(result.get().getItemType()).isEqualTo(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY);
  }

  @Test
  void listFirstObjectWithPrefix_placeholderAndNestedObjectExist_returnsPlaceholderObject()
      throws IOException {
    GcsItemId prefixId = GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("b/").build();
    Storage mockStorage =
        createMockStorageWithBlobs(
            TEST_BUCKET, createMockBlob(TEST_BUCKET, "b/"), createMockBlob(TEST_BUCKET, "b/c/obj"));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    Optional<GcsItemInfo> result = clientWithMock.listFirstObjectWithPrefix(prefixId);

    assertThat(result).isPresent();
    assertThat(result.get().getItemId().getObjectName()).hasValue("b/");
    assertThat(result.get().getItemType()).isEqualTo(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY);
  }

  @Test
  @SuppressWarnings("unchecked")
  void listFirstObjectWithPrefix_emptyFirstPageWithNextPageToken_advancesUntilObjectFound()
      throws IOException {
    Page<Blob> emptyFirstPage = mock(Page.class);
    when(emptyFirstPage.getValues()).thenReturn(ImmutableList.of());
    when(emptyFirstPage.getNextPageToken()).thenReturn("tok-2");
    Blob nested = createMockBlob(TEST_BUCKET, "b/c/obj");
    Page<Blob> secondPage = mock(Page.class);
    when(secondPage.getValues()).thenReturn(ImmutableList.of(nested));
    when(secondPage.getNextPageToken()).thenReturn(null);
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.list(eq(TEST_BUCKET), any(BlobListOption[].class)))
        .thenReturn(emptyFirstPage, secondPage);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId prefixId = GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("b/").build();

    Optional<GcsItemInfo> result = clientWithMock.listFirstObjectWithPrefix(prefixId);

    assertThat(result).isPresent();
    assertThat(result.get().getItemId().getObjectName()).hasValue("b/c/obj");
    ArgumentCaptor<BlobListOption[]> captor = ArgumentCaptor.forClass(BlobListOption[].class);
    verify(mockStorage, times(2)).list(eq(TEST_BUCKET), captor.capture());
    assertThat(Arrays.asList(captor.getAllValues().get(1)))
        .contains(BlobListOption.pageToken("tok-2"));
  }

  @Test
  void listFirstObjectWithPrefix_storageThrows500_throwsIOException() {
    Storage mockStorage = mock(Storage.class);
    StorageException cause = new StorageException(500, "Internal error");
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class))).thenThrow(cause);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    IOException e =
        assertThrows(
            IOException.class, () -> clientWithMock.listFirstObjectWithPrefix(TEST_ITEM_ID));

    assertThat(e)
        .hasMessageThat()
        .contains("Failed to list objects for prefix: " + UriUtil.getStringPath(TEST_ITEM_ID));
    assertThat(e).hasCauseThat().isSameInstanceAs(cause);
  }

  @Test
  void listFirstObjectWithPrefix_storageThrows403_throwsAccessDeniedException() {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.list(eq(TEST_BUCKET), any(Storage.BlobListOption[].class)))
        .thenThrow(new StorageException(403, "Forbidden"));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    assertThrows(
        AccessDeniedException.class, () -> clientWithMock.listFirstObjectWithPrefix(TEST_ITEM_ID));
  }

  private static Blob createMockBlob(String bucket, String name) {
    Blob mockBlob = mock(Blob.class);
    when(mockBlob.getBucket()).thenReturn(bucket);
    when(mockBlob.getName()).thenReturn(name);
    return mockBlob;
  }

  private static Bucket createMockBucket(String bucketName) {
    Bucket mockBucket = mock(Bucket.class);
    when(mockBucket.getName()).thenReturn(bucketName);
    when(mockBucket.getLocation()).thenReturn(TEST_LOCATION);
    when(mockBucket.getStorageClass()).thenReturn(StorageClass.STANDARD);
    when(mockBucket.getMetageneration()).thenReturn(2L);
    when(mockBucket.getCreateTimeOffsetDateTime())
        .thenReturn(OffsetDateTime.parse("2026-08-01T10:00:00Z"));
    when(mockBucket.getUpdateTimeOffsetDateTime())
        .thenReturn(OffsetDateTime.parse("2026-08-02T10:00:00Z"));
    return mockBucket;
  }

  private static Folder createMockFolder(String bucketName, String folderName) {
    return Folder.newBuilder()
        .setName("projects/_/buckets/" + bucketName + "/folders/" + folderName)
        .setMetageneration(3L)
        .setCreateTime(Timestamp.newBuilder().setSeconds(1000).setNanos(500).build())
        .setUpdateTime(Timestamp.newBuilder().setSeconds(2000).setNanos(500).build())
        .build();
  }

  @SuppressWarnings("unchecked")
  private static Storage createMockStorageWithBlobs(String bucket, Blob... blobs) {
    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.getValues()).thenReturn(ImmutableList.copyOf(blobs));
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.list(eq(bucket), any(Storage.BlobListOption[].class))).thenReturn(mockPage);
    return mockStorage;
  }

  private static void assertFileNotFoundException(
      FileNotFoundException exception, GcsItemId expectedItemId) {
    assertThat(exception)
        .hasMessageThat()
        .isEqualTo(
            "Location does not exist or generation not found: "
                + UriUtil.getStringPath(expectedItemId));
    assertThat(exception.getCause()).isInstanceOf(StorageException.class);
    assertThat(((StorageException) exception.getCause()).getCode()).isEqualTo(404);
  }

  @Test
  void createWriteChannel_bidiEnabled_returnsGcsBidiWriteChannel() throws IOException {
    GcsWriteOptions writeOptions = GcsWriteOptions.builder().setBidiWriteEnabled(true).build();
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName("test-bucket-name")
            .setObjectName("test-object-name")
            .build();

    Storage mockStorage = mock(Storage.class);
    BlobAppendableUpload mockSession = mock(BlobAppendableUpload.class);
    AppendableUploadWriteableByteChannel mockAppendChannel =
        mock(AppendableUploadWriteableByteChannel.class);

    when(mockStorage.blobAppendableUpload(
            any(BlobInfo.class),
            any(BlobAppendableUploadConfig.class),
            any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockSession);
    when(mockSession.open()).thenReturn(mockAppendChannel);
    when(mockAppendChannel.isOpen()).thenReturn(true);

    GcsClient bidiClient = createClientWithMockStorage(mockStorage, bidiClientOptions());

    try (WritableByteChannel channel = bidiClient.createWriteChannel(itemId, writeOptions)) {
      assertThat(channel).isInstanceOf(GcsBidiWriteChannel.class);
    }
  }

  @Test
  void createWriteChannel_bidiWriteWithoutBidiProtocol_throwsIllegalArgumentException() {
    GcsWriteOptions writeOptions = GcsWriteOptions.builder().setBidiWriteEnabled(true).build();
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName("test-bucket-name")
            .setObjectName("test-object-name")
            .build();
    GcsClient client = createClientWithMockStorage(mock(Storage.class), TEST_GCS_CLIENT_OPTIONS);

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class, () -> client.createWriteChannel(itemId, writeOptions));

    assertThat(exception).hasMessageThat().contains("client.protocol");
  }

  @Test
  void createWriteChannel_bidiDisabled_returnsStandardGcsWriteChannel() throws IOException {
    GcsWriteOptions writeOptions = GcsWriteOptions.builder().setBidiWriteEnabled(false).build();
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName("test-bucket-name")
            .setObjectName("test-object-name")
            .build();

    Storage mockStorage = mock(Storage.class);
    BlobWriteSession mockSession = mock(BlobWriteSession.class);
    WritableByteChannel mockChannel = mock(WritableByteChannel.class);
    ApiFuture<BlobInfo> mockFuture = mock(ApiFuture.class);

    when(mockStorage.blobWriteSession(any(BlobInfo.class), any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockSession);
    when(mockSession.open()).thenReturn(mockChannel);
    when(mockSession.getResult()).thenReturn(mockFuture);

    GcsClient client =
        new GcsClientImpl(
            TEST_GCS_CLIENT_OPTIONS,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache()) {
          @Override
          protected Storage createStorage(Optional<Credentials> credentials) {
            return mockStorage;
          }
        };

    try (WritableByteChannel channel = client.createWriteChannel(itemId, writeOptions)) {
      assertThat(channel).isInstanceOf(GcsWriteChannel.class);
      assertThat(channel).isNotInstanceOf(GcsBidiWriteChannel.class);
    }
  }

  @Test
  void createWriteChannel_nullOptions_returnsStandardGcsWriteChannel() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName("test-bucket-name")
            .setObjectName("test-object-name")
            .build();

    Storage mockStorage = mock(Storage.class);
    BlobWriteSession mockSession = mock(BlobWriteSession.class);
    WritableByteChannel mockChannel = mock(WritableByteChannel.class);
    ApiFuture<BlobInfo> mockFuture = mock(ApiFuture.class);

    when(mockStorage.blobWriteSession(any(BlobInfo.class), any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockSession);
    when(mockSession.open()).thenReturn(mockChannel);
    when(mockSession.getResult()).thenReturn(mockFuture);

    GcsClient client =
        new GcsClientImpl(
            TEST_GCS_CLIENT_OPTIONS,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache()) {
          @Override
          protected Storage createStorage(Optional<Credentials> credentials) {
            return mockStorage;
          }
        };

    try (WritableByteChannel channel = client.createWriteChannel(itemId, null)) {
      assertThat(channel).isInstanceOf(GcsWriteChannel.class);
      assertThat(channel).isNotInstanceOf(GcsBidiWriteChannel.class);
    }
  }

  @Test
  void createBucket_success() throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    clientWithMock.createBucket(TEST_BUCKET_NAME);

    verify(mockStorage).create(BucketInfo.of(TEST_BUCKET_NAME));
  }

  @Test
  void createBucket_withNonZonalOptions_setsHnsLocationStorageClassAndTtl() throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsCreateBucketOptions options =
        GcsCreateBucketOptions.builder()
            .setHierarchicalNamespaceEnabled(true)
            .setLocation("us-central1")
            .setStorageClass("STANDARD")
            .setTtl(Duration.ofDays(7))
            .build();

    clientWithMock.createBucket(TEST_BUCKET_NAME, options);

    BucketInfo expectedBucketInfo =
        BucketInfo.newBuilder(TEST_BUCKET_NAME)
            .setLocation("us-central1")
            .setStorageClass(StorageClass.STANDARD)
            .setIamConfiguration(
                IamConfiguration.newBuilder().setIsUniformBucketLevelAccessEnabled(true).build())
            .setHierarchicalNamespace(HierarchicalNamespace.newBuilder().setEnabled(true).build())
            .setLifecycleRules(
                ImmutableList.of(
                    new LifecycleRule(
                        LifecycleAction.newDeleteAction(),
                        LifecycleCondition.newBuilder().setAge(7).build())))
            .build();
    verify(mockStorage).create(expectedBucketInfo);
  }

  @ParameterizedTest
  @ValueSource(strings = {"RAPID", "rapid"})
  void createBucket_withZonalPlacementAndRapidStorageClass_setsCustomPlacementRapidAndHns(
      String storageClass) throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsCreateBucketOptions options =
        GcsCreateBucketOptions.builder()
            .setHierarchicalNamespaceEnabled(true)
            .setLocation("us-central1")
            .setStorageClass(storageClass)
            .setZonalPlacement("us-central1-a")
            .build();

    clientWithMock.createBucket(TEST_BUCKET_NAME, options);

    BucketInfo expectedBucketInfo =
        BucketInfo.newBuilder(TEST_BUCKET_NAME)
            .setLocation("us-central1")
            .setStorageClass(StorageClass.valueOf(RAPID_STORAGE_CLASS))
            .setIamConfiguration(
                IamConfiguration.newBuilder().setIsUniformBucketLevelAccessEnabled(true).build())
            .setHierarchicalNamespace(HierarchicalNamespace.newBuilder().setEnabled(true).build())
            .setCustomPlacementConfig(
                CustomPlacementConfig.newBuilder()
                    .setDataLocations(ImmutableList.of("us-central1-a"))
                    .build())
            .build();
    verify(mockStorage).create(expectedBucketInfo);
  }

  @Test
  void createBucket_withZonalPlacementAndUnsetStorageClass_defaultsToRapid() throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsCreateBucketOptions options =
        GcsCreateBucketOptions.builder()
            .setHierarchicalNamespaceEnabled(true)
            .setLocation("us-central1")
            .setZonalPlacement("us-central1-a")
            .build();

    clientWithMock.createBucket(TEST_BUCKET_NAME, options);

    BucketInfo expectedBucketInfo =
        BucketInfo.newBuilder(TEST_BUCKET_NAME)
            .setLocation("us-central1")
            .setStorageClass(StorageClass.valueOf(RAPID_STORAGE_CLASS))
            .setIamConfiguration(
                IamConfiguration.newBuilder().setIsUniformBucketLevelAccessEnabled(true).build())
            .setHierarchicalNamespace(HierarchicalNamespace.newBuilder().setEnabled(true).build())
            .setCustomPlacementConfig(
                CustomPlacementConfig.newBuilder()
                    .setDataLocations(ImmutableList.of("us-central1-a"))
                    .build())
            .build();
    verify(mockStorage).create(expectedBucketInfo);
  }

  @Test
  void createBucket_zonalPlacementWithoutHns_throwsUnsupportedOperationException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsCreateBucketOptions options =
        GcsCreateBucketOptions.builder()
            .setHierarchicalNamespaceEnabled(false)
            .setZonalPlacement("us-central1-a")
            .build();

    UnsupportedOperationException exception =
        assertThrows(
            UnsupportedOperationException.class,
            () -> clientWithMock.createBucket(TEST_BUCKET_NAME, options));
    assertThat(exception).hasMessageThat().isEqualTo("Zonal buckets must have HNS Enabled.");
    verify(mockStorage, never()).create(any(BucketInfo.class));
  }

  @Test
  void createBucket_zonalPlacementWithNonRapidStorageClass_throwsUnsupportedOperationException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsCreateBucketOptions options =
        GcsCreateBucketOptions.builder()
            .setHierarchicalNamespaceEnabled(true)
            .setZonalPlacement("us-central1-a")
            .setStorageClass("STANDARD")
            .build();

    UnsupportedOperationException exception =
        assertThrows(
            UnsupportedOperationException.class,
            () -> clientWithMock.createBucket(TEST_BUCKET_NAME, options));
    assertThat(exception).hasMessageThat().isEqualTo("Zonal bucket storage class must be RAPID");
    verify(mockStorage, never()).create(any(BucketInfo.class));
  }

  @Test
  void createBucket_zonalPlacementWithTtl_throwsUnsupportedOperationException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsCreateBucketOptions options =
        GcsCreateBucketOptions.builder()
            .setHierarchicalNamespaceEnabled(true)
            .setZonalPlacement("us-central1-a")
            .setTtl(Duration.ofDays(7))
            .build();

    UnsupportedOperationException exception =
        assertThrows(
            UnsupportedOperationException.class,
            () -> clientWithMock.createBucket(TEST_BUCKET_NAME, options));
    assertThat(exception).hasMessageThat().isEqualTo("Zonal buckets do not support TTL");
    verify(mockStorage, never()).create(any(BucketInfo.class));
  }

  @Test
  void createBucket_nonZonalWithInvalidStorageClass_throwsIllegalArgumentException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsCreateBucketOptions options =
        GcsCreateBucketOptions.builder().setStorageClass("INVALID_STORAGE_CLASS").build();

    assertThrows(
        IllegalArgumentException.class,
        () -> clientWithMock.createBucket(TEST_BUCKET_NAME, options));
    verify(mockStorage, never()).create(any(BucketInfo.class));
  }

  @Test
  void createBucket_alreadyExists_throwsFileAlreadyExistsException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    when(mockStorage.create(any(BucketInfo.class)))
        .thenThrow(new StorageException(409, "Bucket already exists"));

    assertThrows(
        FileAlreadyExistsException.class, () -> clientWithMock.createBucket(TEST_BUCKET_NAME));
  }

  @Test
  void createBucket_storageException_throwsIOException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    when(mockStorage.create(any(BucketInfo.class)))
        .thenThrow(new StorageException(500, "Internal Server Error"));

    assertThrows(IOException.class, () -> clientWithMock.createBucket(TEST_BUCKET_NAME));
  }

  @Test
  void createBucket_nullBucketName_throwsNullPointerException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    assertThrows(NullPointerException.class, () -> clientWithMock.createBucket(null));
  }

  @Test
  void createBucket_emptyBucketName_throwsIllegalArgumentException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    assertThrows(IllegalArgumentException.class, () -> clientWithMock.createBucket(""));
  }

  @Test
  void createBucket_nullOptions_throwsNullPointerException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    assertThrows(
        NullPointerException.class, () -> clientWithMock.createBucket(TEST_BUCKET_NAME, null));
  }

  @Test
  void moveObject_noGenerationsOrClientOptions_sendsUnversionedRequestWithoutOptions()
      throws IOException {
    Storage mockStorage = moveObjectMockStorage();
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    clientWithMock.moveObject(moveObjectId("src"), moveObjectId("dst"));

    assertThat(moveObjectCapturedRequest(mockStorage))
        .isEqualTo(
            Storage.MoveBlobRequest.newBuilder()
                .setSource(BlobId.of(TEST_BUCKET, "src"))
                .setTarget(BlobId.of(TEST_BUCKET, "dst"))
                .build());
  }

  @ParameterizedTest
  @ValueSource(longs = {0L, 5L})
  void moveObject_sourceAndDestinationGenerations_sendsGenerationPreconditions(long dstGeneration)
      throws IOException {
    Storage mockStorage = moveObjectMockStorage();
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    clientWithMock.moveObject(moveObjectId("src", 7L), moveObjectId("dst", dstGeneration));

    assertThat(moveObjectCapturedRequest(mockStorage))
        .isEqualTo(
            Storage.MoveBlobRequest.newBuilder()
                .setSource(BlobId.of(TEST_BUCKET, "src"))
                .setTarget(BlobId.of(TEST_BUCKET, "dst"))
                .setSourceOptions(Storage.BlobSourceOption.generationMatch(7L))
                .setTargetOptions(Storage.BlobTargetOption.generationMatch(dstGeneration))
                .build());
  }

  @ParameterizedTest
  @MethodSource("channelOnlyUserProjectCases")
  void moveObject_channelOnlyUserProjects_omitsUserProject(String readProject, String writeProject)
      throws IOException {
    Storage mockStorage = moveObjectMockStorage();
    GcsReadOptions.Builder readBuilder = GcsReadOptions.builder();
    if (readProject != null) {
      readBuilder.setUserProjectId(readProject);
    }
    GcsWriteOptions.Builder writeBuilder = GcsWriteOptions.builder();
    if (writeProject != null) {
      writeBuilder.setUserProject(writeProject);
    }
    GcsClientOptions clientOptions =
        TEST_GCS_CLIENT_OPTIONS.toBuilder()
            .setGcsReadOptions(readBuilder.build())
            .setGcsWriteOptions(writeBuilder.build())
            .build();
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage, clientOptions);

    clientWithMock.moveObject(moveObjectId("src"), moveObjectId("dst"));

    assertThat(moveObjectCapturedRequest(mockStorage))
        .isEqualTo(
            Storage.MoveBlobRequest.newBuilder()
                .setSource(BlobId.of(TEST_BUCKET, "src"))
                .setTarget(BlobId.of(TEST_BUCKET, "dst"))
                .build());
  }

  @Test
  void moveObject_encryptionKeysConfigured_sendsNoKeyOptions() throws IOException {
    Storage mockStorage = moveObjectMockStorage();
    GcsClientOptions clientOptions =
        TEST_GCS_CLIENT_OPTIONS.toBuilder()
            .setGcsReadOptions(
                GcsReadOptions.builder()
                    .setDecryptionKey("MDEyMzQ1Njc4OUFCQ0RFRkdISUpLTE1OT1BRUlNUVVU=")
                    .build())
            .setGcsWriteOptions(
                GcsWriteOptions.builder().setEncryptionKey(TEST_ENCRYPTION_KEY).build())
            .build();
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage, clientOptions);

    clientWithMock.moveObject(moveObjectId("src"), moveObjectId("dst"));

    assertThat(moveObjectCapturedRequest(mockStorage))
        .isEqualTo(
            Storage.MoveBlobRequest.newBuilder()
                .setSource(BlobId.of(TEST_BUCKET, "src"))
                .setTarget(BlobId.of(TEST_BUCKET, "dst"))
                .build());
  }

  @Test
  void moveObject_clientUserProject_sendsClientUserProject() throws IOException {
    Storage mockStorage = moveObjectMockStorage();
    GcsClientOptions clientOptions =
        TEST_GCS_CLIENT_OPTIONS.toBuilder().setUserProject("client-project").build();
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage, clientOptions);

    clientWithMock.moveObject(moveObjectId("src"), moveObjectId("dst"));

    assertThat(moveObjectCapturedRequest(mockStorage))
        .isEqualTo(
            Storage.MoveBlobRequest.newBuilder()
                .setSource(BlobId.of(TEST_BUCKET, "src"))
                .setTarget(BlobId.of(TEST_BUCKET, "dst"))
                .setSourceOptions(Storage.BlobSourceOption.userProject("client-project"))
                .build());
  }

  @Test
  void moveObject_clientAndWriteUserProject_sendsClientUserProject() throws IOException {
    Storage mockStorage = moveObjectMockStorage();
    GcsClientOptions clientOptions =
        TEST_GCS_CLIENT_OPTIONS.toBuilder()
            .setUserProject("client-project")
            .setGcsWriteOptions(GcsWriteOptions.builder().setUserProject("write-project").build())
            .build();
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage, clientOptions);

    clientWithMock.moveObject(moveObjectId("src"), moveObjectId("dst"));

    assertThat(moveObjectCapturedRequest(mockStorage))
        .isEqualTo(
            Storage.MoveBlobRequest.newBuilder()
                .setSource(BlobId.of(TEST_BUCKET, "src"))
                .setTarget(BlobId.of(TEST_BUCKET, "dst"))
                .setSourceOptions(Storage.BlobSourceOption.userProject("client-project"))
                .build());
  }

  private static Stream<Arguments> channelOnlyUserProjectCases() {
    return Stream.of(
        Arguments.of("read-proj", "write-proj"),
        Arguments.of("read-proj", null),
        Arguments.of(null, "write-proj"));
  }

  private static Stream<Arguments> moveObjectInvalidArgumentCases() {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    GcsItemId otherBucketDstId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("dst").build();
    return Stream.of(
        Arguments.of(
            null, moveObjectId("dst"), NullPointerException.class, "srcId must not be null"),
        Arguments.of(
            moveObjectId("src"), null, NullPointerException.class, "dstId must not be null"),
        Arguments.of(
            bucketId,
            moveObjectId("dst"),
            IllegalArgumentException.class,
            "Expected a GCS object srcId"),
        Arguments.of(
            moveObjectId("src"),
            bucketId,
            IllegalArgumentException.class,
            "Expected a GCS object dstId"),
        Arguments.of(
            moveObjectId("src"),
            otherBucketDstId,
            IllegalArgumentException.class,
            "Cannot move objects across buckets"),
        Arguments.of(
            moveObjectId("src", 7L),
            moveObjectId("src"),
            IllegalArgumentException.class,
            "Move destination must be different from source"),
        Arguments.of(
            moveObjectId("src", 0L),
            moveObjectId("dst"),
            IllegalArgumentException.class,
            "Source generation must be positive but got: 0"),
        Arguments.of(
            moveObjectId("src", -1L),
            moveObjectId("dst"),
            IllegalArgumentException.class,
            "Source generation must be positive but got: -1"),
        Arguments.of(
            moveObjectId("src"),
            moveObjectId("dst", -1L),
            IllegalArgumentException.class,
            "Destination generation must not be negative but got: -1"));
  }

  @ParameterizedTest
  @MethodSource("moveObjectInvalidArgumentCases")
  void moveObject_invalidArguments_throwsWithoutCallingStorage(
      GcsItemId srcId,
      GcsItemId dstId,
      Class<? extends RuntimeException> expectedType,
      String expectedMessage) {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    RuntimeException e = assertThrows(expectedType, () -> clientWithMock.moveObject(srcId, dstId));

    assertThat(e).hasMessageThat().contains(expectedMessage);
    verify(mockStorage, never()).moveBlob(any(Storage.MoveBlobRequest.class));
  }

  @Test
  void moveObject_sourceNotFound_throwsFileNotFoundException() {
    StorageException notFound = new StorageException(404, "Not Found");
    GcsClientImpl clientWithMock = createClientWithMockStorage(moveObjectStorageThrowing(notFound));

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class,
            () -> clientWithMock.moveObject(moveObjectId("src"), moveObjectId("dst")));

    assertFileNotFoundException(e, moveObjectId("src"));
    assertThat(e).hasCauseThat().isSameInstanceAs(notFound);
  }

  @ParameterizedTest
  @ValueSource(ints = {401, 403})
  void moveObject_accessDenied_throwsAccessDeniedException(int code) {
    StorageException denied = new StorageException(code, "Access denied");
    GcsClientImpl clientWithMock = createClientWithMockStorage(moveObjectStorageThrowing(denied));

    AccessDeniedException e =
        assertThrows(
            AccessDeniedException.class,
            () -> clientWithMock.moveObject(moveObjectId("src"), moveObjectId("dst")));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/src");
    assertThat(e).hasCauseThat().isSameInstanceAs(denied);
  }

  @Test
  void moveObject_destinationExistsWithZeroDestinationGeneration_throwsFileAlreadyExists() {
    StorageException preconditionFailed = new StorageException(412, "Precondition Failed");
    GcsClientImpl clientWithMock =
        createClientWithMockStorage(moveObjectStorageThrowing(preconditionFailed));

    FileAlreadyExistsException e =
        assertThrows(
            FileAlreadyExistsException.class,
            () -> clientWithMock.moveObject(moveObjectId("src"), moveObjectId("dst", 0L)));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/dst");
    assertThat(e.getReason()).isEqualTo("Move destination already exists");
    assertThat(e).hasCauseThat().isSameInstanceAs(preconditionFailed);
  }

  private static Stream<Arguments> moveObjectOtherPreconditionCases() {
    return Stream.of(
        Arguments.of(moveObjectId("src", 7L), moveObjectId("dst", 0L)),
        Arguments.of(moveObjectId("src"), moveObjectId("dst", 5L)));
  }

  @ParameterizedTest
  @MethodSource("moveObjectOtherPreconditionCases")
  void moveObject_otherPreconditionFailure_throwsIOException(GcsItemId srcId, GcsItemId dstId) {
    StorageException preconditionFailed = new StorageException(412, "Precondition Failed");
    GcsClientImpl clientWithMock =
        createClientWithMockStorage(moveObjectStorageThrowing(preconditionFailed));

    IOException e = assertThrows(IOException.class, () -> clientWithMock.moveObject(srcId, dstId));

    assertThat(e.getClass()).isEqualTo(IOException.class);
    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Failed to move gs://"
                + TEST_BUCKET
                + "/src to gs://"
                + TEST_BUCKET
                + "/dst: generation precondition failed");
    assertThat(e).hasCauseThat().isSameInstanceAs(preconditionFailed);
  }

  @Test
  void moveObject_conflict_throwsIOExceptionNotFileAlreadyExists() {
    StorageException conflict = new StorageException(409, "Conflict");
    GcsClientImpl clientWithMock = createClientWithMockStorage(moveObjectStorageThrowing(conflict));

    IOException e =
        assertThrows(
            IOException.class,
            () -> clientWithMock.moveObject(moveObjectId("src"), moveObjectId("dst", 0L)));

    assertThat(e.getClass()).isEqualTo(IOException.class);
    assertThat(e)
        .hasMessageThat()
        .isEqualTo("Failed to move gs://" + TEST_BUCKET + "/src to gs://" + TEST_BUCKET + "/dst");
    assertThat(e).hasCauseThat().isSameInstanceAs(conflict);
  }

  @Test
  void moveObject_serverError_throwsIOExceptionWithCause() {
    StorageException serverError = new StorageException(500, "Internal Error");
    GcsClientImpl clientWithMock =
        createClientWithMockStorage(moveObjectStorageThrowing(serverError));

    IOException e =
        assertThrows(
            IOException.class,
            () -> clientWithMock.moveObject(moveObjectId("src"), moveObjectId("dst")));

    assertThat(e.getClass()).isEqualTo(IOException.class);
    assertThat(e)
        .hasMessageThat()
        .isEqualTo("Failed to move gs://" + TEST_BUCKET + "/src to gs://" + TEST_BUCKET + "/dst");
    assertThat(e).hasCauseThat().isSameInstanceAs(serverError);
  }

  @Test
  void moveObject_defaultInterfaceMethod_throwsUnsupportedOperationException() {
    GcsClient minimalClient = mock(GcsClient.class, Answers.CALLS_REAL_METHODS);

    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class,
            () -> minimalClient.moveObject(moveObjectId("src"), moveObjectId("dst")));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo("moveObject is not implemented by " + minimalClient.getClass().getName());
  }

  private static GcsItemId moveObjectId(String objectName) {
    return GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(objectName).build();
  }

  private static GcsItemId moveObjectId(String objectName, long generation) {
    return GcsItemId.builder()
        .setBucketName(TEST_BUCKET)
        .setObjectName(objectName)
        .setContentGeneration(generation)
        .build();
  }

  private static Storage moveObjectMockStorage() {
    Storage mockStorage = mock(Storage.class);
    Blob movedBlob = createMockBlob(TEST_BUCKET, "dst");
    when(mockStorage.moveBlob(any(Storage.MoveBlobRequest.class))).thenReturn(movedBlob);
    return mockStorage;
  }

  private static Storage moveObjectStorageThrowing(StorageException exception) {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.moveBlob(any(Storage.MoveBlobRequest.class))).thenThrow(exception);
    return mockStorage;
  }

  private static Storage.MoveBlobRequest moveObjectCapturedRequest(Storage mockStorage) {
    ArgumentCaptor<Storage.MoveBlobRequest> requestCaptor =
        ArgumentCaptor.forClass(Storage.MoveBlobRequest.class);
    verify(mockStorage).moveBlob(requestCaptor.capture());
    return requestCaptor.getValue();
  }

  @Test
  void createEmptyObject_success() throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("dir/").build();

    clientWithMock.createEmptyObject(itemId);

    verify(mockStorage)
        .create(
            eq(
                BlobInfo.newBuilder(BlobId.of(TEST_BUCKET_NAME, "dir/"))
                    .setContentType("application/octet-stream")
                    .build()),
            eq(Storage.BlobTargetOption.disableGzipContent()),
            eq(Storage.BlobTargetOption.doesNotExist()));
  }

  @Test
  void createEmptyObject_inheritsEncryptionAndUserProjectFromClientWriteOptions()
      throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsWriteOptions configuredWriteOptions =
        GcsWriteOptions.builder()
            .setKmsKeyName("client-kms-key")
            .setEncryptionKey(TEST_ENCRYPTION_KEY)
            .setUserProject("client-user-project")
            .setOverwriteExisting(false)
            .setChecksumValidationEnabled(true)
            .setContentType("text/plain")
            .build();
    GcsClientOptions clientOptions =
        TEST_GCS_CLIENT_OPTIONS.toBuilder().setGcsWriteOptions(configuredWriteOptions).build();
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage, clientOptions);
    GcsItemId fileItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName(TEST_OBJECT_ID).build();

    clientWithMock.createEmptyObject(fileItemId);

    verify(mockStorage)
        .create(
            eq(
                BlobInfo.newBuilder(BlobId.of(TEST_BUCKET_NAME, TEST_OBJECT_ID))
                    .setContentType("application/octet-stream")
                    .build()),
            eq(Storage.BlobTargetOption.disableGzipContent()),
            eq(Storage.BlobTargetOption.kmsKeyName("client-kms-key")),
            eq(Storage.BlobTargetOption.encryptionKey(TEST_ENCRYPTION_KEY)),
            eq(Storage.BlobTargetOption.userProject("client-user-project")));
  }

  @Test
  void createEmptyObject_conflict_throwsFileAlreadyExistsException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId dirItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("dir/").build();
    when(mockStorage.create(any(BlobInfo.class), any(Storage.BlobTargetOption[].class)))
        .thenThrow(new StorageException(409, "Object already exists"));

    FileAlreadyExistsException e =
        assertThrows(
            FileAlreadyExistsException.class, () -> clientWithMock.createEmptyObject(dirItemId));
    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET_NAME + "/dir/");
    verify(mockStorage, never()).get(any(BlobId.class), any(Storage.BlobGetOption[].class));
  }

  @Test
  void createEmptyObject_nonDirectoryPreconditionFailed_throwsFileAlreadyExistsException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId fileItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName(TEST_OBJECT_ID).build();
    GcsWriteOptions noOverwriteOptions =
        GcsWriteOptions.builder().setOverwriteExisting(false).build();
    when(mockStorage.create(any(BlobInfo.class), any(Storage.BlobTargetOption[].class)))
        .thenThrow(new StorageException(412, "Precondition Failed"));

    FileAlreadyExistsException e =
        assertThrows(
            FileAlreadyExistsException.class,
            () -> clientWithMock.createEmptyObject(fileItemId, noOverwriteOptions));
    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET_NAME + "/" + TEST_OBJECT_ID);
    verify(mockStorage, never()).get(any(BlobId.class), any(Storage.BlobGetOption[].class));
  }

  @Test
  void createEmptyObject_filePreconditionFailedWhenOverwriteAllowed_throwsIOException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId fileItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName(TEST_OBJECT_ID).build();
    when(mockStorage.create(any(BlobInfo.class), any(Storage.BlobTargetOption[].class)))
        .thenThrow(new StorageException(412, "Precondition Failed"));

    IOException fileException =
        assertThrows(IOException.class, () -> clientWithMock.createEmptyObject(fileItemId));

    assertThat(fileException).isNotInstanceOf(FileAlreadyExistsException.class);
    verify(mockStorage, never()).get(any(BlobId.class), any(Storage.BlobGetOption[].class));
  }

  @Test
  void createEmptyObject_directoryWithGenerationPreconditionFailed_throwsIOException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId dirItemIdWithGen =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET_NAME)
            .setObjectName("dir/")
            .setContentGeneration(TEST_CONTENT_GENERATION)
            .build();
    when(mockStorage.create(any(BlobInfo.class), any(Storage.BlobTargetOption[].class)))
        .thenThrow(new StorageException(412, "Precondition Failed"));

    IOException dirGenException =
        assertThrows(IOException.class, () -> clientWithMock.createEmptyObject(dirItemIdWithGen));

    assertThat(dirGenException).isNotInstanceOf(FileAlreadyExistsException.class);
    verify(mockStorage, never()).get(any(BlobId.class), any(Storage.BlobGetOption[].class));
  }

  @Test
  void createEmptyObject_whenOverwriteFalseAndGenerationPresent_usesDoesNotExist()
      throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId itemIdWithGen =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET_NAME)
            .setObjectName(TEST_DIR)
            .setContentGeneration(TEST_CONTENT_GENERATION)
            .build();
    GcsWriteOptions noOverwriteOptions =
        GcsWriteOptions.builder().setOverwriteExisting(false).build();

    clientWithMock.createEmptyObject(itemIdWithGen, noOverwriteOptions);

    verify(mockStorage)
        .create(
            eq(
                BlobInfo.newBuilder(BlobId.of(TEST_BUCKET_NAME, TEST_DIR))
                    .setContentType("application/octet-stream")
                    .build()),
            eq(Storage.BlobTargetOption.disableGzipContent()),
            eq(Storage.BlobTargetOption.doesNotExist()));
  }

  @Test
  void createEmptyObject_fileWhenOverwriteFalseAndGenerationPresent_usesDoesNotExist()
      throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId fileItemIdWithGen =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET_NAME)
            .setObjectName(TEST_OBJECT_ID)
            .setContentGeneration(TEST_CONTENT_GENERATION)
            .build();
    GcsWriteOptions noOverwriteOptions =
        GcsWriteOptions.builder().setOverwriteExisting(false).build();

    clientWithMock.createEmptyObject(fileItemIdWithGen, noOverwriteOptions);

    // Exactly these two options: the generation of the ID is not sent as a precondition.
    verify(mockStorage)
        .create(
            eq(
                BlobInfo.newBuilder(BlobId.of(TEST_BUCKET_NAME, TEST_OBJECT_ID))
                    .setContentType("application/octet-stream")
                    .build()),
            eq(Storage.BlobTargetOption.disableGzipContent()),
            eq(Storage.BlobTargetOption.doesNotExist()));
  }

  @Test
  void createEmptyObject_directoryPreconditionFailedWhenObjectDoesNotExist_throwsIOException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    when(mockStorage.create(any(BlobInfo.class), any(Storage.BlobTargetOption[].class)))
        .thenThrow(new StorageException(412, "Precondition Failed (e.g. CMEK policy)"));
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET_NAME, TEST_DIR)), any(Storage.BlobGetOption[].class)))
        .thenReturn(null);

    IOException e =
        assertThrows(IOException.class, () -> clientWithMock.createEmptyObject(TEST_DIR_ITEM_ID));

    assertThat(e).isNotInstanceOf(FileAlreadyExistsException.class);
    assertThat(e).hasMessageThat().contains("Failed to create empty object");
    verify(mockStorage, times(1))
        .get(eq(BlobId.of(TEST_BUCKET_NAME, TEST_DIR)), any(Storage.BlobGetOption[].class));
  }

  @Test
  void createEmptyObject_storageException_throwsIOException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("dir/").build();
    when(mockStorage.create(any(BlobInfo.class), any(Storage.BlobTargetOption[].class)))
        .thenThrow(new StorageException(500, "Internal Server Error"));

    assertThrows(IOException.class, () -> clientWithMock.createEmptyObject(itemId));
  }

  @Test
  void createEmptyObject_withOptionsAndGeneration_setsBlobInfoAndTargetOptions()
      throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId itemIdWithGen =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET_NAME)
            .setObjectName(TEST_DIR)
            .setContentGeneration(TEST_CONTENT_GENERATION)
            .build();
    GcsWriteOptions options =
        GcsWriteOptions.builder()
            .setDisableGzipContent(true)
            .setOverwriteExisting(true)
            .setContentType(TEST_DIRECTORY_CONTENT_TYPE)
            .setContentEncoding(TEST_CONTENT_ENCODING)
            .setMetadata(ImmutableMap.of("key", "val".getBytes(StandardCharsets.UTF_8)))
            .setKmsKeyName("test-kms-key")
            .setEncryptionKey(TEST_ENCRYPTION_KEY)
            .setUserProject("test-user-project")
            .build();

    clientWithMock.createEmptyObject(itemIdWithGen, options);

    verify(mockStorage)
        .create(
            eq(
                BlobInfo.newBuilder(BlobId.of(TEST_BUCKET_NAME, TEST_DIR))
                    .setContentType(TEST_DIRECTORY_CONTENT_TYPE)
                    .setContentEncoding(TEST_CONTENT_ENCODING)
                    .setMetadata(ImmutableMap.of("key", "dmFs"))
                    .build()),
            eq(Storage.BlobTargetOption.disableGzipContent()),
            eq(Storage.BlobTargetOption.generationMatch(TEST_CONTENT_GENERATION)),
            eq(Storage.BlobTargetOption.kmsKeyName("test-kms-key")),
            eq(Storage.BlobTargetOption.encryptionKey(TEST_ENCRYPTION_KEY)),
            eq(Storage.BlobTargetOption.userProject("test-user-project")));
  }

  @Test
  void createEmptyObject_withOptionsWithoutGeneration_setsBlobInfoAndTargetOptions()
      throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId itemIdObj =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName(TEST_OBJECT_ID).build();
    GcsWriteOptions options =
        GcsWriteOptions.builder()
            .setDisableGzipContent(true)
            .setOverwriteExisting(true)
            .setContentType(TEST_DIRECTORY_CONTENT_TYPE)
            .setContentEncoding(TEST_CONTENT_ENCODING)
            .setMetadata(ImmutableMap.of("key", "val".getBytes(StandardCharsets.UTF_8)))
            .setKmsKeyName("test-kms-key")
            .setEncryptionKey(TEST_ENCRYPTION_KEY)
            .setUserProject("test-user-project")
            .build();

    clientWithMock.createEmptyObject(itemIdObj, options);

    verify(mockStorage)
        .create(
            eq(
                BlobInfo.newBuilder(BlobId.of(TEST_BUCKET_NAME, TEST_OBJECT_ID))
                    .setContentType(TEST_DIRECTORY_CONTENT_TYPE)
                    .setContentEncoding(TEST_CONTENT_ENCODING)
                    .setMetadata(ImmutableMap.of("key", "dmFs"))
                    .build()),
            eq(Storage.BlobTargetOption.disableGzipContent()),
            eq(Storage.BlobTargetOption.kmsKeyName("test-kms-key")),
            eq(Storage.BlobTargetOption.encryptionKey(TEST_ENCRYPTION_KEY)),
            eq(Storage.BlobTargetOption.userProject("test-user-project")));
  }

  @Test
  void createEmptyObject_nullOptions_throwsNullPointerException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    assertThrows(
        NullPointerException.class, () -> clientWithMock.createEmptyObject(TEST_DIR_ITEM_ID, null));
  }

  @ParameterizedTest
  @ValueSource(ints = {408, 412, 429, 500, 502, 503, 504})
  void createEmptyObject_ignoreExceptionWhenMarkerAlreadyExists_success(int statusCode)
      throws IOException {
    Storage mockStorage = mock(Storage.class);
    Blob mockBlob = mock(Blob.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    when(mockBlob.getSize()).thenReturn(0L);
    when(mockStorage.create(any(BlobInfo.class), any(Storage.BlobTargetOption[].class)))
        .thenThrow(new StorageException(statusCode, "Simulated error"));
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET_NAME, TEST_DIR)),
            eq(Storage.BlobGetOption.fields(Storage.BlobField.SIZE))))
        .thenReturn(mockBlob);

    clientWithMock.createEmptyObject(TEST_DIR_ITEM_ID);

    verify(mockStorage).create(any(BlobInfo.class), any(Storage.BlobTargetOption[].class));
    verify(mockStorage, times(1))
        .get(
            eq(BlobId.of(TEST_BUCKET_NAME, TEST_DIR)),
            eq(Storage.BlobGetOption.fields(Storage.BlobField.SIZE)));
  }

  @Test
  void createEmptyObject_directoryConflictWithNullSizeBlob_treatsAsZeroByteAndSucceeds()
      throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    Blob existingBlob = mock(Blob.class);
    when(existingBlob.getSize()).thenReturn(null);
    when(mockStorage.create(any(BlobInfo.class), any(Storage.BlobTargetOption[].class)))
        .thenThrow(new StorageException(412, "Precondition Failed"));
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET_NAME, TEST_DIR)), any(Storage.BlobGetOption[].class)))
        .thenReturn(existingBlob);
    clientWithMock.createEmptyObject(TEST_DIR_ITEM_ID);

    verify(mockStorage)
        .get(eq(BlobId.of(TEST_BUCKET_NAME, TEST_DIR)), any(Storage.BlobGetOption[].class));
  }

  private static Stream<Arguments> rapidCreateEmptyObjectPreconditionCases() {
    GcsItemId fileItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName(TEST_OBJECT_ID).build();
    GcsItemId fileWithGen =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET_NAME)
            .setObjectName(TEST_OBJECT_ID)
            .setContentGeneration(TEST_CONTENT_GENERATION)
            .build();
    GcsWriteOptions defaultOptions = GcsWriteOptions.builder().build();
    GcsWriteOptions noOverwriteOptions =
        GcsWriteOptions.builder().setOverwriteExisting(false).build();

    return Stream.of(
        // 1. Directory, no generation -> doesNotExist
        Arguments.of(
            TEST_DIR_ITEM_ID,
            defaultOptions,
            BlobId.of(TEST_BUCKET_NAME, TEST_DIR),
            new Storage.BlobWriteOption[] {
              Storage.BlobWriteOption.doesNotExist(), Storage.BlobWriteOption.disableGzipContent()
            }),
        // 2. File, no generation, overwriteExisting=false -> doesNotExist
        Arguments.of(
            fileItemId,
            noOverwriteOptions,
            BlobId.of(TEST_BUCKET_NAME, TEST_OBJECT_ID),
            new Storage.BlobWriteOption[] {
              Storage.BlobWriteOption.doesNotExist(), Storage.BlobWriteOption.disableGzipContent()
            }),
        // 3. File, no generation, overwriteExisting=true (default) -> no generation precondition
        Arguments.of(
            fileItemId,
            defaultOptions,
            BlobId.of(TEST_BUCKET_NAME, TEST_OBJECT_ID),
            new Storage.BlobWriteOption[] {Storage.BlobWriteOption.disableGzipContent()}),
        // 4. Generation set, overwriteExisting=true (default) -> generationMatch
        Arguments.of(
            fileWithGen,
            defaultOptions,
            BlobId.of(TEST_BUCKET_NAME, TEST_OBJECT_ID),
            new Storage.BlobWriteOption[] {
              Storage.BlobWriteOption.generationMatch(TEST_CONTENT_GENERATION),
              Storage.BlobWriteOption.disableGzipContent()
            }),
        // 5. Generation set, overwriteExisting=false -> doesNotExist
        Arguments.of(
            fileWithGen,
            noOverwriteOptions,
            BlobId.of(TEST_BUCKET_NAME, TEST_OBJECT_ID),
            new Storage.BlobWriteOption[] {
              Storage.BlobWriteOption.doesNotExist(), Storage.BlobWriteOption.disableGzipContent()
            }));
  }

  @ParameterizedTest
  @MethodSource("rapidCreateEmptyObjectPreconditionCases")
  void createEmptyObject_rapidStorageClass_usesAppendableUploadWithMatchingPreconditions(
      GcsItemId itemId,
      GcsWriteOptions writeOptions,
      BlobId expectedBlobId,
      Storage.BlobWriteOption[] expectedWriteOptions)
      throws IOException {
    Storage mockStorage = mock(Storage.class);
    Bucket mockBucket = mock(Bucket.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    BlobAppendableUpload mockUpload = mock(BlobAppendableUpload.class);
    AppendableUploadWriteableByteChannel mockChannel =
        mock(AppendableUploadWriteableByteChannel.class);
    when(mockBucket.getStorageClass()).thenReturn(StorageClass.valueOf(RAPID_STORAGE_CLASS));
    doReturn(mockBucket).when(mockStorage).get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class));
    when(mockStorage.blobAppendableUpload(
            any(BlobInfo.class),
            any(BlobAppendableUploadConfig.class),
            any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockUpload);
    when(mockUpload.open()).thenReturn(mockChannel);

    clientWithMock.createEmptyObject(itemId, writeOptions);

    ArgumentCaptor<Storage.BlobWriteOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.BlobWriteOption[].class);
    verify(mockStorage)
        .blobAppendableUpload(
            eq(
                BlobInfo.newBuilder(expectedBlobId)
                    .setContentType("application/octet-stream")
                    .build()),
            any(BlobAppendableUploadConfig.class),
            optionsCaptor.capture());
    assertThat(optionsCaptor.getValue()).asList().containsExactlyElementsIn(expectedWriteOptions);
    verify(mockChannel).write(any(java.nio.ByteBuffer.class));
    verify(mockChannel).finalizeAndClose();
  }

  @Test
  void createEmptyObject_withUserProject_forwardsUserProjectOnLookupAfterFailedCreate()
      throws IOException {
    Storage mockStorage = mock(Storage.class);
    Blob mockBlob = mock(Blob.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsWriteOptions options = GcsWriteOptions.builder().setUserProject("test-user-project").build();
    when(mockBlob.getSize()).thenReturn(0L);
    when(mockStorage.create(any(BlobInfo.class), any(Storage.BlobTargetOption[].class)))
        .thenThrow(new StorageException(412, "Precondition Failed"));
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET_NAME, TEST_DIR)),
            eq(Storage.BlobGetOption.fields(Storage.BlobField.SIZE)),
            eq(Storage.BlobGetOption.userProject("test-user-project"))))
        .thenReturn(mockBlob);

    clientWithMock.createEmptyObject(TEST_DIR_ITEM_ID, options);

    verify(mockStorage, times(1))
        .get(
            eq(BlobId.of(TEST_BUCKET_NAME, TEST_DIR)),
            eq(Storage.BlobGetOption.fields(Storage.BlobField.SIZE)),
            eq(Storage.BlobGetOption.userProject("test-user-project")));
  }

  @Test
  void createEmptyObject_rapidStorageClass_ignores412WhenZeroByteMarkerExists() throws IOException {
    Storage mockStorage = mock(Storage.class);
    Bucket mockBucket = mock(Bucket.class);
    Blob mockBlob = mock(Blob.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    BlobAppendableUpload mockUpload = mock(BlobAppendableUpload.class);
    when(mockBucket.getStorageClass()).thenReturn(StorageClass.valueOf(RAPID_STORAGE_CLASS));
    doReturn(mockBucket).when(mockStorage).get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class));
    when(mockStorage.blobAppendableUpload(
            any(BlobInfo.class),
            any(BlobAppendableUploadConfig.class),
            any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockUpload);
    when(mockUpload.open())
        .thenThrow(new IOException(new StorageException(412, "Precondition Failed")));
    when(mockBlob.getSize()).thenReturn(0L);
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET_NAME, TEST_DIR)), any(Storage.BlobGetOption[].class)))
        .thenReturn(mockBlob);

    clientWithMock.createEmptyObject(TEST_DIR_ITEM_ID);

    verify(mockStorage, times(1))
        .get(eq(BlobId.of(TEST_BUCKET_NAME, TEST_DIR)), any(Storage.BlobGetOption[].class));
  }

  @Test
  void createEmptyObject_nonEmptyObjectExistsDuringVerification_doesNotIgnoreException() {
    Storage mockStorage = mock(Storage.class);
    Blob mockBlob = mock(Blob.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    when(mockBlob.getSize()).thenReturn(10L);
    when(mockStorage.create(any(BlobInfo.class), any(Storage.BlobTargetOption[].class)))
        .thenThrow(new StorageException(412, "Precondition Failed"));
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET_NAME, TEST_DIR)), any(Storage.BlobGetOption[].class)))
        .thenReturn(mockBlob);

    FileAlreadyExistsException e =
        assertThrows(
            FileAlreadyExistsException.class,
            () -> clientWithMock.createEmptyObject(TEST_DIR_ITEM_ID));
    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
  }

  @Test
  void createEmptyObject_readErrorDuringVerification_throwsVerificationErrorWithContext() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    StorageException originalException = new StorageException(429, "Rate limit exceeded");
    StorageException getException = new StorageException(403, "Permission Denied");
    when(mockStorage.create(any(BlobInfo.class), any(Storage.BlobTargetOption[].class)))
        .thenThrow(originalException);
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET_NAME, TEST_DIR)), any(Storage.BlobGetOption[].class)))
        .thenThrow(getException);

    IOException e =
        assertThrows(IOException.class, () -> clientWithMock.createEmptyObject(TEST_DIR_ITEM_ID));

    assertThat(e).hasMessageThat().contains("Failed to verify existence of 0-byte object");
    assertThat(e).hasCauseThat().isEqualTo(originalException);
    assertThat(e.getCause().getSuppressed()).asList().containsExactly(getException);
  }

  @Test
  void createEmptyObject_rapidStorageClass_unwrapsStorageExceptionFromUpload() throws IOException {
    Storage mockStorage = mock(Storage.class);
    Bucket mockBucket = mock(Bucket.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    when(mockBucket.getStorageClass()).thenReturn(StorageClass.valueOf(RAPID_STORAGE_CLASS));
    doReturn(mockBucket).when(mockStorage).get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class));
    BlobAppendableUpload mockUpload = mock(BlobAppendableUpload.class);
    when(mockStorage.blobAppendableUpload(
            any(BlobInfo.class),
            any(BlobAppendableUploadConfig.class),
            any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockUpload);
    StorageException storageEx = new StorageException(500, "Internal Error");
    when(mockUpload.open()).thenThrow(new IOException(storageEx));

    IOException e =
        assertThrows(IOException.class, () -> clientWithMock.createEmptyObject(TEST_DIR_ITEM_ID));

    assertThat(e.getCause()).isEqualTo(storageEx);
  }

  @Test
  void createEmptyObject_rapidStorageClass_rethrowsIOExceptionFromUpload() throws IOException {
    Storage mockStorage = mock(Storage.class);
    Bucket mockBucket = mock(Bucket.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    when(mockBucket.getStorageClass()).thenReturn(StorageClass.valueOf(RAPID_STORAGE_CLASS));
    doReturn(mockBucket).when(mockStorage).get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class));
    BlobAppendableUpload mockUpload = mock(BlobAppendableUpload.class);
    when(mockStorage.blobAppendableUpload(
            any(BlobInfo.class),
            any(BlobAppendableUploadConfig.class),
            any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockUpload);
    IOException ioEx = new IOException("Socket closed");
    when(mockUpload.open()).thenThrow(ioEx);

    IOException e =
        assertThrows(IOException.class, () -> clientWithMock.createEmptyObject(TEST_DIR_ITEM_ID));

    assertThat(e).isEqualTo(ioEx);
  }

  @Test
  void createEmptyObject_rapidStorageClass_finalizeAndCloseThrows412_ignoresWhenZeroByteExists()
      throws IOException {
    Storage mockStorage = mock(Storage.class);
    Bucket mockBucket = mock(Bucket.class);
    Blob mockBlob = mock(Blob.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    BlobAppendableUpload mockUpload = mock(BlobAppendableUpload.class);
    AppendableUploadWriteableByteChannel mockChannel =
        mock(AppendableUploadWriteableByteChannel.class);
    when(mockBucket.getStorageClass()).thenReturn(StorageClass.valueOf(RAPID_STORAGE_CLASS));
    doReturn(mockBucket).when(mockStorage).get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class));
    when(mockStorage.blobAppendableUpload(
            any(BlobInfo.class),
            any(BlobAppendableUploadConfig.class),
            any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockUpload);
    when(mockUpload.open()).thenReturn(mockChannel);
    doThrow(new IOException("Stream failed", new StorageException(412, "Precondition Failed")))
        .when(mockChannel)
        .finalizeAndClose();
    when(mockBlob.getSize()).thenReturn(0L);
    when(mockStorage.get(
            eq(BlobId.of(TEST_BUCKET_NAME, TEST_DIR)), any(Storage.BlobGetOption[].class)))
        .thenReturn(mockBlob);

    clientWithMock.createEmptyObject(TEST_DIR_ITEM_ID);

    verify(mockStorage, times(1))
        .get(eq(BlobId.of(TEST_BUCKET_NAME, TEST_DIR)), any(Storage.BlobGetOption[].class));
  }

  @Test
  void createEmptyObject_rapidStorageClass_openThrowsUnchecked412_throwsFileAlreadyExists()
      throws IOException {
    Storage mockStorage = mock(Storage.class);
    Bucket mockBucket = mock(Bucket.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    BlobAppendableUpload mockUpload = mock(BlobAppendableUpload.class);
    GcsItemId fileItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName(TEST_OBJECT_ID).build();
    GcsWriteOptions noOverwriteOptions =
        GcsWriteOptions.builder().setOverwriteExisting(false).build();
    StorageException storageEx = new StorageException(412, "Precondition Failed");
    when(mockBucket.getStorageClass()).thenReturn(StorageClass.valueOf(RAPID_STORAGE_CLASS));
    doReturn(mockBucket).when(mockStorage).get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class));
    when(mockStorage.blobAppendableUpload(
            any(BlobInfo.class),
            any(BlobAppendableUploadConfig.class),
            any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockUpload);
    when(mockUpload.open()).thenThrow(storageEx);

    FileAlreadyExistsException e =
        assertThrows(
            FileAlreadyExistsException.class,
            () -> clientWithMock.createEmptyObject(fileItemId, noOverwriteOptions));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET_NAME + "/" + TEST_OBJECT_ID);
    assertThat(e).hasCauseThat().isSameInstanceAs(storageEx);
    verify(mockStorage, never()).get(any(BlobId.class), any(Storage.BlobGetOption[].class));
  }

  @Test
  void createEmptyObject_rapidStorageClass_finalizeAndCloseThrowsNonStorageCause_rethrowsSame()
      throws IOException {
    Storage mockStorage = mock(Storage.class);
    Bucket mockBucket = mock(Bucket.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    BlobAppendableUpload mockUpload = mock(BlobAppendableUpload.class);
    AppendableUploadWriteableByteChannel mockChannel =
        mock(AppendableUploadWriteableByteChannel.class);
    IOException timeoutIoEx = new IOException("Timed out", new TimeoutException("Deadline"));
    when(mockBucket.getStorageClass()).thenReturn(StorageClass.valueOf(RAPID_STORAGE_CLASS));
    doReturn(mockBucket).when(mockStorage).get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class));
    when(mockStorage.blobAppendableUpload(
            any(BlobInfo.class),
            any(BlobAppendableUploadConfig.class),
            any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockUpload);
    when(mockUpload.open()).thenReturn(mockChannel);
    doThrow(timeoutIoEx).when(mockChannel).finalizeAndClose();

    IOException e =
        assertThrows(IOException.class, () -> clientWithMock.createEmptyObject(TEST_DIR_ITEM_ID));

    assertThat(e).isSameInstanceAs(timeoutIoEx);
    verify(mockStorage, never()).get(any(BlobId.class), any(Storage.BlobGetOption[].class));
  }

  @Test
  void createFolder_success() throws IOException {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("dir/").build();
    CreateFolderRequest expectedRequest =
        CreateFolderRequest.newBuilder()
            .setParent("projects/_/buckets/" + TEST_BUCKET_NAME)
            .setFolderId("dir")
            .setRecursive(true)
            .build();

    clientWithMockControl.createFolder(itemId, true);

    verify(mockControlClient).createFolder(expectedRequest);
  }

  @Test
  void createFolder_emptyFolderName_throwsIllegalArgumentException() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("/").build();

    assertThrows(
        IllegalArgumentException.class, () -> clientWithMockControl.createFolder(itemId, true));
  }

  @Test
  void createFolder_alreadyExists_throwsFileAlreadyExistsException() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("dir/").build();
    AlreadyExistsException alreadyExistsException = mock(AlreadyExistsException.class);
    when(mockControlClient.createFolder(any(CreateFolderRequest.class)))
        .thenThrow(alreadyExistsException);

    FileAlreadyExistsException e =
        assertThrows(
            FileAlreadyExistsException.class,
            () -> clientWithMockControl.createFolder(itemId, true));
    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET_NAME + "/dir/");
  }

  @Test
  void createFolder_runtimeException_throwsIOException() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("dir/").build();
    when(mockControlClient.createFolder(any(CreateFolderRequest.class)))
        .thenThrow(new RuntimeException("RPC failure"));

    assertThrows(IOException.class, () -> clientWithMockControl.createFolder(itemId, true));
  }

  private static Stream<Arguments> verbatimFolderNames() {
    return Stream.of(
        Arguments.of("dir", "dir/"),
        Arguments.of("dir/", "dir/"),
        Arguments.of("a/b/", "a/b/"),
        Arguments.of(" dir/", " dir/"),
        Arguments.of("dir /", "dir /"),
        Arguments.of("a/ b/", "a/ b/"),
        Arguments.of(" /", " /"),
        Arguments.of("   ", "   /"),
        Arguments.of("x//", "x//"),
        Arguments.of("a//b", "a//b/"),
        Arguments.of("//", "//"));
  }

  @ParameterizedTest
  @MethodSource("verbatimFolderNames")
  void deleteFolder_folderName_sendsVerbatimResourceName(
      String objectName, String expectedFolderName) throws IOException {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    GcsItemId folderId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName(objectName).build();
    DeleteFolderRequest expectedRequest =
        DeleteFolderRequest.newBuilder()
            .setName("projects/_/buckets/" + TEST_BUCKET_NAME + "/folders/" + expectedFolderName)
            .build();

    clientWithMockControl.deleteFolder(folderId);

    verify(mockControlClient).deleteFolder(expectedRequest);
  }

  @Test
  void deleteFolder_notFound_returnsNormally() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    doThrow(mock(NotFoundException.class))
        .when(mockControlClient)
        .deleteFolder(any(DeleteFolderRequest.class));

    assertDoesNotThrow(() -> clientWithMockControl.deleteFolder(TEST_DIR_ITEM_ID));
  }

  @Test
  void deleteFolder_permissionDenied_throwsAccessDeniedException() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    PermissionDeniedException permissionDeniedException = mock(PermissionDeniedException.class);
    doThrow(permissionDeniedException)
        .when(mockControlClient)
        .deleteFolder(any(DeleteFolderRequest.class));

    AccessDeniedException e =
        assertThrows(
            AccessDeniedException.class,
            () -> clientWithMockControl.deleteFolder(TEST_DIR_ITEM_ID));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
    assertThat(e).hasCauseThat().isSameInstanceAs(permissionDeniedException);
    verify(mockControlClient, times(1)).deleteFolder(any(DeleteFolderRequest.class));
  }

  @Test
  void deleteFolder_unauthenticated_throwsAccessDeniedException() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    UnauthenticatedException unauthenticatedException = mock(UnauthenticatedException.class);
    doThrow(unauthenticatedException)
        .when(mockControlClient)
        .deleteFolder(any(DeleteFolderRequest.class));

    AccessDeniedException e =
        assertThrows(
            AccessDeniedException.class,
            () -> clientWithMockControl.deleteFolder(TEST_DIR_ITEM_ID));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
    assertThat(e).hasCauseThat().isSameInstanceAs(unauthenticatedException);
    verify(mockControlClient, times(1)).deleteFolder(any(DeleteFolderRequest.class));
  }

  @Test
  void deleteFolder_folderIdWithContentGeneration_sendsRequestWithoutGeneration()
      throws IOException {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    GcsItemId folderIdWithGeneration =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET_NAME)
            .setObjectName(TEST_DIR)
            .setContentGeneration(42L)
            .build();
    DeleteFolderRequest expectedRequest =
        DeleteFolderRequest.newBuilder()
            .setName("projects/_/buckets/" + TEST_BUCKET_NAME + "/folders/dir/")
            .build();

    clientWithMockControl.deleteFolder(folderIdWithGeneration);

    verify(mockControlClient).deleteFolder(expectedRequest);
  }

  @Test
  void deleteFolder_folderIdWithContentGenerationDenied_reportsFolderWithoutGeneration() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    GcsItemId folderIdWithGeneration =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET_NAME)
            .setObjectName(TEST_DIR)
            .setContentGeneration(42L)
            .build();
    doThrow(mock(PermissionDeniedException.class))
        .when(mockControlClient)
        .deleteFolder(any(DeleteFolderRequest.class));

    AccessDeniedException e =
        assertThrows(
            AccessDeniedException.class,
            () -> clientWithMockControl.deleteFolder(folderIdWithGeneration));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
  }

  @Test
  void deleteFolder_nonEmptyFailedPrecondition_throwsDirectoryNotEmptyExceptionWithCause() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    FailedPreconditionException folderNotEmptyException = mock(FailedPreconditionException.class);
    when(folderNotEmptyException.getMessage())
        .thenReturn("FAILED_PRECONDITION: The folder you tried to delete is not empty.");
    doThrow(folderNotEmptyException)
        .when(mockControlClient)
        .deleteFolder(any(DeleteFolderRequest.class));

    DirectoryNotEmptyException e =
        assertThrows(
            DirectoryNotEmptyException.class,
            () -> clientWithMockControl.deleteFolder(TEST_DIR_ITEM_ID));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
    assertThat(e).hasCauseThat().isSameInstanceAs(folderNotEmptyException);
    verify(mockControlClient, times(1)).deleteFolder(any(DeleteFolderRequest.class));
  }

  @Test
  void deleteFolder_otherFailedPrecondition_throwsIOExceptionWithCause() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    FailedPreconditionException otherPrecondition = mock(FailedPreconditionException.class);
    when(otherPrecondition.getMessage())
        .thenReturn("FAILED_PRECONDITION: Bucket does not have hierarchical namespace enabled.");
    doThrow(otherPrecondition).when(mockControlClient).deleteFolder(any(DeleteFolderRequest.class));

    IOException e =
        assertThrows(IOException.class, () -> clientWithMockControl.deleteFolder(TEST_DIR_ITEM_ID));

    assertThat(e).isNotInstanceOf(DirectoryNotEmptyException.class);
    assertThat(e)
        .hasMessageThat()
        .isEqualTo("Failed to delete folder: gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
    assertThat(e).hasCauseThat().isSameInstanceAs(otherPrecondition);
    verify(mockControlClient, times(1)).deleteFolder(any(DeleteFolderRequest.class));
  }

  @Test
  void deleteFolder_runtimeException_throwsIOExceptionWithCause() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    RuntimeException rpcFailure = new RuntimeException("RPC failure");
    doThrow(rpcFailure).when(mockControlClient).deleteFolder(any(DeleteFolderRequest.class));

    IOException e =
        assertThrows(IOException.class, () -> clientWithMockControl.deleteFolder(TEST_DIR_ITEM_ID));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo("Failed to delete folder: gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
    assertThat(e).hasCauseThat().isSameInstanceAs(rpcFailure);
    verify(mockControlClient, times(1)).deleteFolder(any(DeleteFolderRequest.class));
  }

  @Test
  void deleteFolder_nullFolderId_throwsNullPointerException() {
    NullPointerException e =
        assertThrows(NullPointerException.class, () -> gcsClient.deleteFolder(null));

    assertThat(e).hasMessageThat().isEqualTo("folderId must not be null");
  }

  @ParameterizedTest
  @MethodSource("deleteFolderInvalidFolderIdCases")
  void deleteFolder_invalidFolderId_throwsIllegalArgumentExceptionWithoutRpc(
      GcsItemId folderId, String expectedMessage) {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> clientWithMockControl.deleteFolder(folderId));

    assertThat(e).hasMessageThat().isEqualTo(expectedMessage);
    verify(mockControlClient, never()).deleteFolder(any(DeleteFolderRequest.class));
  }

  private static Stream<Arguments> deleteFolderInvalidFolderIdCases() {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build();
    return Stream.of(
        Arguments.of(bucketId, "Expected a folder itemId but got: " + bucketId),
        Arguments.of(GcsItemId.ROOT, "Expected a folder itemId but got: " + GcsItemId.ROOT),
        Arguments.of(
            GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("/").build(),
            "Folder name cannot be empty"));
  }

  @Test
  void deleteFolder_afterClose_propagatesIOExceptionDirectly() {
    GcsClientImpl localClient = createClientWithMockStorage(mock(Storage.class));
    localClient.close();

    IOException e =
        assertThrows(IOException.class, () -> localClient.deleteFolder(TEST_DIR_ITEM_ID));

    assertThat(e).hasMessageThat().isEqualTo("StorageControlClient is closed");
    assertThat(e).hasCauseThat().isNull();
  }

  @Test
  void deleteFolder_defaultMethodOnUnimplementedClient_throwsUnsupportedOperationException() {
    GcsClient minimalClient = mock(GcsClient.class, Answers.CALLS_REAL_METHODS);

    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class,
            () -> minimalClient.deleteFolder(TEST_DIR_ITEM_ID));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo("deleteFolder is not implemented by " + minimalClient.getClass().getName());
  }

  @ParameterizedTest
  @MethodSource("verbatimFolderNames")
  void deleteFolderRecursive_folderName_sendsVerbatimResourceName(
      String objectName, String expectedFolderName) throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    stubDeleteFolderRecursiveAsync(mockControlClient);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    GcsItemId folderId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName(objectName).build();
    DeleteFolderRecursiveRequest expectedRequest =
        DeleteFolderRecursiveRequest.newBuilder()
            .setName("projects/_/buckets/" + TEST_BUCKET_NAME + "/folders/" + expectedFolderName)
            .build();

    clientWithMockControl.deleteFolderRecursive(folderId);

    verify(mockControlClient).deleteFolderRecursiveAsync(expectedRequest);
  }

  @Test
  void deleteFolderRecursive_operationSucceeds_waitsForOperation() throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    when(future.get()).thenReturn(Empty.getDefaultInstance());
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID);

    verify(future).get();
    verify(future, never()).cancel(true);
  }

  @Test
  void deleteFolderRecursive_notFound_returnsNormally() throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    ExecutionException executionException = new ExecutionException(mock(NotFoundException.class));
    when(future.get()).thenThrow(executionException);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    assertDoesNotThrow(() -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));
  }

  @Test
  void deleteFolderRecursive_asyncCallThrowsNotFound_returnsNormally() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.deleteFolderRecursiveAsync(any(DeleteFolderRecursiveRequest.class)))
        .thenThrow(mock(NotFoundException.class));
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    assertDoesNotThrow(() -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));
  }

  @Test
  void deleteFolderRecursive_folderIdWithContentGeneration_ignoresGeneration() throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    when(future.get()).thenReturn(Empty.getDefaultInstance());
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    GcsItemId folderIdWithGeneration =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET_NAME)
            .setObjectName(TEST_DIR)
            .setContentGeneration(TEST_CONTENT_GENERATION)
            .build();
    DeleteFolderRecursiveRequest expectedRequest =
        DeleteFolderRecursiveRequest.newBuilder()
            .setName("projects/_/buckets/" + TEST_BUCKET_NAME + "/folders/" + TEST_DIR)
            .build();

    clientWithMockControl.deleteFolderRecursive(folderIdWithGeneration);

    verify(mockControlClient).deleteFolderRecursiveAsync(expectedRequest);
    verify(future).get();
  }

  @Test
  void deleteFolderRecursive_folderIdWithContentGenerationDenied_reportsFolderWithoutGeneration()
      throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    ExecutionException executionException =
        new ExecutionException(mock(PermissionDeniedException.class));
    when(future.get()).thenThrow(executionException);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    GcsItemId folderIdWithGeneration =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET_NAME)
            .setObjectName(TEST_DIR)
            .setContentGeneration(TEST_CONTENT_GENERATION)
            .build();

    AccessDeniedException e =
        assertThrows(
            AccessDeniedException.class,
            () -> clientWithMockControl.deleteFolderRecursive(folderIdWithGeneration));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
  }

  @Test
  void deleteFolderRecursive_folderIdWithContentGenerationOtherFailure_stripsGenerationFromError()
      throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    when(future.get()).thenThrow(new ExecutionException(new RuntimeException("RPC failure")));
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    GcsItemId folderIdWithGeneration =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET_NAME)
            .setObjectName(TEST_DIR)
            .setContentGeneration(TEST_CONTENT_GENERATION)
            .build();

    IOException e =
        assertThrows(
            IOException.class,
            () -> clientWithMockControl.deleteFolderRecursive(folderIdWithGeneration));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Failed to delete folder recursively: gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
  }

  @ParameterizedTest
  @ValueSource(classes = {PermissionDeniedException.class, UnauthenticatedException.class})
  void deleteFolderRecursive_accessDenied_throwsAccessDeniedException(
      Class<? extends Exception> exceptionClass) throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    Exception apiException = mock(exceptionClass);
    ExecutionException executionException = new ExecutionException(apiException);
    when(future.get()).thenThrow(executionException);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    AccessDeniedException e =
        assertThrows(
            AccessDeniedException.class,
            () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
    assertThat(e).hasCauseThat().isSameInstanceAs(apiException);
  }

  @ParameterizedTest
  @MethodSource("deleteFolderRecursiveOtherFailures")
  void deleteFolderRecursive_otherFailure_throwsIOExceptionWithCause(Exception failure)
      throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    ExecutionException executionException = new ExecutionException(failure);
    when(future.get()).thenThrow(executionException);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(
            IOException.class, () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));

    assertThat(e.getClass()).isEqualTo(IOException.class);
    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Failed to delete folder recursively: gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
    assertThat(e).hasCauseThat().isSameInstanceAs(failure);
  }

  @Test
  void deleteFolderRecursive_operationFailsWithError_rethrowsError() throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    NoSuchMethodError error = new NoSuchMethodError("linkage failure");
    ExecutionException executionException = new ExecutionException(error);
    when(future.get()).thenThrow(executionException);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    NoSuchMethodError e =
        assertThrows(
            NoSuchMethodError.class,
            () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));

    assertThat(e).isSameInstanceAs(error);
  }

  @Test
  void deleteFolderRecursive_operationFailsWithNonExceptionThrowable_throwsIOException()
      throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    Throwable throwable = new Throwable("non-exception failure");
    ExecutionException executionException = new ExecutionException(throwable);
    when(future.get()).thenThrow(executionException);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(
            IOException.class, () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Failed to delete folder recursively: gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
    assertThat(e).hasCauseThat().isSameInstanceAs(throwable);
  }

  @Test
  void deleteFolderRecursive_asyncCallThrows_throwsIOExceptionWithCause() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    RuntimeException failure = new RuntimeException("request rejected");
    when(mockControlClient.deleteFolderRecursiveAsync(any(DeleteFolderRecursiveRequest.class)))
        .thenThrow(failure);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(
            IOException.class, () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Failed to delete folder recursively: gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
    assertThat(e).hasCauseThat().isSameInstanceAs(failure);
  }

  @Test
  void deleteFolderRecursive_afterClose_propagatesIOExceptionDirectly() {
    GcsClientImpl localClient = createClientWithMockStorage(mock(Storage.class));
    localClient.close();

    IOException e =
        assertThrows(IOException.class, () -> localClient.deleteFolderRecursive(TEST_DIR_ITEM_ID));

    assertThat(e).hasMessageThat().isEqualTo("StorageControlClient is closed");
    assertThat(e).hasCauseThat().isNull();
  }

  @Test
  void deleteFolderRecursive_interruptedWhileWaiting_cancelsPollingAndThrowsInterruptedIOException()
      throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    InterruptedException interrupted = new InterruptedException("interrupted");
    when(future.get()).thenThrow(interrupted);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    InterruptedIOException e;
    boolean interruptFlagRestored;
    try {
      e =
          assertThrows(
              InterruptedIOException.class,
              () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));
    } finally {
      // Reads and clears the flag so that it does not leak into other tests.
      interruptFlagRestored = Thread.interrupted();
    }

    assertThat(interruptFlagRestored).isTrue();
    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Interrupted while waiting to delete folder recursively: gs://"
                + TEST_BUCKET_NAME
                + "/"
                + TEST_DIR
                + "; the delete may still complete on the server");
    assertThat(e).hasCauseThat().isSameInstanceAs(interrupted);
    verify(future).cancel(true);
  }

  @Test
  void
      deleteFolderRecursive_preInterruptedThread_throwsInterruptedIOExceptionWithoutSendingRequest() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    InterruptedIOException e;
    boolean interruptFlagKept;
    Thread.currentThread().interrupt();
    try {
      e =
          assertThrows(
              InterruptedIOException.class,
              () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));
    } finally {
      interruptFlagKept = Thread.interrupted();
    }

    assertThat(interruptFlagKept).isTrue();
    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Interrupted before deleting folder recursively: gs://"
                + TEST_BUCKET_NAME
                + "/"
                + TEST_DIR);
    assertThat(e).hasCauseThat().isNull();
    verify(mockControlClient, never())
        .deleteFolderRecursiveAsync(any(DeleteFolderRecursiveRequest.class));
  }

  @Test
  void deleteFolderRecursive_pollingThreadInterrupted_throwsIOExceptionWithoutInterruptingCaller() {
    String operationName = "projects/_/buckets/" + TEST_BUCKET_NAME + "/operations/delete-1";
    InterruptedException interrupted = new InterruptedException("polling thread interrupted");
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        deleteFolderRecursiveOperationFuture(
            deleteFolderRecursiveAcceptedOperation(operationName),
            ApiFutures.immediateFailedFuture(interrupted),
            snapshot -> Empty.getDefaultInstance());
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.deleteFolderRecursiveAsync(any(DeleteFolderRecursiveRequest.class)))
        .thenReturn(future);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e;
    boolean callerInterrupted;
    try {
      e =
          assertThrows(
              IOException.class,
              () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));
    } finally {
      // Reads and clears the flag so that it does not leak into other tests.
      callerInterrupted = Thread.interrupted();
    }

    assertThat(callerInterrupted).isFalse();
    assertThat(e.getClass()).isEqualTo(IOException.class);
    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Failed while polling recursive deletion of folder gs://"
                + TEST_BUCKET_NAME
                + "/"
                + TEST_DIR
                + "; the delete may still complete on the server (operation: "
                + operationName
                + ")");
    assertThat(e).hasCauseThat().isSameInstanceAs(interrupted);
  }

  @Test
  void deleteFolderRecursive_startRequestInterrupted_throwsIOExceptionWithoutInterruptingCaller() {
    InterruptedException interrupted = new InterruptedException("start interrupted");
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        deleteFolderRecursiveOperationFuture(
            ApiFutures.immediateFailedFuture(interrupted),
            ApiFutures.immediateFailedFuture(interrupted),
            snapshot -> Empty.getDefaultInstance());
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.deleteFolderRecursiveAsync(any(DeleteFolderRecursiveRequest.class)))
        .thenReturn(future);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e;
    boolean callerInterrupted;
    try {
      e =
          assertThrows(
              IOException.class,
              () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));
    } finally {
      // Reads and clears the flag so that it does not leak into other tests.
      callerInterrupted = Thread.interrupted();
    }

    assertThat(callerInterrupted).isFalse();
    assertThat(e.getClass()).isEqualTo(IOException.class);
    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Failed to delete folder recursively: gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
    assertThat(e).hasCauseThat().isSameInstanceAs(interrupted);
  }

  @Test
  void deleteFolderRecursive_cancelThrowsOnInterrupt_stillRestoresInterruptFlag() throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    RuntimeException cancelFailure = new RuntimeException("cancel failed");
    when(future.get()).thenThrow(new InterruptedException("interrupted"));
    when(future.cancel(true)).thenThrow(cancelFailure);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    RuntimeException e;
    boolean interruptFlagRestored;
    try {
      e =
          assertThrows(
              RuntimeException.class,
              () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));
    } finally {
      interruptFlagRestored = Thread.interrupted();
    }

    assertThat(e).isSameInstanceAs(cancelFailure);
    assertThat(interruptFlagRestored).isTrue();
  }

  @Test
  void deleteFolderRecursive_pollingFailsWithNotFound_throwsGenericIOExceptionNotNoOp() {
    NotFoundException notFound = mock(NotFoundException.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        deleteFolderRecursiveOperationFuture(
            ApiFutures.immediateFuture(mock(OperationSnapshot.class)),
            ApiFutures.immediateFailedFuture(notFound),
            snapshot -> Empty.getDefaultInstance());
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.deleteFolderRecursiveAsync(any(DeleteFolderRecursiveRequest.class)))
        .thenReturn(future);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(
            IOException.class, () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));

    assertThat(e.getClass()).isEqualTo(IOException.class);
    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Failed while polling recursive deletion of folder gs://"
                + TEST_BUCKET_NAME
                + "/"
                + TEST_DIR
                + "; the delete may still complete on the server");
    assertThat(e).hasCauseThat().isSameInstanceAs(notFound);
  }

  @Test
  void
      deleteFolderRecursive_pollingFailsWithPermissionDenied_throwsAccessDeniedWithPollingContext() {
    PermissionDeniedException permissionDenied = mock(PermissionDeniedException.class);
    when(permissionDenied.getMessage()).thenReturn("Permission denied");
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        deleteFolderRecursiveOperationFuture(
            ApiFutures.immediateFuture(mock(OperationSnapshot.class)),
            ApiFutures.immediateFailedFuture(permissionDenied),
            snapshot -> Empty.getDefaultInstance());
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.deleteFolderRecursiveAsync(any(DeleteFolderRecursiveRequest.class)))
        .thenReturn(future);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    AccessDeniedException e =
        assertThrows(
            AccessDeniedException.class,
            () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET_NAME + "/" + TEST_DIR);
    assertThat(e).hasMessageThat().contains("polling recursive deletion");
    assertThat(e).hasMessageThat().contains("the delete may still complete on the server");
    assertThat(e).hasCauseThat().isSameInstanceAs(permissionDenied);
  }

  @Test
  void deleteFolderRecursive_operationFinishesWithNotFoundError_returnsNormally() {
    NotFoundException notFound = mock(NotFoundException.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        deleteFolderRecursiveOperationFuture(
            ApiFutures.immediateFuture(mock(OperationSnapshot.class)),
            ApiFutures.immediateFuture(mock(OperationSnapshot.class)),
            snapshot -> {
              throw notFound;
            });
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.deleteFolderRecursiveAsync(any(DeleteFolderRecursiveRequest.class)))
        .thenReturn(future);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    assertDoesNotThrow(() -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));
  }

  @Test
  void deleteFolderRecursive_initialFutureFailsWithNotFound_returnsNormally() {
    NotFoundException notFound = mock(NotFoundException.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        deleteFolderRecursiveOperationFuture(
            ApiFutures.immediateFailedFuture(notFound),
            ApiFutures.immediateFailedFuture(notFound),
            snapshot -> Empty.getDefaultInstance());
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.deleteFolderRecursiveAsync(any(DeleteFolderRecursiveRequest.class)))
        .thenReturn(future);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    assertDoesNotThrow(() -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));
  }

  @Test
  void deleteFolderRecursive_futureDoesNotExposeInitialFuture_fallsBackToOperationTranslation()
      throws Exception {
    NotFoundException notFound = mock(NotFoundException.class);
    ExecutionException executionException = new ExecutionException(notFound);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    when(future.get()).thenThrow(executionException);
    when(future.getInitialFuture()).thenThrow(new UnsupportedOperationException());
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    assertDoesNotThrow(() -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));
  }

  @Test
  void deleteFolderRecursive_pollingFutureNotDone_fallsBackToOperationTranslation()
      throws Exception {
    NotFoundException notFound = mock(NotFoundException.class);
    ExecutionException executionException = new ExecutionException(notFound);
    ApiFuture<OperationSnapshot> initialFuture =
        ApiFutures.immediateFuture(mock(OperationSnapshot.class));
    RetryingFuture<OperationSnapshot> pollingFuture =
        new ImmediateRetryingFuture(SettableApiFuture.create());
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    when(future.get()).thenThrow(executionException);
    when(future.getInitialFuture()).thenReturn(initialFuture);
    when(future.getPollingFuture()).thenReturn(pollingFuture);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    assertDoesNotThrow(() -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));
  }

  @Test
  void deleteFolderRecursive_pollingTimesOut_throwsIOException() throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    CancellationException timeout = new CancellationException("polling timed out");
    when(future.get()).thenThrow(timeout);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(
            IOException.class, () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Timed out waiting to delete folder recursively: gs://"
                + TEST_BUCKET_NAME
                + "/"
                + TEST_DIR
                + "; the delete may still complete on the server");
    assertThat(e).hasCauseThat().isSameInstanceAs(timeout);
  }

  @Test
  void deleteFolderRecursive_interruptedAfterOperationAccepted_namesOperationInMessage()
      throws Exception {
    String operationName = "projects/_/buckets/" + TEST_BUCKET_NAME + "/operations/delete-1";
    ApiFuture<OperationSnapshot> initialFuture =
        deleteFolderRecursiveAcceptedOperation(operationName);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    when(future.get()).thenThrow(new InterruptedException("interrupted"));
    when(future.getInitialFuture()).thenReturn(initialFuture);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    InterruptedIOException e;
    try {
      e =
          assertThrows(
              InterruptedIOException.class,
              () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));
    } finally {
      // Clears the restored interrupt flag so that it does not leak into other tests.
      Thread.interrupted();
    }

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Interrupted while waiting to delete folder recursively: gs://"
                + TEST_BUCKET_NAME
                + "/"
                + TEST_DIR
                + "; the delete may still complete on the server (operation: "
                + operationName
                + ")");
  }

  @Test
  void deleteFolderRecursive_pollingFailsAfterOperationAccepted_namesOperationInMessage() {
    String operationName = "projects/_/buckets/" + TEST_BUCKET_NAME + "/operations/delete-1";
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        deleteFolderRecursiveOperationFuture(
            deleteFolderRecursiveAcceptedOperation(operationName),
            ApiFutures.immediateFailedFuture(mock(NotFoundException.class)),
            snapshot -> Empty.getDefaultInstance());
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    when(mockControlClient.deleteFolderRecursiveAsync(any(DeleteFolderRecursiveRequest.class)))
        .thenReturn(future);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(
            IOException.class, () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Failed while polling recursive deletion of folder gs://"
                + TEST_BUCKET_NAME
                + "/"
                + TEST_DIR
                + "; the delete may still complete on the server (operation: "
                + operationName
                + ")");
  }

  @Test
  void deleteFolderRecursive_pollingTimesOutAfterOperationAccepted_namesOperationInMessage()
      throws Exception {
    String operationName = "projects/_/buckets/" + TEST_BUCKET_NAME + "/operations/delete-1";
    ApiFuture<OperationSnapshot> initialFuture =
        deleteFolderRecursiveAcceptedOperation(operationName);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    when(future.get()).thenThrow(new CancellationException("polling timed out"));
    when(future.getInitialFuture()).thenReturn(initialFuture);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(
            IOException.class, () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Timed out waiting to delete folder recursively: gs://"
                + TEST_BUCKET_NAME
                + "/"
                + TEST_DIR
                + "; the delete may still complete on the server (operation: "
                + operationName
                + ")");
  }

  @ParameterizedTest
  @MethodSource("deleteFolderRecursiveInitialFuturesWithoutAcceptedOperation")
  void deleteFolderRecursive_pollingTimesOutBeforeOperationAccepted_leavesOperationOutOfMessage(
      ApiFuture<OperationSnapshot> initialFuture) throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    when(future.get()).thenThrow(new CancellationException("polling timed out"));
    when(future.getInitialFuture()).thenReturn(initialFuture);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(
            IOException.class, () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Timed out waiting to delete folder recursively: gs://"
                + TEST_BUCKET_NAME
                + "/"
                + TEST_DIR
                + "; the delete may still complete on the server");
  }

  private static Stream<Arguments> deleteFolderRecursiveInitialFuturesWithoutAcceptedOperation() {
    return Stream.of(
        // The request that starts the delete is still in flight.
        Arguments.of(SettableApiFuture.<OperationSnapshot>create()),
        // The request that starts the delete failed or was cancelled.
        Arguments.of(
            ApiFutures.<OperationSnapshot>immediateFailedFuture(
                new IllegalStateException("start failed"))),
        Arguments.of(ApiFutures.<OperationSnapshot>immediateCancelledFuture()));
  }

  @Test
  void deleteFolderRecursive_pollingTimesOutAndInitialFutureNotExposed_leavesOperationOutOfMessage()
      throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    when(future.get()).thenThrow(new CancellationException("polling timed out"));
    when(future.getInitialFuture()).thenThrow(new UnsupportedOperationException());
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IOException e =
        assertThrows(
            IOException.class, () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Timed out waiting to delete folder recursively: gs://"
                + TEST_BUCKET_NAME
                + "/"
                + TEST_DIR
                + "; the delete may still complete on the server");
  }

  @ParameterizedTest
  @MethodSource("deleteFolderRecursiveInvalidFolderIds")
  void deleteFolderRecursive_invalidFolderId_throwsIllegalArgumentException(
      GcsItemId folderId, String expectedMessage) {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> clientWithMockControl.deleteFolderRecursive(folderId));

    assertThat(e).hasMessageThat().isEqualTo(expectedMessage);
    verify(mockControlClient, never())
        .deleteFolderRecursiveAsync(any(DeleteFolderRecursiveRequest.class));
  }

  @Test
  void deleteFolderRecursive_nullFolderId_throwsNullPointerException() {
    GcsClientImpl clientWithMockControl =
        createClientWithMockControl(mock(StorageControlClient.class));

    NullPointerException e =
        assertThrows(
            NullPointerException.class, () -> clientWithMockControl.deleteFolderRecursive(null));

    assertThat(e).hasMessageThat().isEqualTo("folderId must not be null");
  }

  @Test
  void deleteFolderRecursive_success_recordsTelemetryOperationAndDuration() throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    when(future.get()).thenReturn(Empty.getDefaultInstance());
    GcsFileSystemImplTelemetryTest.CapturingOperationListener listener =
        new GcsFileSystemImplTelemetryTest.CapturingOperationListener();
    GcsClientImpl clientWithMockControl =
        createClientWithMockControl(mockControlClient, new Telemetry(ImmutableList.of(listener)));

    clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID);

    GcsFileSystemImplTelemetryTest.assertSingleOperationRecorded(
        listener,
        GcsAnalyticsCoreTelemetryConstants.Operation.DELETE_FOLDER_RECURSIVE,
        GcsAnalyticsCoreTelemetryConstants.Metric.DELETE_FOLDER_RECURSIVE_DURATION);
  }

  @Test
  void deleteFolderRecursive_failure_propagatesExceptionAndRecordsTelemetryDuration()
      throws Exception {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future =
        stubDeleteFolderRecursiveAsync(mockControlClient);
    PermissionDeniedException permissionDenied = mock(PermissionDeniedException.class);
    ExecutionException failure = new ExecutionException(permissionDenied);
    when(future.get()).thenThrow(failure);
    GcsFileSystemImplTelemetryTest.CapturingOperationListener listener =
        new GcsFileSystemImplTelemetryTest.CapturingOperationListener();
    GcsClientImpl clientWithMockControl =
        createClientWithMockControl(mockControlClient, new Telemetry(ImmutableList.of(listener)));

    assertThrows(
        AccessDeniedException.class,
        () -> clientWithMockControl.deleteFolderRecursive(TEST_DIR_ITEM_ID));

    GcsFileSystemImplTelemetryTest.assertSingleOperationRecorded(
        listener,
        GcsAnalyticsCoreTelemetryConstants.Operation.DELETE_FOLDER_RECURSIVE,
        GcsAnalyticsCoreTelemetryConstants.Metric.DELETE_FOLDER_RECURSIVE_DURATION);
  }

  @Test
  void deleteFolderRecursive_invalidArguments_doesNotRecordTelemetry() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsFileSystemImplTelemetryTest.CapturingOperationListener listener =
        new GcsFileSystemImplTelemetryTest.CapturingOperationListener();
    GcsClientImpl clientWithMockControl =
        createClientWithMockControl(mockControlClient, new Telemetry(ImmutableList.of(listener)));

    assertThrows(
        NullPointerException.class, () -> clientWithMockControl.deleteFolderRecursive(null));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            clientWithMockControl.deleteFolderRecursive(
                GcsItemId.builder().setBucketName(TEST_BUCKET).build()));

    GcsFileSystemImplTelemetryTest.assertNoOperationRecorded(listener);
    verifyNoInteractions(mockControlClient);
  }

  @Test
  void deleteFolderRecursive_defaultInterfaceMethod_throwsUnsupportedOperationException() {
    GcsClient client = mock(GcsClient.class, Answers.CALLS_REAL_METHODS);

    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class,
            () -> client.deleteFolderRecursive(TEST_DIR_ITEM_ID));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo("deleteFolderRecursive is not implemented by " + client.getClass().getName());
  }

  @SuppressWarnings("unchecked")
  private static OperationFuture<Empty, DeleteFolderRecursiveMetadata>
      stubDeleteFolderRecursiveAsync(StorageControlClient mockControlClient) {
    OperationFuture<Empty, DeleteFolderRecursiveMetadata> future = mock(OperationFuture.class);
    when(mockControlClient.deleteFolderRecursiveAsync(any(DeleteFolderRecursiveRequest.class)))
        .thenReturn(future);
    return future;
  }

  private static OperationFuture<Empty, DeleteFolderRecursiveMetadata>
      deleteFolderRecursiveOperationFuture(
          ApiFuture<OperationSnapshot> initialFuture,
          ApiFuture<OperationSnapshot> pollingFuture,
          ApiFunction<OperationSnapshot, Empty> responseTransformer) {
    return new OperationFutureImpl<>(
        new ImmediateRetryingFuture(pollingFuture),
        initialFuture,
        responseTransformer,
        snapshot -> DeleteFolderRecursiveMetadata.getDefaultInstance());
  }

  /** Returns the initial future of a delete that the server accepted as {@code operationName}. */
  private static ApiFuture<OperationSnapshot> deleteFolderRecursiveAcceptedOperation(
      String operationName) {
    OperationSnapshot snapshot = mock(OperationSnapshot.class);
    when(snapshot.getName()).thenReturn(operationName);
    return ApiFutures.immediateFuture(snapshot);
  }

  private static Stream<Exception> deleteFolderRecursiveOtherFailures() {
    return Stream.of(
        mock(FailedPreconditionException.class),
        mock(UnimplementedException.class),
        new RuntimeException("other failure"));
  }

  private static Stream<Arguments> deleteFolderRecursiveInvalidFolderIds() {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build();
    return Stream.of(
        Arguments.of(
            GcsItemId.ROOT,
            "folderId must have a bucket and a folder path, but got: " + GcsItemId.ROOT),
        Arguments.of(
            bucketId, "folderId must have a bucket and a folder path, but got: " + bucketId),
        Arguments.of(
            GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("/").build(),
            "Folder name cannot be empty"));
  }

  @Test
  void close_withGrpcStorageInitialized_closesGrpcStorageAndNullsReference() throws Exception {
    Storage mockStorage = mock(Storage.class);
    Storage mockGrpcStorage = mock(Storage.class);
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl localClient = createClientWithMockStorage(mockStorage);
    localClient.storageControlClient = mockControlClient;
    localClient.grpcStorage = mockGrpcStorage;

    localClient.close();

    verify(mockStorage).close();
    verify(mockControlClient).close();
    verify(mockGrpcStorage).close();
    assertThat(localClient.storageControlClient).isNull();
    assertThat(localClient.grpcStorage).isNull();
  }

  @Test
  void lazyGetGrpcStorage_initializesWhenNullAndReusesInstance() throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    Storage createdInstance = clientWithMock.lazyGetGrpcStorage();
    Storage cachedInstance = clientWithMock.lazyGetGrpcStorage();

    assertThat(createdInstance).isSameInstanceAs(mockStorage);
    assertThat(cachedInstance).isSameInstanceAs(mockStorage);
    assertThat(clientWithMock.grpcStorage).isSameInstanceAs(mockStorage);
  }

  @Test
  void lazyGetGrpcStorage_grpcProtocolEnabled_returnsStorageDirectly() throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl client = createClientWithMockStorage(mockStorage, bidiClientOptions());

    Storage actualStorage = client.lazyGetGrpcStorage();

    assertThat(actualStorage).isSameInstanceAs(mockStorage);
    assertThat(client.grpcStorage).isNull();
  }

  @Test
  void lazyGetGrpcStorage_afterClose_throwsIOException() {
    GcsClientImpl localClient = createClientWithMockStorage(mock(Storage.class));

    localClient.close();

    IOException e = assertThrows(IOException.class, localClient::lazyGetGrpcStorage);
    assertThat(e).hasMessageThat().contains("GrpcStorage is closed");
  }

  @Test
  void lazyGetGrpcStorage_closedWhileWaitingForLock_throwsIOException() throws Exception {
    GcsClientImpl client = createClientWithMockStorage(mock(Storage.class));
    CountDownLatch started = new CountDownLatch(1);
    AtomicReference<IOException> thrown = new AtomicReference<>();

    CompletableFuture<Void> future;
    synchronized (client) {
      future =
          CompletableFuture.runAsync(
              () -> {
                started.countDown();
                thrown.set(assertThrows(IOException.class, client::lazyGetGrpcStorage));
              });
      started.await(5, TimeUnit.SECONDS);
      Thread.sleep(50);
      client.close();
    }
    future.get(5, TimeUnit.SECONDS);

    assertThat(thrown.get()).hasMessageThat().contains("GrpcStorage is closed");
  }

  @Test
  void createFolder_afterClose_propagatesIOExceptionDirectly() {
    GcsClientImpl localClient = createClientWithMockStorage(mock(Storage.class));
    localClient.close();

    IOException e =
        assertThrows(IOException.class, () -> localClient.createFolder(TEST_DIR_ITEM_ID, true));
    assertThat(e).hasMessageThat().isEqualTo("StorageControlClient is closed");
    assertThat(e.getCause()).isNull();
  }

  @Test
  void lazyGetGrpcStorage_concurrentCalls_instantiatesExactlyOnce() throws Exception {
    Storage mockStorageInstance = mock(Storage.class);
    AtomicInteger factoryInvocations = new AtomicInteger();
    CountDownLatch factoryEntered = new CountDownLatch(1);
    CountDownLatch releaseFactory = new CountDownLatch(1);
    GcsClientImpl client =
        new GcsClientImpl(
            TEST_GCS_CLIENT_OPTIONS,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache()) {
          @Override
          protected Storage createGrpcStorage(Optional<Credentials> credentials) {
            factoryInvocations.incrementAndGet();
            factoryEntered.countDown();
            try {
              releaseFactory.await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            return mockStorageInstance;
          }
        };
    ExecutorService executor = Executors.newFixedThreadPool(2);
    AtomicReference<Thread> secondCaller = new AtomicReference<>();

    try {
      Future<Storage> firstResult = executor.submit(client::lazyGetGrpcStorage);
      assertThat(factoryEntered.await(5, TimeUnit.SECONDS)).isTrue();
      Future<Storage> secondResult =
          executor.submit(
              () -> {
                secondCaller.set(Thread.currentThread());
                return client.lazyGetGrpcStorage();
              });
      awaitBlockedOnMonitor(secondCaller, secondResult);
      releaseFactory.countDown();

      assertThat(firstResult.get(5, TimeUnit.SECONDS)).isSameInstanceAs(mockStorageInstance);
      assertThat(secondResult.get(5, TimeUnit.SECONDS)).isSameInstanceAs(mockStorageInstance);
      assertThat(factoryInvocations.get()).isEqualTo(1);
    } finally {
      releaseFactory.countDown();
      executor.shutdownNow();
    }
  }

  private static void awaitBlockedOnMonitor(AtomicReference<Thread> threadRef, Future<?> task)
      throws TimeoutException {
    long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (System.nanoTime() < deadlineNanos) {
      if (task.isDone()) {
        throw new IllegalStateException("Task finished before blocking on monitor");
      }
      Thread thread = threadRef.get();
      if (thread != null && thread.getState() == Thread.State.BLOCKED) {
        return;
      }
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
    }
    throw new TimeoutException("Timed out waiting for thread to block on monitor");
  }

  @Test
  void createEmptyObject_repeatedCalls_cachesBucketProperties() throws IOException {
    Storage mockStorage = mock(Storage.class);
    Bucket mockBucket = mockBucketWithHns(false);
    when(mockBucket.getStorageClass()).thenReturn(StorageClass.STANDARD);
    doReturn(mockBucket).when(mockStorage).get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    clientWithMock.createEmptyObject(TEST_DIR_ITEM_ID);
    clientWithMock.createEmptyObject(TEST_DIR_ITEM_ID);

    verify(mockStorage, times(1)).get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class));
    verify(mockStorage, times(2))
        .create(any(BlobInfo.class), any(Storage.BlobTargetOption[].class));
  }

  @Test
  void getBucketProperties_andCreateEmptyObject_shareBucketPropertiesCache() throws IOException {
    Storage mockStorage = mock(Storage.class);
    Bucket mockBucket = mockBucketWithHns(false);
    when(mockBucket.getStorageClass()).thenReturn(StorageClass.STANDARD);
    doReturn(mockBucket).when(mockStorage).get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    assertThat(clientWithMock.getBucketProperties(TEST_BUCKET_NAME).isHnsEnabled()).isFalse();
    clientWithMock.createEmptyObject(TEST_DIR_ITEM_ID);

    verify(mockStorage, times(1)).get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class));
  }

  @Test
  void createBucket_invalidatesCachedBucketPropertiesOnSuccess() throws IOException {
    Storage mockStorage = mock(Storage.class);
    Bucket flatBucket = mockBucketWithHns(false);
    when(flatBucket.getStorageClass()).thenReturn(StorageClass.STANDARD);
    Bucket hnsBucket = mockBucketWithHns(true);
    when(hnsBucket.getStorageClass()).thenReturn(StorageClass.STANDARD);
    when(mockStorage.get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class)))
        .thenReturn(flatBucket)
        .thenReturn(hnsBucket);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    assertThat(clientWithMock.getBucketProperties(TEST_BUCKET_NAME).isHnsEnabled()).isFalse();
    clientWithMock.createBucket(
        TEST_BUCKET_NAME,
        GcsCreateBucketOptions.builder().setHierarchicalNamespaceEnabled(true).build());
    assertThat(clientWithMock.getBucketProperties(TEST_BUCKET_NAME).isHnsEnabled()).isTrue();

    verify(mockStorage, times(2)).get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class));
  }

  @Test
  void createBucket_conflict409_keepsCachedBucketProperties() throws IOException {
    Storage mockStorage = mock(Storage.class);
    Bucket flatBucket = mockBucketWithHns(false);
    when(flatBucket.getStorageClass()).thenReturn(StorageClass.STANDARD);
    Bucket hnsBucket = mockBucketWithHns(true);
    when(hnsBucket.getStorageClass()).thenReturn(StorageClass.STANDARD);
    when(mockStorage.get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class)))
        .thenReturn(flatBucket)
        .thenReturn(hnsBucket);
    when(mockStorage.create(any(BucketInfo.class)))
        .thenThrow(new StorageException(409, "Conflict"));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    assertThat(clientWithMock.getBucketProperties(TEST_BUCKET_NAME).isHnsEnabled()).isFalse();
    assertThrows(
        FileAlreadyExistsException.class,
        () ->
            clientWithMock.createBucket(
                TEST_BUCKET_NAME,
                GcsCreateBucketOptions.builder().setHierarchicalNamespaceEnabled(true).build()));
    assertThat(clientWithMock.getBucketProperties(TEST_BUCKET_NAME).isHnsEnabled()).isFalse();

    verify(mockStorage, times(1)).get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class));
  }

  @Test
  void createBucket_accessDenied403_keepsCachedBucketProperties() throws IOException {
    Storage mockStorage = mock(Storage.class);
    Bucket flatBucket = mockBucketWithHns(false);
    when(flatBucket.getStorageClass()).thenReturn(StorageClass.STANDARD);
    when(mockStorage.get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class))).thenReturn(flatBucket);
    when(mockStorage.create(any(BucketInfo.class)))
        .thenThrow(new StorageException(403, "Forbidden"));
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);

    assertThat(clientWithMock.getBucketProperties(TEST_BUCKET_NAME).isHnsEnabled()).isFalse();
    assertThrows(AccessDeniedException.class, () -> clientWithMock.createBucket(TEST_BUCKET_NAME));
    assertThat(clientWithMock.getBucketProperties(TEST_BUCKET_NAME).isHnsEnabled()).isFalse();

    verify(mockStorage, times(1)).get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class));
  }

  @Test
  void createBucket_accessDenied_throwsAccessDeniedException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    when(mockStorage.create(any(BucketInfo.class)))
        .thenThrow(new StorageException(403, "Forbidden"));

    assertThrows(AccessDeniedException.class, () -> clientWithMock.createBucket(TEST_BUCKET_NAME));
  }

  @Test
  void createEmptyObject_notFound_throwsFileNotFoundException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    when(mockStorage.create(any(BlobInfo.class), any(Storage.BlobTargetOption[].class)))
        .thenThrow(new StorageException(404, "Bucket not found"));

    assertThrows(
        FileNotFoundException.class, () -> clientWithMock.createEmptyObject(TEST_DIR_ITEM_ID));
  }

  @Test
  void createEmptyObject_accessDenied_throwsAccessDeniedException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    when(mockStorage.create(any(BlobInfo.class), any(Storage.BlobTargetOption[].class)))
        .thenThrow(new StorageException(403, "Forbidden"));

    assertThrows(
        AccessDeniedException.class, () -> clientWithMock.createEmptyObject(TEST_DIR_ITEM_ID));
  }

  @Test
  void createEmptyObject_nonDirectoryTransientError_doesNotLookUpAndThrowsIOException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl clientWithMock = createClientWithMockStorage(mockStorage);
    GcsItemId fileItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName(TEST_OBJECT_ID).build();
    when(mockStorage.create(any(BlobInfo.class), any(Storage.BlobTargetOption[].class)))
        .thenThrow(new StorageException(503, "Service Unavailable"));

    assertThrows(IOException.class, () -> clientWithMock.createEmptyObject(fileItemId));
    verify(mockStorage, never()).get(any(BlobId.class), any(Storage.BlobGetOption[].class));
  }

  @Test
  void deleteObject_existingObject_deletesOnlyThatObject() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_ID).setObjectName("delete-me.txt").build();
    GcsItemId siblingId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_ID).setObjectName("keep-me.txt").build();
    StorageTestUtils.createBlobInStorage(storage, itemId, "payload");
    StorageTestUtils.createBlobInStorage(storage, siblingId, "sibling");

    gcsClient.deleteObject(itemId);

    assertThrows(FileNotFoundException.class, () -> gcsClient.getGcsItemInfo(itemId));
    assertThat(gcsClient.getGcsItemInfo(siblingId).getSize()).isEqualTo(7L);
  }

  @Test
  void deleteObject_placeholderDirectory_deletesMarkerButNotSiblingObject() throws IOException {
    GcsItemId siblingId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("dir").build();
    StorageTestUtils.createBlobInStorage(storage, TEST_DIR_ITEM_ID, "");
    StorageTestUtils.createBlobInStorage(storage, siblingId, "sibling");

    gcsClient.deleteObject(TEST_DIR_ITEM_ID);

    assertThrows(FileNotFoundException.class, () -> gcsClient.getGcsItemInfo(TEST_DIR_ITEM_ID));
    assertThat(gcsClient.getGcsItemInfo(siblingId).getSize()).isEqualTo(7L);
  }

  @Test
  void deleteObject_missingObject_returnsNormally() {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET_ID).setObjectName("missing.txt").build();

    assertDoesNotThrow(() -> gcsClient.deleteObject(itemId));
  }

  @Test
  void deleteObject_withGeneration_passesUnversionedBlobIdAndGenerationMatch() throws IOException {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenReturn(true);
    GcsItemId versionedId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(TEST_CONTENT_GENERATION)
            .build();

    createClientWithMockStorage(mockStorage).deleteObject(versionedId);

    ArgumentCaptor<BlobId> blobIdCaptor = ArgumentCaptor.forClass(BlobId.class);
    ArgumentCaptor<Storage.BlobSourceOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.BlobSourceOption[].class);
    verify(mockStorage).delete(blobIdCaptor.capture(), optionsCaptor.capture());
    assertThat(blobIdCaptor.getValue()).isEqualTo(BlobId.of(TEST_BUCKET, TEST_OBJECT));
    assertThat(blobIdCaptor.getValue().getGeneration()).isNull();
    assertThat(optionsCaptor.getValue())
        .asList()
        .containsExactly(Storage.BlobSourceOption.generationMatch(TEST_CONTENT_GENERATION));
  }

  @ParameterizedTest
  @MethodSource("channelOnlyUserProjectCases")
  void deleteObject_channelOnlyUserProjects_omitsUserProject(
      String readProject, String writeProject) throws IOException {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenReturn(true);
    GcsReadOptions.Builder readBuilder = GcsReadOptions.builder();
    if (readProject != null) {
      readBuilder.setUserProjectId(readProject);
    }
    GcsWriteOptions.Builder writeBuilder = GcsWriteOptions.builder();
    if (writeProject != null) {
      writeBuilder.setUserProject(writeProject);
    }
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setGcsWriteOptions(writeBuilder.build())
            .setGcsReadOptions(readBuilder.build())
            .build();

    createClientWithMockStorage(mockStorage, options).deleteObject(TEST_ITEM_ID);

    ArgumentCaptor<Storage.BlobSourceOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.BlobSourceOption[].class);
    verify(mockStorage).delete(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), optionsCaptor.capture());
    assertThat(optionsCaptor.getValue()).isEmpty();
  }

  @Test
  void deleteObject_clientUserProject_forwardsClientUserProject() throws IOException {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenReturn(true);
    GcsClientOptions options = GcsClientOptions.builder().setUserProject("client-proj").build();

    createClientWithMockStorage(mockStorage, options).deleteObject(TEST_ITEM_ID);

    verify(mockStorage)
        .delete(
            BlobId.of(TEST_BUCKET, TEST_OBJECT),
            Storage.BlobSourceOption.userProject("client-proj"));
  }

  @Test
  void deleteObject_clientAndWriteUserProject_prefersClientUserProject() throws IOException {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenReturn(true);
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setUserProject("client-proj")
            .setGcsWriteOptions(GcsWriteOptions.builder().setUserProject("write-proj").build())
            .build();

    createClientWithMockStorage(mockStorage, options).deleteObject(TEST_ITEM_ID);

    verify(mockStorage)
        .delete(
            BlobId.of(TEST_BUCKET, TEST_OBJECT),
            Storage.BlobSourceOption.userProject("client-proj"));
  }

  @Test
  void deleteObject_noGenerationOrUserProject_passesNoOptions() throws IOException {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenReturn(true);

    createClientWithMockStorage(mockStorage).deleteObject(TEST_ITEM_ID);

    ArgumentCaptor<Storage.BlobSourceOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.BlobSourceOption[].class);
    verify(mockStorage).delete(eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), optionsCaptor.capture());
    assertThat(optionsCaptor.getValue()).isEmpty();
  }

  private static Stream<Arguments> invalidDeleteObjectInputs() {
    return Stream.of(
        Arguments.of(null, NullPointerException.class),
        Arguments.of(GcsItemId.ROOT, IllegalArgumentException.class),
        Arguments.of(
            GcsItemId.builder().setBucketName(TEST_BUCKET).build(), IllegalArgumentException.class),
        Arguments.of(
            GcsItemId.builder()
                .setBucketName(TEST_BUCKET)
                .setObjectName(TEST_OBJECT)
                .setContentGeneration(0L)
                .build(),
            IllegalArgumentException.class),
        Arguments.of(
            GcsItemId.builder()
                .setBucketName(TEST_BUCKET)
                .setObjectName(TEST_OBJECT)
                .setContentGeneration(-1L)
                .build(),
            IllegalArgumentException.class));
  }

  @ParameterizedTest
  @MethodSource("invalidDeleteObjectInputs")
  void deleteObject_invalidInput_throwsWithoutCallingStorage(
      GcsItemId itemId, Class<? extends Throwable> expectedType) {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);

    assertThrows(expectedType, () -> client.deleteObject(itemId));

    verify(mockStorage, never()).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void deleteObject_storageNotFound_returnsNormally() {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenThrow(new StorageException(404, "Not Found"));
    GcsClientImpl client = createClientWithMockStorage(mockStorage);

    assertDoesNotThrow(() -> client.deleteObject(TEST_ITEM_ID));
  }

  @Test
  void deleteObject_storageReturnsFalse_returnsNormally() {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenReturn(false);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);

    assertDoesNotThrow(() -> client.deleteObject(TEST_ITEM_ID));
  }

  @Test
  void deleteObject_storageForbidden_throwsAccessDeniedException() {
    Storage mockStorage = mock(Storage.class);
    StorageException forbidden = new StorageException(403, "Forbidden");
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenThrow(forbidden);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);

    AccessDeniedException e =
        assertThrows(AccessDeniedException.class, () -> client.deleteObject(TEST_ITEM_ID));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/" + TEST_OBJECT);
    assertThat(e).hasCauseThat().isSameInstanceAs(forbidden);
  }

  @Test
  void deleteObject_preconditionFailedWithGeneration_throwsGenerationMismatchIOException() {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenThrow(new StorageException(412, "Precondition Failed"));
    GcsClientImpl client = createClientWithMockStorage(mockStorage);
    GcsItemId versionedId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(TEST_CONTENT_GENERATION)
            .build();

    IOException e = assertThrows(IOException.class, () -> client.deleteObject(versionedId));

    assertThat(e).isNotInstanceOf(FileAlreadyExistsException.class);
    assertThat(e).hasMessageThat().contains("Generation mismatch");
  }

  @ParameterizedTest
  @ValueSource(ints = {409, 500})
  void deleteObject_otherStorageError_throwsGenericIOExceptionWithCause(int code) {
    Storage mockStorage = mock(Storage.class);
    StorageException failure = new StorageException(code, "Failure");
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenThrow(failure);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);

    IOException e = assertThrows(IOException.class, () -> client.deleteObject(TEST_ITEM_ID));

    assertThat(e).isNotInstanceOf(FileAlreadyExistsException.class);
    assertThat(e)
        .hasMessageThat()
        .isEqualTo("Failed to delete object: gs://" + TEST_BUCKET + "/" + TEST_OBJECT);
    assertThat(e).hasCauseThat().isSameInstanceAs(failure);
  }

  @Test
  void deleteObject_defaultMethodOnUnimplementedClient_throwsUnsupportedOperationException() {
    GcsClient minimalClient = mock(GcsClient.class, Answers.CALLS_REAL_METHODS);

    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class, () -> minimalClient.deleteObject(TEST_ITEM_ID));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo("deleteObject is not implemented by " + minimalClient.getClass().getName());
  }

  @Test
  void deleteObjects_http_sendsOneBatchAndTreatsMissingOrNullCompletedAsDeleted()
      throws IOException {
    StorageBatch batch = mock(StorageBatch.class);
    @SuppressWarnings("unchecked")
    StorageBatchResult<Boolean> nullCompleted = mock(StorageBatchResult.class);
    when(nullCompleted.completed()).thenReturn(true);
    Storage mockStorage = mockBatchStorage(batch, true, false, nullCompleted);

    createClientWithMockStorage(mockStorage)
        .deleteObjects(
            List.of(
                moveObjectId("a", TEST_CONTENT_GENERATION), moveObjectId("b"), moveObjectId("c")));

    verify(batch)
        .delete(
            BlobId.of(TEST_BUCKET, "a"),
            Storage.BlobSourceOption.generationMatch(TEST_CONTENT_GENERATION));
    verify(batch).delete(BlobId.of(TEST_BUCKET, "b"));
    verify(batch).delete(BlobId.of(TEST_BUCKET, "c"));
    verify(batch).submit();
    verify(mockStorage, never()).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void deleteObjects_retryableOrUnsetForVersionedObject_retriesOnItsOwn() throws IOException {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage = mockBatchStorage(batch, new StorageException(503, "Unavailable"), null);
    doThrow(new StorageException(503, "Unavailable")).when(batch).submit();
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenReturn(true);

    createClientWithMockStorage(mockStorage)
        .deleteObjects(
            List.of(
                moveObjectId("a", TEST_CONTENT_GENERATION),
                moveObjectId("b", TEST_CONTENT_GENERATION)));

    Storage.BlobSourceOption gen =
        Storage.BlobSourceOption.generationMatch(TEST_CONTENT_GENERATION);
    verify(mockStorage).delete(BlobId.of(TEST_BUCKET, "a"), gen);
    verify(mockStorage).delete(BlobId.of(TEST_BUCKET, "b"), gen);
  }

  @Test
  void deleteObjects_unversionedRetryableOrUnsetResult_throwsWithoutRetryingOrNpe() {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage = mockBatchStorage(batch, new StorageException(503, "Unavailable"), null);

    IOException e =
        assertThrows(
            IOException.class,
            () ->
                createClientWithMockStorage(mockStorage)
                    .deleteObjects(List.of(moveObjectId("a"), moveObjectId("b"))));

    assertThat(e).hasMessageThat().contains("gs://" + TEST_BUCKET + "/a");
    assertThat(e.getSuppressed()).hasLength(1);
    assertThat(e.getSuppressed()[0]).hasMessageThat().contains("without a result");
    verify(mockStorage, never()).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void deleteObjects_maxAttemptsOne_doesNotRetryVersionedFailure() {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage = mockBatchStorage(batch, new StorageException(503, "Unavailable"), true);
    GcsClientOptions maxOne =
        GcsClientOptions.builder()
            .setGcsRetryOptions(GcsRetryOptions.builder().setMaxAttempts(1).build())
            .build();

    assertThrows(
        IOException.class,
        () ->
            createClientWithMockStorage(mockStorage, maxOne)
                .deleteObjects(
                    List.of(
                        moveObjectId("a", TEST_CONTENT_GENERATION),
                        moveObjectId("b", TEST_CONTENT_GENERATION))));

    verify(mockStorage, never()).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void deleteObjects_nonRetryableFailures_throwsFirstWithOthersSuppressedWithoutRetrying() {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage =
        mockBatchStorage(batch, new StorageException(403, "No"), new StorageException(409, "Busy"));

    AccessDeniedException denied =
        assertThrows(
            AccessDeniedException.class,
            () ->
                createClientWithMockStorage(mockStorage)
                    .deleteObjects(List.of(moveObjectId("a"), moveObjectId("b"))));

    assertThat(denied.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/a");
    assertThat(denied.getSuppressed()).hasLength(1);
    assertThat(denied.getSuppressed()[0])
        .hasMessageThat()
        .isEqualTo("Failed to delete object: gs://" + TEST_BUCKET + "/b");
    verify(mockStorage, never()).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void deleteObjects_sustainedRetryableOutage_shortCircuitsRemainingFallbackRetries() {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage = mockBatchStorage(batch, null, null, null);
    doThrow(new StorageException(503, "Unavailable")).when(batch).submit();
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenThrow(new StorageException(503, "Still unavailable"));

    IOException e =
        assertThrows(
            IOException.class,
            () ->
                createClientWithMockStorage(mockStorage)
                    .deleteObjects(
                        List.of(
                            moveObjectId("a", TEST_CONTENT_GENERATION),
                            moveObjectId("b", TEST_CONTENT_GENERATION),
                            moveObjectId("c", TEST_CONTENT_GENERATION))));

    assertThat(e).hasMessageThat().contains("gs://" + TEST_BUCKET + "/a");
    assertThat(e.getSuppressed()).hasLength(1);
    verify(mockStorage, times(1)).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void deleteObjects_retryBudgetExhaustedBeforeSingleItemTail_sendsTailAsBatchWithoutRetries() {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage = mockBatchStorage(batch, null, null, null);
    doThrow(new StorageException(503, "Unavailable")).when(batch).submit();
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenThrow(new StorageException(503, "Still unavailable"));

    IOException e =
        assertThrows(
            IOException.class,
            () ->
                createClientWithMockStorage(
                        mockStorage, GcsClientOptions.builder().setMaxRequestsPerBatch(2).build())
                    .deleteObjects(
                        List.of(
                            moveObjectId("a", TEST_CONTENT_GENERATION),
                            moveObjectId("b", TEST_CONTENT_GENERATION),
                            moveObjectId("c", TEST_CONTENT_GENERATION))));

    // The retry of "a" uses up the retry budget, so the tail chunk ["c"] is sent as a batch of one
    // instead of being deleted, and retried, on its own.
    assertThat(e).hasMessageThat().contains("gs://" + TEST_BUCKET + "/a");
    assertThat(e.getSuppressed()).hasLength(2);
    verify(mockStorage, times(2)).batch();
    verify(batch, times(2)).submit();
    verify(mockStorage, times(1)).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
    verify(mockStorage, never())
        .delete(eq(BlobId.of(TEST_BUCKET, "c")), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void deleteObjects_sharedRetryBudget_exhaustedInFirstCallSkipsRetriesInSecondCall()
      throws Exception {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage = mockBatchStorage(batch, null, null, null, null);
    doThrow(new StorageException(503, "Unavailable")).when(batch).submit();
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenThrow(new StorageException(503, "Still unavailable"));
    GcsClientImpl client =
        createClientWithMockStorage(
            mockStorage, GcsClientOptions.builder().setMaxRequestsPerBatch(2).build());
    DeleteUtil.DeleteRetryBudget sharedBudget = new DeleteUtil.DeleteRetryBudget();

    IOException firstFailure =
        assertThrows(
            IOException.class,
            () ->
                client.deleteObjects(
                    List.of(moveObjectId("a", 11L), moveObjectId("b", 12L)), sharedBudget));
    assertThat(firstFailure).hasMessageThat().contains("gs://" + TEST_BUCKET + "/a");
    assertThat(sharedBudget.isExhausted()).isTrue();

    // Run the second slice on another thread to verify cross-thread visibility of the shared flag.
    ExecutorService worker = Executors.newSingleThreadExecutor();
    IOException secondFailure;
    try {
      secondFailure =
          worker
              .submit(
                  () ->
                      assertThrows(
                          IOException.class,
                          () ->
                              client.deleteObjects(
                                  List.of(moveObjectId("c", 13L), moveObjectId("d", 14L)),
                                  sharedBudget)))
              .get(5, TimeUnit.SECONDS);
    } finally {
      worker.shutdownNow();
    }

    assertThat(secondFailure).hasMessageThat().contains("gs://" + TEST_BUCKET + "/c");
    assertThat(secondFailure.getSuppressed()).isEmpty();
    verify(mockStorage, times(2)).batch();
    verify(batch, times(2)).submit();
    verify(mockStorage, times(1)).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void deleteObjects_sharedRetryBudget_singleObjectSliceUpdatesAndHonorsBudget() {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage = mockBatchStorage(batch, (Object) null);
    doThrow(new StorageException(503, "Unavailable")).when(batch).submit();
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenThrow(new StorageException(503, "Still unavailable"));
    GcsClientImpl client =
        createClientWithMockStorage(
            mockStorage, GcsClientOptions.builder().setMaxRequestsPerBatch(2).build());
    DeleteUtil.DeleteRetryBudget sharedBudget = new DeleteUtil.DeleteRetryBudget();

    assertThrows(
        IOException.class,
        () -> client.deleteObjects(List.of(moveObjectId("a", 21L)), sharedBudget));
    assertThat(sharedBudget.isExhausted()).isTrue();
    verify(mockStorage, never()).batch();

    IOException secondFailure =
        assertThrows(
            IOException.class,
            () -> client.deleteObjects(List.of(moveObjectId("b", 22L)), sharedBudget));

    assertThat(secondFailure).hasMessageThat().contains("gs://" + TEST_BUCKET + "/b");
    verify(mockStorage, times(1)).batch();
    verify(batch, times(1)).submit();
    verify(mockStorage, times(1)).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
    verify(mockStorage, never())
        .delete(eq(BlobId.of(TEST_BUCKET, "b")), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void deleteObjects_nullItemIds_throwsNullPointerException() {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl client =
        createClientWithMockStorage(
            mockStorage, GcsClientOptions.builder().setMaxRequestsPerBatch(2).build());

    NullPointerException npe =
        assertThrows(NullPointerException.class, () -> client.deleteObjects(null));

    assertThat(npe).hasMessageThat().isEqualTo("itemIds must not be null");
    verifyNoInteractions(mockStorage);
  }

  @Test
  void deleteObjects_emptyItemIds_doesNotCallStorage() throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl client =
        createClientWithMockStorage(
            mockStorage, GcsClientOptions.builder().setMaxRequestsPerBatch(2).build());

    client.deleteObjects(List.of());

    verifyNoInteractions(mockStorage);
  }

  @Test
  void deleteObjects_clientUserProject_forwardsClientUserProjectToBatchItems() throws IOException {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage = mockBatchStorage(batch, Boolean.TRUE, Boolean.TRUE);
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setMaxRequestsPerBatch(2)
            .setUserProject("client-proj")
            .setGcsWriteOptions(GcsWriteOptions.builder().setUserProject("write-proj").build())
            .setGcsReadOptions(GcsReadOptions.builder().setUserProjectId("read-proj").build())
            .build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, options);

    client.deleteObjects(List.of(moveObjectId("a"), moveObjectId("b")));

    verify(batch)
        .delete(BlobId.of(TEST_BUCKET, "a"), Storage.BlobSourceOption.userProject("client-proj"));
    verify(batch)
        .delete(BlobId.of(TEST_BUCKET, "b"), Storage.BlobSourceOption.userProject("client-proj"));
    verify(batch).submit();
  }

  @ParameterizedTest
  @MethodSource("channelOnlyUserProjectCases")
  void deleteObjects_channelOnlyUserProjects_omitsUserProjectFromBatchItems(
      String readProject, String writeProject) throws IOException {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage = mockBatchStorage(batch, Boolean.TRUE, Boolean.TRUE);
    GcsReadOptions.Builder readBuilder = GcsReadOptions.builder();
    if (readProject != null) {
      readBuilder.setUserProjectId(readProject);
    }
    GcsWriteOptions.Builder writeBuilder = GcsWriteOptions.builder();
    if (writeProject != null) {
      writeBuilder.setUserProject(writeProject);
    }
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setMaxRequestsPerBatch(2)
            .setGcsReadOptions(readBuilder.build())
            .setGcsWriteOptions(writeBuilder.build())
            .build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, options);

    client.deleteObjects(List.of(moveObjectId("a"), moveObjectId("b")));

    verify(batch).delete(BlobId.of(TEST_BUCKET, "a"));
    verify(batch).delete(BlobId.of(TEST_BUCKET, "b"));
    verify(batch).submit();
  }

  @Test
  void deleteObjects_sharedRetryBudget_nonRetryableSingleObjectFailureDoesNotExhaustBudget() {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(eq(BlobId.of(TEST_BUCKET, "a")), any(Storage.BlobSourceOption[].class)))
        .thenThrow(new StorageException(403, "Forbidden"));
    when(mockStorage.delete(eq(BlobId.of(TEST_BUCKET, "b")), any(Storage.BlobSourceOption[].class)))
        .thenReturn(true);
    GcsClientImpl client =
        createClientWithMockStorage(
            mockStorage, GcsClientOptions.builder().setMaxRequestsPerBatch(2).build());
    DeleteUtil.DeleteRetryBudget budget = new DeleteUtil.DeleteRetryBudget();

    assertThrows(
        AccessDeniedException.class,
        () -> client.deleteObjects(List.of(moveObjectId("a", 31L)), budget));
    assertThat(budget.isExhausted()).isFalse();
    assertDoesNotThrow(() -> client.deleteObjects(List.of(moveObjectId("b", 32L)), budget));
    verify(mockStorage, never()).batch();
  }

  @Test
  void deleteObjects_sharedRetryBudget_maxAttemptsOneSingleObjectFailureDoesNotExhaustBudget() {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(eq(BlobId.of(TEST_BUCKET, "c")), any(Storage.BlobSourceOption[].class)))
        .thenThrow(new StorageException(503, "Unavailable"));
    when(mockStorage.delete(eq(BlobId.of(TEST_BUCKET, "d")), any(Storage.BlobSourceOption[].class)))
        .thenReturn(true);
    GcsClientImpl client =
        createClientWithMockStorage(
            mockStorage,
            GcsClientOptions.builder()
                .setMaxRequestsPerBatch(2)
                .setGcsRetryOptions(GcsRetryOptions.builder().setMaxAttempts(1).build())
                .build());
    DeleteUtil.DeleteRetryBudget budget = new DeleteUtil.DeleteRetryBudget();

    assertThrows(
        IOException.class, () -> client.deleteObjects(List.of(moveObjectId("c", 33L)), budget));
    assertThat(budget.isExhausted()).isFalse();
    assertDoesNotThrow(() -> client.deleteObjects(List.of(moveObjectId("d", 34L)), budget));
    verify(mockStorage, never()).batch();
  }

  @Test
  void deleteObjects_sharedRetryBudget_unversionedSingleObjectSliceDoesNotExhaustBudget() {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(
            eq(BlobId.of(TEST_BUCKET, "u1")), any(Storage.BlobSourceOption[].class)))
        .thenThrow(new StorageException(503, "Unavailable"));
    when(mockStorage.delete(
            eq(BlobId.of(TEST_BUCKET, "u2")), any(Storage.BlobSourceOption[].class)))
        .thenReturn(true);
    GcsClientImpl client =
        createClientWithMockStorage(
            mockStorage, GcsClientOptions.builder().setMaxRequestsPerBatch(2).build());
    DeleteUtil.DeleteRetryBudget budget = new DeleteUtil.DeleteRetryBudget();

    assertThrows(
        IOException.class, () -> client.deleteObjects(List.of(moveObjectId("u1")), budget));
    assertThat(budget.isExhausted()).isFalse();
    assertDoesNotThrow(() -> client.deleteObjects(List.of(moveObjectId("u2")), budget));
    verify(mockStorage, never()).batch();
  }

  @Test
  void deleteObjects_sharedRetryBudget_interruptedSingleObjectSliceDoesNotExhaustBudget() {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              throw new StorageException(503, "Interrupted");
            });
    GcsClientImpl client =
        createClientWithMockStorage(
            mockStorage, GcsClientOptions.builder().setMaxRequestsPerBatch(2).build());
    DeleteUtil.DeleteRetryBudget budget = new DeleteUtil.DeleteRetryBudget();
    boolean interrupted;
    try {
      assertThrows(
          IOException.class, () -> client.deleteObjects(List.of(moveObjectId("a", 41L)), budget));
    } finally {
      interrupted = Thread.interrupted();
    }
    assertThat(interrupted).isTrue();
    assertThat(budget.isExhausted()).isFalse();
  }

  @Test
  void deleteObjects_sharedRetryBudget_interruptedBatchFallbackDoesNotExhaustBudget() {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage = mockBatchStorage(batch, null, null);
    doThrow(new StorageException(503, "Unavailable")).when(batch).submit();
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              throw new StorageException(503, "Interrupted");
            });
    GcsClientImpl client =
        createClientWithMockStorage(
            mockStorage, GcsClientOptions.builder().setMaxRequestsPerBatch(2).build());
    DeleteUtil.DeleteRetryBudget budget = new DeleteUtil.DeleteRetryBudget();
    boolean interrupted;
    try {
      assertThrows(
          IOException.class,
          () ->
              client.deleteObjects(
                  List.of(moveObjectId("b", 42L), moveObjectId("c", 43L)), budget));
    } finally {
      interrupted = Thread.interrupted();
    }
    assertThat(interrupted).isTrue();
    assertThat(budget.isExhausted()).isFalse();
  }

  @Test
  void deleteObjects_nonRetryableFirstFallback_stillRetriesSubsequentVersionedItems() {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage = mockBatchStorage(batch, null, null);
    doThrow(new StorageException(503, "Unavailable")).when(batch).submit();
    Storage.BlobSourceOption gen =
        Storage.BlobSourceOption.generationMatch(TEST_CONTENT_GENERATION);
    when(mockStorage.delete(BlobId.of(TEST_BUCKET, "a"), gen))
        .thenThrow(new StorageException(403, "Forbidden"));
    when(mockStorage.delete(BlobId.of(TEST_BUCKET, "b"), gen)).thenReturn(true);

    assertThrows(
        AccessDeniedException.class,
        () ->
            createClientWithMockStorage(mockStorage)
                .deleteObjects(
                    List.of(
                        moveObjectId("a", TEST_CONTENT_GENERATION),
                        moveObjectId("b", TEST_CONTENT_GENERATION))));

    verify(mockStorage).delete(BlobId.of(TEST_BUCKET, "b"), gen);
  }

  @Test
  void deleteObjects_wholeBatchNonRetryableFailure_emitsSingleFailureWithoutDuplicates() {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage = mockBatchStorage(batch, null, null, null);
    doThrow(new StorageException(403, "Forbidden")).when(batch).submit();

    AccessDeniedException e =
        assertThrows(
            AccessDeniedException.class,
            () ->
                createClientWithMockStorage(mockStorage)
                    .deleteObjects(
                        List.of(moveObjectId("a"), moveObjectId("b"), moveObjectId("c"))));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/a");
    assertThat(e.getSuppressed()).isEmpty();
    verify(mockStorage, never()).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void deleteObjects_batchSubmitFailsWhileInterrupted_throwsInterruptedIOExceptionImmediately() {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage = mockBatchStorage(batch, null, null);
    doAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              throw new StorageException(403, "Forbidden");
            })
        .when(batch)
        .submit();

    boolean stillInterrupted;
    try {
      assertThrows(
          InterruptedIOException.class,
          () ->
              createClientWithMockStorage(mockStorage)
                  .deleteObjects(List.of(moveObjectId("a"), moveObjectId("b"))));
    } finally {
      stillInterrupted = Thread.interrupted();
    }
    assertThat(stillInterrupted).isTrue();
    verify(mockStorage, never()).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void deleteObjects_chunksByMaxRequestsPerBatchAndHonorsBatchSizeOne() throws IOException {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage = mockBatchStorage(batch, true, true);
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenReturn(true);

    createClientWithMockStorage(
            mockStorage, GcsClientOptions.builder().setMaxRequestsPerBatch(2).build())
        .deleteObjects(List.of(moveObjectId("a"), moveObjectId("b"), moveObjectId("c")));

    Storage.BlobSourceOption[] noOptions = {};
    verify(mockStorage, times(1)).batch();
    verify(batch, times(1)).submit();
    verify(mockStorage).delete(BlobId.of(TEST_BUCKET, "c"), noOptions);

    Storage batchOneStorage = mock(Storage.class);
    when(batchOneStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenReturn(true);
    createClientWithMockStorage(
            batchOneStorage, GcsClientOptions.builder().setMaxRequestsPerBatch(1).build())
        .deleteObjects(List.of(moveObjectId("a"), moveObjectId("b")));
    verify(batchOneStorage, never()).batch();
    verify(batchOneStorage, times(2))
        .delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void deleteObjects_singleItemTailThrowsIOException_throwsTailFailure() {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage = mockBatchStorage(batch, true, true);
    when(mockStorage.delete(eq(BlobId.of(TEST_BUCKET, "c")), any(Storage.BlobSourceOption[].class)))
        .thenThrow(new StorageException(403, "Forbidden"));

    AccessDeniedException e =
        assertThrows(
            AccessDeniedException.class,
            () ->
                createClientWithMockStorage(
                        mockStorage, GcsClientOptions.builder().setMaxRequestsPerBatch(2).build())
                    .deleteObjects(
                        List.of(moveObjectId("a"), moveObjectId("b"), moveObjectId("c"))));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/c");
    assertThat(e.getSuppressed()).isEmpty();
    verify(mockStorage, times(1)).batch();
    verify(batch, times(1)).submit();
    verify(mockStorage)
        .delete(eq(BlobId.of(TEST_BUCKET, "c")), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void
      deleteObjects_nonRetryableChunkFailureAndSingleItemTailThrowsIOException_suppressesTailFailure() {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage = mockBatchStorage(batch, new StorageException(403, "Forbidden"), true);
    when(mockStorage.delete(eq(BlobId.of(TEST_BUCKET, "c")), any(Storage.BlobSourceOption[].class)))
        .thenThrow(new StorageException(500, "Internal error"));

    AccessDeniedException e =
        assertThrows(
            AccessDeniedException.class,
            () ->
                createClientWithMockStorage(
                        mockStorage, GcsClientOptions.builder().setMaxRequestsPerBatch(2).build())
                    .deleteObjects(
                        List.of(moveObjectId("a"), moveObjectId("b"), moveObjectId("c"))));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/a");
    assertThat(e.getSuppressed()).hasLength(1);
    assertThat(e.getSuppressed()[0]).isInstanceOf(IOException.class);
    assertThat(e.getSuppressed()[0]).hasMessageThat().contains("gs://" + TEST_BUCKET + "/c");
    verify(mockStorage, times(1)).batch();
    verify(batch, times(1)).submit();
    verify(mockStorage)
        .delete(eq(BlobId.of(TEST_BUCKET, "c")), any(Storage.BlobSourceOption[].class));
  }

  @Test
  void deleteObjects_interruptedBeforeFallbackOrNextChunk_stopsAndPreservesPriorFailure() {
    StorageBatch batch = mock(StorageBatch.class);
    Storage mockStorage =
        mockBatchStorage(
            batch, new StorageException(403, "No"), new StorageException(503, "Unavailable"));
    doAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              return null;
            })
        .when(batch)
        .submit();
    GcsClientImpl client =
        createClientWithMockStorage(
            mockStorage, GcsClientOptions.builder().setMaxRequestsPerBatch(2).build());

    InterruptedIOException e;
    boolean stillInterrupted;
    try {
      e =
          assertThrows(
              InterruptedIOException.class,
              () ->
                  client.deleteObjects(
                      List.of(
                          moveObjectId("a", TEST_CONTENT_GENERATION),
                          moveObjectId("b", TEST_CONTENT_GENERATION),
                          moveObjectId("c", TEST_CONTENT_GENERATION))));
    } finally {
      stillInterrupted = Thread.interrupted();
    }
    assertThat(stillInterrupted).isTrue();
    assertThat(e.getSuppressed()).hasLength(1);
    assertThat(e.getSuppressed()[0]).isInstanceOf(AccessDeniedException.class);
    verify(mockStorage, times(1)).batch();
    verify(mockStorage, never()).delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
  }

  @ParameterizedTest
  @CsvSource({"HTTP, 1", "GRPC, 2", "BIDI, 2"})
  void deleteObjects_oneObjectOrGrpc_deletesEachObjectWithoutBatch(
      GcsClientOptions.Protocol protocol, int objectCount) throws IOException {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenReturn(true);
    GcsClientOptions options = GcsClientOptions.builder().setProtocol(protocol).build();

    createClientWithMockStorage(mockStorage, options)
        .deleteObjects(List.of(moveObjectId("a"), moveObjectId("b")).subList(0, objectCount));

    verify(mockStorage, times(objectCount))
        .delete(any(BlobId.class), any(Storage.BlobSourceOption[].class));
    verify(mockStorage, never()).batch();
  }

  @Test
  void deleteObjects_invalidItemInLaterChunk_throwsBeforeSendingFirstBatch() {
    Storage mockStorage = mock(Storage.class);
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    GcsClientImpl client =
        createClientWithMockStorage(
            mockStorage, GcsClientOptions.builder().setMaxRequestsPerBatch(2).build());

    assertThrows(
        IllegalArgumentException.class,
        () -> client.deleteObjects(List.of(moveObjectId("a"), moveObjectId("b"), bucketId)));
    verify(mockStorage, never()).batch();
  }

  @Test
  void deleteObjects_defaultMethod_validatesAllElementsUpFront() throws IOException {
    GcsClient client = mock(GcsClient.class, Answers.CALLS_REAL_METHODS);
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();

    assertThrows(
        IllegalArgumentException.class,
        () -> client.deleteObjects(List.of(moveObjectId("a"), bucketId)));
    verify(client, never()).deleteObject(any());
  }

  @Test
  void deleteObjects_defaultMethod_attemptsAllAndCapsSuppressedWithoutSelfSuppression()
      throws IOException {
    GcsClient client = mock(GcsClient.class, Answers.CALLS_REAL_METHODS);
    IOException first = new IOException("first");
    IOException second = new IOException("second");
    doThrow(first).when(client).deleteObject(moveObjectId("a"));
    doNothing().when(client).deleteObject(moveObjectId("b"));
    doThrow(second).when(client).deleteObject(moveObjectId("c"));

    IOException e =
        assertThrows(
            IOException.class,
            () ->
                client.deleteObjects(
                    List.of(moveObjectId("a"), moveObjectId("b"), moveObjectId("c"))));
    assertThat(e).isSameInstanceAs(first);
    assertThat(e.getSuppressed()).asList().containsExactly(second);
    verify(client).deleteObject(moveObjectId("b"));

    GcsClient cappingClient = mock(GcsClient.class, Answers.CALLS_REAL_METHODS);
    doAnswer(
            inv -> {
              throw new IOException("boom");
            })
        .when(cappingClient)
        .deleteObject(any());
    List<GcsItemId> many = new java.util.ArrayList<>();
    for (int i = 0; i < BatchExecutor.MAX_SUPPRESSED + 5; i++) {
      many.add(moveObjectId("obj-" + i));
    }
    assertThat(
            assertThrows(IOException.class, () -> cappingClient.deleteObjects(many))
                .getSuppressed())
        .hasLength(BatchExecutor.MAX_SUPPRESSED);

    GcsClient sameFailureClient = mock(GcsClient.class, Answers.CALLS_REAL_METHODS);
    IOException same = new IOException("same");
    doThrow(same).when(sameFailureClient).deleteObject(any());
    assertThat(
            assertThrows(
                    IOException.class,
                    () ->
                        sameFailureClient.deleteObjects(
                            List.of(moveObjectId("a"), moveObjectId("b"))))
                .getSuppressed())
        .isEmpty();
  }

  @Test
  void deleteObjects_defaultMethod_stopsOnInterruptAndPromotesLastItemInterrupt()
      throws IOException {
    GcsClient midInterruptClient = mock(GcsClient.class, Answers.CALLS_REAL_METHODS);
    IOException prior = new IOException("prior");
    doAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              throw prior;
            })
        .when(midInterruptClient)
        .deleteObject(moveObjectId("a"));

    InterruptedIOException mid;
    boolean midFlag;
    try {
      mid =
          assertThrows(
              InterruptedIOException.class,
              () ->
                  midInterruptClient.deleteObjects(List.of(moveObjectId("a"), moveObjectId("b"))));
    } finally {
      midFlag = Thread.interrupted();
    }
    assertThat(midFlag).isTrue();
    assertThat(mid.getSuppressed()).asList().containsExactly(prior);
    verify(midInterruptClient, never()).deleteObject(moveObjectId("b"));

    GcsClient lastInterruptClient = mock(GcsClient.class, Answers.CALLS_REAL_METHODS);
    doThrow(prior).when(lastInterruptClient).deleteObject(moveObjectId("a"));
    doAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              throw new InterruptedIOException("last interrupted");
            })
        .when(lastInterruptClient)
        .deleteObject(moveObjectId("b"));

    InterruptedIOException last;
    boolean lastFlag;
    try {
      last =
          assertThrows(
              InterruptedIOException.class,
              () ->
                  lastInterruptClient.deleteObjects(List.of(moveObjectId("a"), moveObjectId("b"))));
    } finally {
      lastFlag = Thread.interrupted();
    }
    assertThat(lastFlag).isTrue();
    assertThat(last.getSuppressed()).asList().containsExactly(prior);
  }

  @SuppressWarnings("unchecked")
  private static Storage mockBatchStorage(StorageBatch batch, Object... outcomes) {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.batch()).thenReturn(batch);
    StorageBatchResult<Boolean>[] results = new StorageBatchResult[outcomes.length];
    for (int i = 0; i < outcomes.length; i++) {
      results[i] =
          outcomes[i] instanceof StorageBatchResult
              ? (StorageBatchResult<Boolean>) outcomes[i]
              : batchDeleteResult(outcomes[i]);
    }
    if (results.length == 1) {
      when(batch.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
          .thenReturn(results[0]);
    } else if (results.length > 1) {
      when(batch.delete(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
          .thenReturn(results[0], Arrays.copyOfRange(results, 1, results.length));
    }
    return mockStorage;
  }

  /** Returns a batch delete result that is not completed when {@code outcome} is null. */
  @SuppressWarnings("unchecked")
  private static StorageBatchResult<Boolean> batchDeleteResult(Object outcome) {
    StorageBatchResult<Boolean> result = mock(StorageBatchResult.class);
    when(result.completed()).thenReturn(outcome != null);
    if (outcome instanceof StorageException) {
      when(result.get()).thenThrow((StorageException) outcome);
    } else if (outcome != null) {
      when(result.get()).thenReturn((Boolean) outcome);
    }
    return result;
  }

  @Test
  void deleteBucket_withClientUserProject_forwardsUserProject() throws IOException {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(eq(TEST_BUCKET_NAME), any(Storage.BucketSourceOption[].class)))
        .thenReturn(true);
    GcsClientOptions options = GcsClientOptions.builder().setUserProject("billing-proj").build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, options);

    client.deleteBucket(GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build());

    verify(mockStorage)
        .delete(TEST_BUCKET_NAME, Storage.BucketSourceOption.userProject("billing-proj"));
  }

  @ParameterizedTest
  @MethodSource("channelOnlyUserProjectCases")
  void deleteBucket_channelOnlyUserProjects_omitsUserProject(
      String readProject, String writeProject) throws IOException {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(eq(TEST_BUCKET_NAME), any(Storage.BucketSourceOption[].class)))
        .thenReturn(true);
    GcsReadOptions.Builder readBuilder = GcsReadOptions.builder();
    if (readProject != null) {
      readBuilder.setUserProjectId(readProject);
    }
    GcsWriteOptions.Builder writeBuilder = GcsWriteOptions.builder();
    if (writeProject != null) {
      writeBuilder.setUserProject(writeProject);
    }
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setGcsReadOptions(readBuilder.build())
            .setGcsWriteOptions(writeBuilder.build())
            .build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, options);

    client.deleteBucket(GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build());

    verify(mockStorage).delete(TEST_BUCKET_NAME);
  }

  @Test
  void deleteBucket_clientAndReadUserProject_forwardsClientUserProject() throws IOException {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(eq(TEST_BUCKET_NAME), any(Storage.BucketSourceOption[].class)))
        .thenReturn(true);
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setUserProject("client-proj")
            .setGcsReadOptions(GcsReadOptions.builder().setUserProjectId("read-proj").build())
            .build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, options);

    client.deleteBucket(GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build());

    verify(mockStorage)
        .delete(TEST_BUCKET_NAME, Storage.BucketSourceOption.userProject("client-proj"));
  }

  @Test
  void deleteBucket_noUserProject_passesNoOptions() throws IOException {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(eq(TEST_BUCKET_NAME), any(Storage.BucketSourceOption[].class)))
        .thenReturn(true);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);

    client.deleteBucket(GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build());

    verify(mockStorage).delete(TEST_BUCKET_NAME);
  }

  @Test
  void deleteBucket_deleted_invalidatesCachedBucketProperties() throws IOException {
    Storage mockStorage = mockStorageReturningFlatThenHnsBucket();
    when(mockStorage.delete(eq(TEST_BUCKET_NAME), any(Storage.BucketSourceOption[].class)))
        .thenReturn(true);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);
    assertThat(client.getBucketProperties(TEST_BUCKET_NAME).isHnsEnabled()).isFalse();

    client.deleteBucket(GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build());

    assertThat(client.getBucketProperties(TEST_BUCKET_NAME).isHnsEnabled()).isTrue();
  }

  @Test
  void deleteBucket_storageReturnsFalse_throwsBucketNotFoundAndInvalidatesCache()
      throws IOException {
    Storage mockStorage = mockStorageReturningFlatThenHnsBucket();
    when(mockStorage.delete(eq(TEST_BUCKET_NAME), any(Storage.BucketSourceOption[].class)))
        .thenReturn(false);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build();
    assertThat(client.getBucketProperties(TEST_BUCKET_NAME).isHnsEnabled()).isFalse();

    FileNotFoundException e =
        assertThrows(FileNotFoundException.class, () -> client.deleteBucket(bucketId));

    assertThat(e).hasMessageThat().isEqualTo("Bucket not found: " + TEST_BUCKET_NAME);
    assertThat(((StorageException) e.getCause()).getCode()).isEqualTo(404);
    assertThat(client.getBucketProperties(TEST_BUCKET_NAME).isHnsEnabled()).isTrue();
  }

  @Test
  void deleteBucket_storageNotFound_throwsFileNotFoundExceptionAndInvalidatesCache()
      throws IOException {
    Storage mockStorage = mockStorageReturningFlatThenHnsBucket();
    StorageException notFound = new StorageException(404, "Bucket not found");
    when(mockStorage.delete(eq(TEST_BUCKET_NAME), any(Storage.BucketSourceOption[].class)))
        .thenThrow(notFound);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build();
    assertThat(client.getBucketProperties(TEST_BUCKET_NAME).isHnsEnabled()).isFalse();

    FileNotFoundException e =
        assertThrows(FileNotFoundException.class, () -> client.deleteBucket(bucketId));

    assertThat(e).hasCauseThat().isSameInstanceAs(notFound);
    assertThat(client.getBucketProperties(TEST_BUCKET_NAME).isHnsEnabled()).isTrue();
  }

  private static Stream<Arguments> deleteBucketFailuresWhileBucketMayExist() {
    return Stream.of(
        Arguments.of(new StorageException(403, "Forbidden"), AccessDeniedException.class),
        Arguments.of(
            new StorageException(409, "The bucket you tried to delete is not empty"),
            DirectoryNotEmptyException.class),
        Arguments.of(new StorageException(500, "Internal Error"), IOException.class));
  }

  @ParameterizedTest
  @MethodSource("deleteBucketFailuresWhileBucketMayExist")
  void deleteBucket_failureWhileBucketMayExist_keepsCachedBucketProperties(
      StorageException failure, Class<? extends IOException> expectedType) throws IOException {
    Storage mockStorage = mockStorageReturningFlatThenHnsBucket();
    when(mockStorage.delete(eq(TEST_BUCKET_NAME), any(Storage.BucketSourceOption[].class)))
        .thenThrow(failure);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build();
    assertThat(client.getBucketProperties(TEST_BUCKET_NAME).isHnsEnabled()).isFalse();

    assertThrows(expectedType, () -> client.deleteBucket(bucketId));

    assertThat(client.getBucketProperties(TEST_BUCKET_NAME).isHnsEnabled()).isFalse();
    verify(mockStorage, times(1)).get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class));
  }

  /** Returns a mock whose bucket lookups report a flat bucket first and an HNS bucket after. */
  private Storage mockStorageReturningFlatThenHnsBucket() {
    Storage mockStorage = mock(Storage.class);
    Bucket flatBucket = mockBucketWithHns(false);
    Bucket hnsBucket = mockBucketWithHns(true);
    when(flatBucket.getStorageClass()).thenReturn(StorageClass.STANDARD);
    when(hnsBucket.getStorageClass()).thenReturn(StorageClass.STANDARD);
    when(mockStorage.get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class)))
        .thenReturn(flatBucket, hnsBucket);
    return mockStorage;
  }

  private static Stream<Arguments> invalidDeleteBucketInputs() {
    return Stream.of(
        Arguments.of(null, NullPointerException.class),
        Arguments.of(GcsItemId.ROOT, IllegalArgumentException.class),
        Arguments.of(TEST_ITEM_ID, IllegalArgumentException.class),
        Arguments.of(TEST_DIR_ITEM_ID, IllegalArgumentException.class));
  }

  @ParameterizedTest
  @MethodSource("invalidDeleteBucketInputs")
  void deleteBucket_invalidInput_throwsWithoutCallingStorage(
      GcsItemId itemId, Class<? extends Throwable> expectedType) {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);

    assertThrows(expectedType, () -> client.deleteBucket(itemId));

    verify(mockStorage, never()).delete(any(String.class), any(Storage.BucketSourceOption[].class));
  }

  @Test
  void deleteBucket_bucketIdWithContentGeneration_ignoresGeneration() throws IOException {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(eq(TEST_BUCKET_NAME), any(Storage.BucketSourceOption[].class)))
        .thenReturn(true);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);
    GcsItemId bucketIdWithGeneration =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET_NAME)
            .setContentGeneration(TEST_CONTENT_GENERATION)
            .build();

    client.deleteBucket(bucketIdWithGeneration);

    verify(mockStorage).delete(TEST_BUCKET_NAME);
  }

  @Test
  void deleteBucket_bucketIdWithContentGenerationNotFound_stripsGenerationFromError() {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(eq(TEST_BUCKET_NAME), any(Storage.BucketSourceOption[].class)))
        .thenReturn(false);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);
    GcsItemId bucketIdWithGeneration =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET_NAME)
            .setContentGeneration(TEST_CONTENT_GENERATION)
            .build();

    FileNotFoundException e =
        assertThrows(
            FileNotFoundException.class, () -> client.deleteBucket(bucketIdWithGeneration));

    assertThat(e).hasMessageThat().isEqualTo("Bucket not found: " + TEST_BUCKET_NAME);
  }

  @Test
  void deleteBucket_storageForbidden_throwsAccessDeniedException() {
    Storage mockStorage = mock(Storage.class);
    StorageException forbidden = new StorageException(403, "Forbidden");
    when(mockStorage.delete(eq(TEST_BUCKET_NAME), any(Storage.BucketSourceOption[].class)))
        .thenThrow(forbidden);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build();

    AccessDeniedException e =
        assertThrows(AccessDeniedException.class, () -> client.deleteBucket(bucketId));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET_NAME);
    assertThat(e).hasCauseThat().isSameInstanceAs(forbidden);
  }

  private static Stream<StorageException> deleteBucketNotEmptyFailures() {
    return Stream.of(
        new StorageException(409, "The bucket you tried to delete is not empty"),
        new StorageException(412, "Bucket is not empty", mock(FailedPreconditionException.class)));
  }

  @ParameterizedTest
  @MethodSource("deleteBucketNotEmptyFailures")
  void deleteBucket_bucketNotEmpty_throwsDirectoryNotEmptyExceptionWithCause(
      StorageException notEmpty) {
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.delete(eq(TEST_BUCKET_NAME), any(Storage.BucketSourceOption[].class)))
        .thenThrow(notEmpty);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build();

    DirectoryNotEmptyException e =
        assertThrows(DirectoryNotEmptyException.class, () -> client.deleteBucket(bucketId));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET_NAME);
    assertThat(e).hasCauseThat().isSameInstanceAs(notEmpty);
  }

  @Test
  void deleteBucket_otherConflict_throwsGenericIOException() {
    Storage mockStorage = mock(Storage.class);
    StorageException conflict = new StorageException(409, "Conflict");
    when(mockStorage.delete(eq(TEST_BUCKET_NAME), any(Storage.BucketSourceOption[].class)))
        .thenThrow(conflict);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build();

    IOException e = assertThrows(IOException.class, () -> client.deleteBucket(bucketId));

    assertThat(e).isNotInstanceOf(FileAlreadyExistsException.class);
    assertThat(e).isNotInstanceOf(DirectoryNotEmptyException.class);
    assertThat(e).hasMessageThat().isEqualTo("Failed to delete bucket: " + TEST_BUCKET_NAME);
    assertThat(e).hasCauseThat().isSameInstanceAs(conflict);
  }

  @Test
  void deleteBucket_defaultMethodOnUnimplementedClient_throwsUnsupportedOperationException() {
    GcsClient minimalClient = mock(GcsClient.class, Answers.CALLS_REAL_METHODS);
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build();

    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class, () -> minimalClient.deleteBucket(bucketId));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo("deleteBucket is not implemented by " + minimalClient.getClass().getName());
  }

  @Test
  void createFolder_notFound_throwsFileNotFoundException() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    when(mockControlClient.createFolder(any(CreateFolderRequest.class)))
        .thenThrow(mock(NotFoundException.class));

    assertThrows(
        FileNotFoundException.class,
        () -> clientWithMockControl.createFolder(TEST_DIR_ITEM_ID, true));
  }

  @Test
  void createFolder_permissionDenied_throwsAccessDeniedException() {
    StorageControlClient mockControlClient = mock(StorageControlClient.class);
    GcsClientImpl clientWithMockControl = createClientWithMockControl(mockControlClient);
    when(mockControlClient.createFolder(any(CreateFolderRequest.class)))
        .thenThrow(mock(PermissionDeniedException.class));

    assertThrows(
        AccessDeniedException.class,
        () -> clientWithMockControl.createFolder(TEST_DIR_ITEM_ID, true));
  }

  @Test
  void createEmptyObject_rapidBucketLookupAfterFailedCreate_usesGrpcStorage() throws IOException {
    Storage mockHttpStorage = mock(Storage.class);
    Storage mockGrpcStorage = mock(Storage.class);
    Bucket mockBucket = mock(Bucket.class);
    Blob mockBlob = mock(Blob.class);
    BlobAppendableUpload mockUpload = mock(BlobAppendableUpload.class);
    when(mockBucket.getStorageClass()).thenReturn(StorageClass.valueOf(RAPID_STORAGE_CLASS));
    doReturn(mockBucket)
        .when(mockHttpStorage)
        .get(eq(TEST_BUCKET_NAME), any(BucketGetOption.class));
    when(mockGrpcStorage.blobAppendableUpload(
            any(BlobInfo.class),
            any(BlobAppendableUploadConfig.class),
            any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockUpload);
    when(mockUpload.open())
        .thenThrow(new IOException(new StorageException(412, "Precondition Failed")));
    when(mockBlob.getSize()).thenReturn(0L);
    when(mockGrpcStorage.get(
            eq(BlobId.of(TEST_BUCKET_NAME, TEST_DIR)), any(Storage.BlobGetOption[].class)))
        .thenReturn(mockBlob);
    GcsClientImpl client =
        new GcsClientImpl(
            TEST_GCS_CLIENT_OPTIONS,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache()) {
          @Override
          protected Storage createStorage(Optional<Credentials> credentials) {
            return mockHttpStorage;
          }

          @Override
          protected Storage createGrpcStorage(Optional<Credentials> credentials) {
            return mockGrpcStorage;
          }
        };

    client.createEmptyObject(TEST_DIR_ITEM_ID);

    verify(mockGrpcStorage, times(1))
        .get(eq(BlobId.of(TEST_BUCKET_NAME, TEST_DIR)), any(Storage.BlobGetOption[].class));
    verify(mockHttpStorage, never()).get(any(BlobId.class), any(Storage.BlobGetOption[].class));
  }

  @Test
  void gcsClientSignatures_doNotExposeGuavaTypes() {
    ApiSignatureTestUtils.assertNoGuavaTypesInSignatures(
        GcsClient.class,
        GcsReadOptions.class,
        GcsReadOptions.Builder.class,
        GcsReadOptions.builder().getClass(),
        GcsReadOptions.builder().build().getClass(),
        GcsFileSystemOptions.class,
        GcsFileSystemOptions.Builder.class,
        GcsFileSystemOptions.builder().getClass(),
        GcsFileSystemOptions.builder().build().getClass());
  }

  @ParameterizedTest
  @EnumSource(GcsClientOptions.Protocol.class)
  void createStorage_withUserProject_setsQuotaProjectIdWithoutDuplicateHeader(
      GcsClientOptions.Protocol protocol) {
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setProjectId(TEST_PROJECT)
            .setUserProject("billing-project")
            .setProtocol(protocol)
            .build();
    GcsClientImpl client =
        new GcsClientImpl(
            NoCredentials.getInstance(),
            options,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache());
    try {
      StorageOptions storageOptions = client.storage.getOptions();
      assertThat(storageOptions.getQuotaProjectId()).isEqualTo("billing-project");
      assertThat(storageOptions.getMergedHeaderProvider(new NoHeaderProvider()).getHeaders())
          .containsExactly("User-Agent", client.getUserAgent());
    } finally {
      client.close();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "   "})
  void createStorage_withBlankUserProject_leavesQuotaProjectIdNull(String blankUserProject) {
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setProjectId(TEST_PROJECT)
            .setUserProject(blankUserProject)
            .build();
    GcsClientImpl client =
        new GcsClientImpl(
            NoCredentials.getInstance(),
            options,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache());
    try {
      assertThat(client.storage.getOptions().getQuotaProjectId()).isNull();
    } finally {
      client.close();
    }
  }

  @Test
  void createStorage_httpCredentialsWithQuotaProject_sendsOnlyClientUserProject()
      throws IOException {
    List<List<String>> userProjectHeaders = new CopyOnWriteArrayList<>();
    HttpServer server =
        startNotFoundServer(
            exchange -> {
              List<String> values = exchange.getRequestHeaders().get("x-goog-user-project");
              userProjectHeaders.add(
                  values == null ? ImmutableList.of() : ImmutableList.copyOf(values));
            });
    try {
      GcsClientOptions options =
          GcsClientOptions.builder()
              .setProjectId(TEST_PROJECT)
              .setUserProject("client-project")
              .setServiceHost("http://localhost:" + server.getAddress().getPort())
              .build();
      GcsClientImpl client =
          new GcsClientImpl(
              credentialsWithQuotaProject("credential-project"),
              options,
              executorServiceSupplier,
              telemetry,
              newBucketPropertiesCache());
      try {
        client.storage.get(BlobId.of(TEST_BUCKET, TEST_OBJECT));
      } finally {
        client.close();
      }

      assertThat(userProjectHeaders).containsExactly(ImmutableList.of("client-project"));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void createStorage_grpcCredentialsWithQuotaProject_sendsOnlyClientUserProject()
      throws IOException {
    List<List<String>> userProjectHeaders = new CopyOnWriteArrayList<>();
    Server server = startNotFoundGrpcServer(userProjectHeaders);
    try {
      GcsClientOptions options =
          GcsClientOptions.builder()
              .setProjectId(TEST_PROJECT)
              .setUserProject("client-project")
              .setProtocol(GcsClientOptions.Protocol.GRPC)
              .setServiceHost("http://localhost:" + server.getPort())
              .build();
      GcsClientImpl client =
          new GcsClientImpl(
              credentialsWithQuotaProject("credential-project"),
              options,
              executorServiceSupplier,
              telemetry,
              newBucketPropertiesCache());
      try {
        client.storage.get(BlobId.of(TEST_BUCKET, TEST_OBJECT));
      } finally {
        client.close();
      }

      assertThat(userProjectHeaders).containsExactly(ImmutableList.of("client-project"));
    } finally {
      server.shutdownNow();
    }
  }

  @Test
  void openReadChannel_bidiWire_sendsOnlyClientUserProject() throws IOException {
    byte[] payload = "bidi user-project wire test".getBytes(UTF_8);
    List<List<String>> bidiUserProjectHeaders = new CopyOnWriteArrayList<>();
    Server server = startBidiReadGrpcServer(payload, bidiUserProjectHeaders);
    try {
      GcsClientOptions options =
          GcsClientOptions.builder()
              .setProjectId(TEST_PROJECT)
              .setUserProject("client-project")
              .setProtocol(GcsClientOptions.Protocol.BIDI)
              .setServiceHost("http://localhost:" + server.getPort())
              .build();
      GcsClientImpl client =
          new GcsClientImpl(
              credentialsWithQuotaProject("credential-project"),
              options,
              executorServiceSupplier,
              telemetry,
              newBucketPropertiesCache());
      try (VectoredSeekableByteChannel channel =
          client.openReadChannel(TEST_ITEM_ID, GcsReadOptions.builder().build())) {
        ByteBuffer buffer = ByteBuffer.allocate(payload.length);
        while (buffer.hasRemaining()) {
          assertThat(channel.read(buffer)).isGreaterThan(0);
        }
        assertThat(buffer.array()).isEqualTo(payload);
      } finally {
        client.close();
      }

      assertThat(bidiUserProjectHeaders).containsExactly(ImmutableList.of("client-project"));
    } finally {
      server.shutdownNow();
    }
  }

  @Test
  void openReadChannel_bidiWireWithReadOverride_sendsOnlyOverrideUserProject() throws IOException {
    byte[] payload = "bidi override wire test".getBytes(UTF_8);
    List<List<String>> bidiUserProjectHeaders = new CopyOnWriteArrayList<>();
    Server server = startBidiReadGrpcServer(payload, bidiUserProjectHeaders);
    try {
      GcsClientOptions options =
          GcsClientOptions.builder()
              .setProjectId(TEST_PROJECT)
              .setUserProject("client-project")
              .setProtocol(GcsClientOptions.Protocol.BIDI)
              .setServiceHost("http://localhost:" + server.getPort())
              .build();
      GcsClientImpl client =
          new GcsClientImpl(
              credentialsWithQuotaProject("credential-project"),
              options,
              executorServiceSupplier,
              telemetry,
              newBucketPropertiesCache());
      GcsReadOptions readOptions =
          GcsReadOptions.builder().setUserProjectId("channel-project").build();
      try (VectoredSeekableByteChannel channel =
          client.openReadChannel(TEST_ITEM_ID, readOptions)) {
        ByteBuffer buffer = ByteBuffer.allocate(payload.length);
        while (buffer.hasRemaining()) {
          assertThat(channel.read(buffer)).isGreaterThan(0);
        }
        assertThat(buffer.array()).isEqualTo(payload);
      } finally {
        client.close();
      }

      assertThat(bidiUserProjectHeaders).containsExactly(ImmutableList.of("channel-project"));
    } finally {
      server.shutdownNow();
    }
  }

  /**
   * Returns credentials that expose a quota project via both {@link QuotaProjectIdProvider} and
   * {@code x-goog-user-project} request metadata, as user credentials with a {@code
   * quota_project_id} and impersonated credentials do.
   */
  private static Credentials credentialsWithQuotaProject(String quotaProject) {
    return new QuotaProjectCredentials(quotaProject);
  }

  private static final class QuotaProjectCredentials extends Credentials
      implements QuotaProjectIdProvider {
    private final String quotaProject;
    private final Map<String, List<String>> requestMetadata;

    private QuotaProjectCredentials(String quotaProject) {
      this.quotaProject = quotaProject;
      this.requestMetadata =
          ImmutableMap.of(
              "Authorization", ImmutableList.of("Bearer test-token"),
              "x-goog-user-project", ImmutableList.of(quotaProject));
    }

    @Override
    public String getQuotaProjectId() {
      return quotaProject;
    }

    @Override
    public String getAuthenticationType() {
      return "OAuth2";
    }

    @Override
    public Map<String, List<String>> getRequestMetadata(URI uri) {
      return requestMetadata;
    }

    @Override
    public boolean hasRequestMetadata() {
      return true;
    }

    @Override
    public boolean hasRequestMetadataOnly() {
      return true;
    }

    @Override
    public void refresh() {}
  }

  /**
   * Starts a local gRPC server that serves {@code BidiReadObject} with {@code payload} and records
   * the {@code x-goog-user-project} headers of every {@code BidiReadObject} RPC.
   */
  private static Server startBidiReadGrpcServer(
      byte[] payload, List<List<String>> bidiUserProjectHeaders) throws IOException {
    Metadata.Key<String> userProjectKey =
        Metadata.Key.of("x-goog-user-project", Metadata.ASCII_STRING_MARSHALLER);
    String bidiMethodName = StorageGrpc.getBidiReadObjectMethod().getFullMethodName();
    ServerInterceptor recorder =
        new ServerInterceptor() {
          @Override
          public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
              ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
            if (bidiMethodName.equals(call.getMethodDescriptor().getFullMethodName())) {
              Iterable<String> values = headers.getAll(userProjectKey);
              bidiUserProjectHeaders.add(
                  values == null ? ImmutableList.of() : ImmutableList.copyOf(values));
            }
            return next.startCall(call, headers);
          }
        };
    StorageGrpc.StorageImplBase service =
        new StorageGrpc.StorageImplBase() {
          @Override
          public StreamObserver<BidiReadObjectRequest> bidiReadObject(
              StreamObserver<BidiReadObjectResponse> responseObserver) {
            return new StreamObserver<BidiReadObjectRequest>() {
              @Override
              public void onNext(BidiReadObjectRequest request) {
                BidiReadObjectResponse.Builder response = BidiReadObjectResponse.newBuilder();
                if (request.hasReadObjectSpec()) {
                  response
                      .setMetadata(
                          com.google.storage.v2.Object.newBuilder()
                              .setBucket("projects/_/buckets/" + TEST_BUCKET)
                              .setName(TEST_OBJECT)
                              .setGeneration(1L)
                              .setSize(payload.length)
                              .build())
                      .setReadHandle(
                          BidiReadHandle.newBuilder()
                              .setHandle(ByteString.copyFromUtf8("test-handle"))
                              .build());
                }
                for (ReadRange range : request.getReadRangesList()) {
                  int start = Math.toIntExact(range.getReadOffset());
                  int length =
                      range.getReadLength() > 0
                          ? Math.min(Math.toIntExact(range.getReadLength()), payload.length - start)
                          : payload.length - start;
                  ByteString bytes = ByteString.copyFrom(payload, start, length);
                  response.addObjectDataRanges(
                      ObjectRangeData.newBuilder()
                          .setReadRange(
                              ReadRange.newBuilder()
                                  .setReadId(range.getReadId())
                                  .setReadOffset(start)
                                  .setReadLength(length)
                                  .build())
                          .setChecksummedData(
                              ChecksummedData.newBuilder()
                                  .setContent(bytes)
                                  .setCrc32C(
                                      Hashing.crc32c().hashBytes(payload, start, length).asInt()))
                          .setRangeEnd(true)
                          .build());
                }
                responseObserver.onNext(response.build());
              }

              @Override
              public void onError(Throwable t) {
                responseObserver.onCompleted();
              }

              @Override
              public void onCompleted() {
                responseObserver.onCompleted();
              }
            };
          }
        };
    return NettyServerBuilder.forAddress(new InetSocketAddress("localhost", 0))
        .addService(ServerInterceptors.intercept(service, recorder))
        .build()
        .start();
  }

  /**
   * Starts a local gRPC server that records the {@code x-goog-user-project} values of each request
   * and answers object lookups with NOT_FOUND.
   */
  private static Server startNotFoundGrpcServer(List<List<String>> userProjectHeaders)
      throws IOException {
    Metadata.Key<String> userProjectKey =
        Metadata.Key.of("x-goog-user-project", Metadata.ASCII_STRING_MARSHALLER);
    ServerInterceptor recorder =
        new ServerInterceptor() {
          @Override
          public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
              ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
            Iterable<String> values = headers.getAll(userProjectKey);
            userProjectHeaders.add(
                values == null ? ImmutableList.of() : ImmutableList.copyOf(values));
            return next.startCall(call, headers);
          }
        };
    StorageGrpc.StorageImplBase service =
        new StorageGrpc.StorageImplBase() {
          @Override
          public void getObject(
              GetObjectRequest request,
              StreamObserver<com.google.storage.v2.Object> responseObserver) {
            responseObserver.onError(Status.NOT_FOUND.asRuntimeException());
          }
        };
    return NettyServerBuilder.forAddress(new InetSocketAddress("localhost", 0))
        .addService(ServerInterceptors.intercept(service, recorder))
        .build()
        .start();
  }

  @Test
  void createGrpcStorage_withUserProject_setsQuotaProjectId() throws Exception {
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setProjectId(TEST_PROJECT)
            .setUserProject("billing-project")
            .build();
    GcsClientImpl client =
        new GcsClientImpl(
            NoCredentials.getInstance(),
            options,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache());
    try (Storage grpcStorage = client.createGrpcStorage(Optional.of(NoCredentials.getInstance()))) {
      assertThat(grpcStorage.getOptions().getQuotaProjectId()).isEqualTo("billing-project");
      assertThat(
              grpcStorage.getOptions().getMergedHeaderProvider(new NoHeaderProvider()).getHeaders())
          .containsExactly("User-Agent", client.getUserAgent());
    } finally {
      client.close();
    }
  }

  @Test
  void createGrpcStorage_withBlankUserProject_leavesQuotaProjectIdNull() throws Exception {
    GcsClientOptions options =
        GcsClientOptions.builder().setProjectId(TEST_PROJECT).setUserProject("   ").build();
    GcsClientImpl client =
        new GcsClientImpl(
            NoCredentials.getInstance(),
            options,
            executorServiceSupplier,
            telemetry,
            newBucketPropertiesCache());
    try (Storage grpcStorage = client.createGrpcStorage(Optional.of(NoCredentials.getInstance()))) {
      assertThat(grpcStorage.getOptions().getQuotaProjectId()).isNull();
      assertThat(
              grpcStorage.getOptions().getMergedHeaderProvider(new NoHeaderProvider()).getHeaders())
          .containsExactly("User-Agent", client.getUserAgent());
    } finally {
      client.close();
    }
  }

  @Test
  void createStorageControlClient_withUserProject_setsQuotaProjectIdAndNoDuplicateHeader()
      throws Exception {
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setProjectId(TEST_PROJECT)
            .setUserProject("billing-project")
            .build();
    GcsClientImpl localClient = createClientWithMockStorage(mock(Storage.class), options);

    try (StorageControlClient controlClient =
        localClient.createStorageControlClient(Optional.of(NoCredentials.getInstance()))) {
      StorageControlSettings settings = controlClient.getSettings();
      assertThat(settings.getQuotaProjectId()).isEqualTo("billing-project");
      assertThat(settings.getHeaderProvider().getHeaders())
          .containsExactly("User-Agent", localClient.getUserAgent());
    }
  }

  @Test
  void createStorageControlClient_withBlankUserProject_leavesQuotaProjectIdNull() throws Exception {
    GcsClientOptions options =
        GcsClientOptions.builder().setProjectId(TEST_PROJECT).setUserProject("   ").build();
    GcsClientImpl localClient = createClientWithMockStorage(mock(Storage.class), options);

    try (StorageControlClient controlClient =
        localClient.createStorageControlClient(Optional.of(NoCredentials.getInstance()))) {
      assertThat(controlClient.getSettings().getQuotaProjectId()).isNull();
      assertThat(controlClient.getSettings().getHeaderProvider().getHeaders())
          .containsExactly("User-Agent", localClient.getUserAgent());
    }
  }

  @Test
  void getGcsItemInfo_withUserProject_forwardsBlobGetUserProjectOption() throws IOException {
    Storage mockStorage = mock(Storage.class);
    Blob mockBlob = createMockBlob(TEST_BUCKET, TEST_OBJECT);
    BlobId expectedBlobId = BlobId.of(TEST_BUCKET, TEST_OBJECT);
    when(mockStorage.get(eq(expectedBlobId), any(Storage.BlobGetOption[].class)))
        .thenReturn(mockBlob);
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setProjectId(TEST_PROJECT)
            .setUserProject("billing-project")
            .build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, options);

    GcsItemInfo info = client.getGcsItemInfo(TEST_ITEM_ID);

    assertThat(info.getItemId().getBucketName()).isEqualTo(TEST_BUCKET);
    ArgumentCaptor<Storage.BlobGetOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.BlobGetOption[].class);
    verify(mockStorage).get(eq(expectedBlobId), optionsCaptor.capture());
    assertThat(optionsCaptor.getValue())
        .asList()
        .containsExactly(
            Storage.BlobGetOption.fields(GcsClientImpl.BLOB_METADATA_FIELDS_ARRAY),
            Storage.BlobGetOption.userProject("billing-project"))
        .inOrder();
  }

  @Test
  void getGcsItemInfo_withBlankUserProject_omitsUserProjectOption() throws IOException {
    Storage mockStorage = mock(Storage.class);
    Blob mockBlob = createMockBlob(TEST_BUCKET, TEST_OBJECT);
    BlobId expectedBlobId = BlobId.of(TEST_BUCKET, TEST_OBJECT);
    when(mockStorage.get(eq(expectedBlobId), any(Storage.BlobGetOption[].class)))
        .thenReturn(mockBlob);
    GcsClientOptions options =
        GcsClientOptions.builder().setProjectId(TEST_PROJECT).setUserProject("   ").build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, options);

    client.getGcsItemInfo(TEST_ITEM_ID);

    ArgumentCaptor<Storage.BlobGetOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.BlobGetOption[].class);
    verify(mockStorage).get(eq(expectedBlobId), optionsCaptor.capture());
    assertThat(optionsCaptor.getValue())
        .asList()
        .containsExactly(Storage.BlobGetOption.fields(GcsClientImpl.BLOB_METADATA_FIELDS_ARRAY));
  }

  @Test
  void getBucketInfo_withUserProject_forwardsBucketGetUserProjectOption() throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    Storage mockStorage = mock(Storage.class);
    Bucket mockBucket = createMockBucket(TEST_BUCKET);
    when(mockStorage.get(eq(TEST_BUCKET), any(Storage.BucketGetOption[].class)))
        .thenReturn(mockBucket);
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setProjectId(TEST_PROJECT)
            .setUserProject("billing-project")
            .build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, options);

    GcsItemInfo info = client.getBucketInfo(bucketId);

    assertThat(info.getItemId()).isEqualTo(bucketId);
    ArgumentCaptor<Storage.BucketGetOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.BucketGetOption[].class);
    verify(mockStorage).get(eq(TEST_BUCKET), optionsCaptor.capture());
    assertThat(optionsCaptor.getValue())
        .asList()
        .containsExactly(
            Storage.BucketGetOption.fields(GcsClientImpl.BUCKET_METADATA_FIELDS_ARRAY),
            Storage.BucketGetOption.userProject("billing-project"))
        .inOrder();
  }

  @Test
  void getBucketInfo_withBlankUserProject_omitsUserProjectOption() throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    Storage mockStorage = mock(Storage.class);
    Bucket mockBucket = createMockBucket(TEST_BUCKET);
    when(mockStorage.get(eq(TEST_BUCKET), any(Storage.BucketGetOption[].class)))
        .thenReturn(mockBucket);
    GcsClientOptions options =
        GcsClientOptions.builder().setProjectId(TEST_PROJECT).setUserProject("   ").build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, options);

    client.getBucketInfo(bucketId);

    ArgumentCaptor<Storage.BucketGetOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.BucketGetOption[].class);
    verify(mockStorage).get(eq(TEST_BUCKET), optionsCaptor.capture());
    assertThat(optionsCaptor.getValue())
        .asList()
        .containsExactly(
            Storage.BucketGetOption.fields(GcsClientImpl.BUCKET_METADATA_FIELDS_ARRAY));
  }

  @Test
  void getBucketProperties_withUserProject_forwardsBucketGetUserProjectOption() throws IOException {
    Storage mockStorage = mock(Storage.class);
    Bucket mockBucket = mockBucketWithHns(true);
    doReturn(mockBucket).when(mockStorage).get(eq(TEST_HNS_BUCKET), any(BucketGetOption[].class));
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setProjectId(TEST_PROJECT)
            .setUserProject("billing-project")
            .build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, options);

    BucketProperties props = client.getBucketProperties(TEST_HNS_BUCKET);

    assertThat(props.isHnsEnabled()).isTrue();
    ArgumentCaptor<BucketGetOption[]> optionsCaptor =
        ArgumentCaptor.forClass(BucketGetOption[].class);
    verify(mockStorage).get(eq(TEST_HNS_BUCKET), optionsCaptor.capture());
    assertThat(optionsCaptor.getValue())
        .asList()
        .containsExactly(
            BucketGetOption.fields(
                Storage.BucketField.HIERARCHICAL_NAMESPACE, Storage.BucketField.STORAGE_CLASS),
            BucketGetOption.userProject("billing-project"))
        .inOrder();
  }

  @Test
  void getBucketProperties_withBlankUserProject_omitsUserProjectOption() throws IOException {
    Storage mockStorage = mock(Storage.class);
    Bucket mockBucket = mockBucketWithHns(false);
    doReturn(mockBucket).when(mockStorage).get(eq(TEST_FLAT_BUCKET), any(BucketGetOption[].class));
    GcsClientOptions options =
        GcsClientOptions.builder().setProjectId(TEST_PROJECT).setUserProject("   ").build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, options);

    client.getBucketProperties(TEST_FLAT_BUCKET);

    ArgumentCaptor<BucketGetOption[]> optionsCaptor =
        ArgumentCaptor.forClass(BucketGetOption[].class);
    verify(mockStorage).get(eq(TEST_FLAT_BUCKET), optionsCaptor.capture());
    assertThat(optionsCaptor.getValue())
        .asList()
        .containsExactly(
            BucketGetOption.fields(
                Storage.BucketField.HIERARCHICAL_NAMESPACE, Storage.BucketField.STORAGE_CLASS));
  }

  @Test
  void listFirstObjectWithPrefix_withUserProject_forwardsBlobListUserProjectOption()
      throws IOException {
    GcsItemId prefixId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_DIR).build();
    Blob mockBlob = createMockBlob(TEST_BUCKET, TEST_DIR + "file.txt");
    Storage mockStorage = createMockStorageWithBlobs(TEST_BUCKET, mockBlob);
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setProjectId(TEST_PROJECT)
            .setUserProject("billing-project")
            .build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, options);

    Optional<GcsItemInfo> result = client.listFirstObjectWithPrefix(prefixId);

    assertThat(result).isPresent();
    ArgumentCaptor<Storage.BlobListOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.BlobListOption[].class);
    verify(mockStorage).list(eq(TEST_BUCKET), optionsCaptor.capture());
    assertThat(optionsCaptor.getValue())
        .asList()
        .contains(Storage.BlobListOption.userProject("billing-project"));
  }

  @Test
  void listFirstObjectWithPrefix_withBlankUserProject_omitsUserProjectOption() throws IOException {
    GcsItemId prefixId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_DIR).build();
    Storage mockStorage = createMockStorageWithBlobs(TEST_BUCKET);
    GcsClientOptions options =
        GcsClientOptions.builder().setProjectId(TEST_PROJECT).setUserProject("   ").build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, options);

    Optional<GcsItemInfo> result = client.listFirstObjectWithPrefix(prefixId);

    assertThat(result).isEmpty();
    ArgumentCaptor<Storage.BlobListOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.BlobListOption[].class);
    verify(mockStorage).list(eq(TEST_BUCKET), optionsCaptor.capture());
    assertThat(
            Arrays.stream(optionsCaptor.getValue())
                .anyMatch(option -> option.toString().contains("USER_PROJECT")))
        .isFalse();
  }

  @Test
  void createWriteChannel_withNullWriteOptions_inheritsClientUserProject() throws IOException {
    Storage.BlobWriteOption[] options = captureWriteSessionOptions(null);

    assertThat(options)
        .asList()
        .containsExactly(
            Storage.BlobWriteOption.disableGzipContent(),
            Storage.BlobWriteOption.userProject("billing-project"))
        .inOrder();
  }

  @Test
  void createWriteChannel_withDefaultWriteOptions_inheritsClientUserProject() throws IOException {
    Storage.BlobWriteOption[] options =
        captureWriteSessionOptions(GcsWriteOptions.builder().build());

    assertThat(options)
        .asList()
        .containsExactly(
            Storage.BlobWriteOption.disableGzipContent(),
            Storage.BlobWriteOption.userProject("billing-project"))
        .inOrder();
  }

  @Test
  void createWriteChannel_withWriteUserProjectOverride_usesOverride() throws IOException {
    Storage.BlobWriteOption[] options =
        captureWriteSessionOptions(
            GcsWriteOptions.builder().setUserProject("override-proj").build());

    assertThat(options)
        .asList()
        .containsExactly(
            Storage.BlobWriteOption.disableGzipContent(),
            Storage.BlobWriteOption.userProject("override-proj"))
        .inOrder();
  }

  private Storage.BlobWriteOption[] captureWriteSessionOptions(
      @Nullable GcsWriteOptions writeOptions) throws IOException {
    Storage mockStorage = mock(Storage.class);
    BlobWriteSession mockSession = mock(BlobWriteSession.class);
    when(mockStorage.blobWriteSession(any(BlobInfo.class), any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockSession);
    when(mockSession.open()).thenReturn(mock(WritableByteChannel.class));
    @SuppressWarnings("unchecked")
    ApiFuture<BlobInfo> mockResult = mock(ApiFuture.class);
    when(mockSession.getResult()).thenReturn(mockResult);
    GcsClientImpl client = createClientWithMockStorage(mockStorage, billingProjectClientOptions());

    try (WritableByteChannel channel = client.createWriteChannel(TEST_ITEM_ID, writeOptions)) {
      assertThat(channel).isNotNull();
    }

    ArgumentCaptor<Storage.BlobWriteOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.BlobWriteOption[].class);
    verify(mockStorage).blobWriteSession(any(BlobInfo.class), optionsCaptor.capture());
    return optionsCaptor.getValue();
  }

  private static GcsClientOptions billingProjectClientOptions() {
    return GcsClientOptions.builder()
        .setProjectId(TEST_PROJECT)
        .setUserProject("billing-project")
        .build();
  }

  @Test
  void createWriteChannel_bidiEnabledWithDefaultWriteOptions_inheritsClientUserProject()
      throws IOException {
    Storage mockStorage = mock(Storage.class);
    BlobAppendableUpload mockUpload = mock(BlobAppendableUpload.class);
    AppendableUploadWriteableByteChannel mockAppendChannel =
        mock(AppendableUploadWriteableByteChannel.class);
    when(mockStorage.blobAppendableUpload(
            any(BlobInfo.class),
            any(BlobAppendableUploadConfig.class),
            any(Storage.BlobWriteOption[].class)))
        .thenReturn(mockUpload);
    when(mockUpload.open()).thenReturn(mockAppendChannel);
    when(mockAppendChannel.isOpen()).thenReturn(true);

    GcsClientOptions clientOptions =
        GcsClientOptions.builder()
            .setProjectId(TEST_PROJECT)
            .setProtocol(GcsClientOptions.Protocol.BIDI)
            .setUserProject("billing-project")
            .build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, clientOptions);

    try (WritableByteChannel channel =
        client.createWriteChannel(
            TEST_ITEM_ID, GcsWriteOptions.builder().setBidiWriteEnabled(true).build())) {
      assertThat(channel).isInstanceOf(GcsBidiWriteChannel.class);
    }

    ArgumentCaptor<Storage.BlobWriteOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.BlobWriteOption[].class);
    verify(mockStorage)
        .blobAppendableUpload(
            any(BlobInfo.class), any(BlobAppendableUploadConfig.class), optionsCaptor.capture());
    assertThat(optionsCaptor.getValue())
        .asList()
        .containsExactly(
            Storage.BlobWriteOption.disableGzipContent(),
            Storage.BlobWriteOption.userProject("billing-project"))
        .inOrder();
  }

  @Test
  void createEmptyObject_withDefaultWriteOptions_inheritsClientUserProject() throws IOException {
    Storage.BlobTargetOption[] options =
        captureCreateEmptyObjectOptions(GcsWriteOptions.builder().build());

    assertThat(options)
        .asList()
        .containsExactly(
            Storage.BlobTargetOption.disableGzipContent(),
            Storage.BlobTargetOption.userProject("billing-project"))
        .inOrder();
  }

  @Test
  void createEmptyObject_withWriteUserProjectOverride_usesOverride() throws IOException {
    Storage.BlobTargetOption[] options =
        captureCreateEmptyObjectOptions(
            GcsWriteOptions.builder().setUserProject("override-proj").build());

    assertThat(options)
        .asList()
        .containsExactly(
            Storage.BlobTargetOption.disableGzipContent(),
            Storage.BlobTargetOption.userProject("override-proj"))
        .inOrder();
  }

  private Storage.BlobTargetOption[] captureCreateEmptyObjectOptions(GcsWriteOptions writeOptions)
      throws IOException {
    Storage mockStorage = mock(Storage.class);
    Bucket mockBucket = mockBucketWithHns(false);
    when(mockBucket.getStorageClass()).thenReturn(StorageClass.STANDARD);
    doReturn(mockBucket).when(mockStorage).get(eq(TEST_BUCKET), any(BucketGetOption[].class));
    GcsClientImpl client = createClientWithMockStorage(mockStorage, billingProjectClientOptions());

    client.createEmptyObject(TEST_ITEM_ID, writeOptions);

    ArgumentCaptor<Storage.BlobTargetOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.BlobTargetOption[].class);
    verify(mockStorage).create(any(BlobInfo.class), optionsCaptor.capture());
    return optionsCaptor.getValue();
  }

  @Test
  void createEmptyObject_directoryLookupAfter412_inheritsClientUserProject() throws IOException {
    Storage mockStorage = mock(Storage.class);
    Bucket mockBucket = mockBucketWithHns(false);
    when(mockBucket.getStorageClass()).thenReturn(StorageClass.STANDARD);
    doReturn(mockBucket).when(mockStorage).get(eq(TEST_BUCKET_NAME), any(BucketGetOption[].class));
    when(mockStorage.create(any(BlobInfo.class), any(Storage.BlobTargetOption[].class)))
        .thenThrow(new StorageException(412, "Precondition Failed"));
    Blob mockZeroByteBlob = mock(Blob.class);
    when(mockZeroByteBlob.getSize()).thenReturn(0L);
    BlobId expectedDirBlobId = BlobId.of(TEST_BUCKET_NAME, TEST_DIR);
    when(mockStorage.get(eq(expectedDirBlobId), any(Storage.BlobGetOption[].class)))
        .thenReturn(mockZeroByteBlob);

    GcsClientOptions clientOptions =
        GcsClientOptions.builder()
            .setProjectId(TEST_PROJECT)
            .setUserProject("billing-project")
            .build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, clientOptions);

    client.createEmptyObject(TEST_DIR_ITEM_ID, GcsWriteOptions.builder().build());

    ArgumentCaptor<Storage.BlobGetOption[]> getOptionsCaptor =
        ArgumentCaptor.forClass(Storage.BlobGetOption[].class);
    verify(mockStorage).get(eq(expectedDirBlobId), getOptionsCaptor.capture());
    assertThat(getOptionsCaptor.getValue())
        .asList()
        .containsExactly(
            Storage.BlobGetOption.fields(Storage.BlobField.SIZE),
            Storage.BlobGetOption.userProject("billing-project"))
        .inOrder();
  }

  @Test
  void openReadChannel_httpItemInfoWithDefaultReadOptions_inheritsClientUserProject()
      throws IOException {
    Storage.BlobSourceOption[] options =
        captureHttpReaderOptions(/* byItemId= */ false, GcsReadOptions.builder().build());

    assertThat(options)
        .asList()
        .containsExactly(Storage.BlobSourceOption.userProject("billing-project"));
  }

  @Test
  void openReadChannel_httpItemIdWithDefaultReadOptions_inheritsClientUserProject()
      throws IOException {
    Storage.BlobSourceOption[] options =
        captureHttpReaderOptions(/* byItemId= */ true, GcsReadOptions.builder().build());

    assertThat(options)
        .asList()
        .containsExactly(Storage.BlobSourceOption.userProject("billing-project"));
  }

  @Test
  void openReadChannel_httpItemInfoWithReadUserProjectOverride_usesOverride() throws IOException {
    Storage.BlobSourceOption[] options =
        captureHttpReaderOptions(
            /* byItemId= */ false,
            GcsReadOptions.builder().setUserProjectId("read-override").build());

    assertThat(options)
        .asList()
        .containsExactly(Storage.BlobSourceOption.userProject("read-override"));
  }

  private Storage.BlobSourceOption[] captureHttpReaderOptions(
      boolean byItemId, GcsReadOptions readOptions) throws IOException {
    Storage mockStorage = mock(Storage.class);
    ReadChannel mockReadChannel = mock(ReadChannel.class);
    when(mockStorage.reader(any(BlobId.class), any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    when(mockReadChannel.isOpen()).thenReturn(true);
    GcsClientImpl client = createClientWithMockStorage(mockStorage, billingProjectClientOptions());

    try (SeekableByteChannel channel = openReadChannel(client, byItemId, readOptions)) {
      assertThat(channel.isOpen()).isTrue();
    }

    ArgumentCaptor<Storage.BlobSourceOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.BlobSourceOption[].class);
    verify(mockStorage).reader(any(BlobId.class), optionsCaptor.capture());
    return optionsCaptor.getValue();
  }

  private static SeekableByteChannel openReadChannel(
      GcsClientImpl client, boolean byItemId, GcsReadOptions readOptions) throws IOException {
    if (byItemId) {
      return client.openReadChannel(TEST_ITEM_ID, readOptions);
    }
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(TEST_ITEM_ID)
            .setSize(128L)
            .setContentGeneration(1L)
            .build();
    return client.openReadChannel(itemInfo, readOptions);
  }

  @Test
  void openReadChannel_bidiItemInfoWithDefaultReadOptions_inheritsClientUserProject()
      throws IOException {
    Storage.BlobSourceOption[] options =
        captureBidiReadSessionOptions(/* byItemId= */ false, GcsReadOptions.builder().build());

    assertThat(options)
        .asList()
        .containsExactly(Storage.BlobSourceOption.userProject("billing-project"));
  }

  @Test
  void openReadChannel_bidiItemIdWithDefaultReadOptions_inheritsClientUserProject()
      throws IOException {
    Storage.BlobSourceOption[] options =
        captureBidiReadSessionOptions(/* byItemId= */ true, GcsReadOptions.builder().build());

    assertThat(options)
        .asList()
        .containsExactly(Storage.BlobSourceOption.userProject("billing-project"));
  }

  @Test
  void openReadChannel_bidiItemIdWithReadUserProjectOverride_usesOverride() throws IOException {
    Storage.BlobSourceOption[] options =
        captureBidiReadSessionOptions(
            /* byItemId= */ true,
            GcsReadOptions.builder().setUserProjectId("read-override").build());

    assertThat(options)
        .asList()
        .containsExactly(Storage.BlobSourceOption.userProject("read-override"));
  }

  private Storage.BlobSourceOption[] captureBidiReadSessionOptions(
      boolean byItemId, GcsReadOptions readOptions) throws IOException {
    Storage mockStorage = mock(Storage.class);
    @SuppressWarnings("unchecked")
    ApiFuture<BlobReadSession> mockSessionFuture = mock(ApiFuture.class);
    BlobId expectedBlobId = BlobId.of(TEST_BUCKET, TEST_OBJECT);
    when(mockStorage.blobReadSession(eq(expectedBlobId), any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockSessionFuture);
    GcsClientOptions clientOptions =
        billingProjectClientOptions().toBuilder()
            .setProtocol(GcsClientOptions.Protocol.BIDI)
            .build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, clientOptions);

    try (SeekableByteChannel channel = openReadChannel(client, byItemId, readOptions)) {
      assertThat(channel.isOpen()).isTrue();
    }

    ArgumentCaptor<Storage.BlobSourceOption[]> optionsCaptor =
        ArgumentCaptor.forClass(Storage.BlobSourceOption[].class);
    verify(mockStorage).blobReadSession(eq(expectedBlobId), optionsCaptor.capture());
    return optionsCaptor.getValue();
  }

  @Test
  void openReadChannel_httpItemIdLazySize_forwardsReadUserProjectOverrideToBlobGet()
      throws IOException {
    BlobId expectedBlobId = BlobId.of(TEST_BUCKET, TEST_OBJECT);
    Blob mockBlob = createMockBlob(TEST_BUCKET, TEST_OBJECT);
    when(mockBlob.getSize()).thenReturn(256L);
    Storage mockStorage = mock(Storage.class);
    ReadChannel mockReadChannel = mock(ReadChannel.class);
    when(mockStorage.reader(eq(expectedBlobId), any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    when(mockReadChannel.isOpen()).thenReturn(true);
    when(mockStorage.get(eq(expectedBlobId), any(Storage.BlobGetOption[].class)))
        .thenReturn(mockBlob);
    GcsClientImpl client = createClientWithMockStorage(mockStorage, billingProjectClientOptions());

    try (SeekableByteChannel channel =
        client.openReadChannel(
            TEST_ITEM_ID, GcsReadOptions.builder().setUserProjectId("read-override").build())) {
      assertThat(channel.size()).isEqualTo(256L);
    }

    ArgumentCaptor<Storage.BlobGetOption[]> getCaptor =
        ArgumentCaptor.forClass(Storage.BlobGetOption[].class);
    verify(mockStorage).get(eq(expectedBlobId), getCaptor.capture());
    assertThat(getCaptor.getValue())
        .asList()
        .containsExactly(
            Storage.BlobGetOption.fields(GcsClientImpl.BLOB_METADATA_FIELDS_ARRAY),
            Storage.BlobGetOption.userProject("read-override"))
        .inOrder();
  }

  @Test
  void openReadChannel_bidiItemIdLazySize_forwardsReadUserProjectToBlobGet() throws IOException {
    BlobId expectedBlobId = BlobId.of(TEST_BUCKET, TEST_OBJECT);
    Blob mockBlob = createMockBlob(TEST_BUCKET, TEST_OBJECT);
    when(mockBlob.getSize()).thenReturn(256L);
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.blobReadSession(
            eq(expectedBlobId), eq(Storage.BlobSourceOption.userProject("standalone-read-proj"))))
        .thenReturn(com.google.api.core.ApiFutures.immediateFailedFuture(new IOException("boom")));
    when(mockStorage.get(eq(expectedBlobId), any(Storage.BlobGetOption[].class)))
        .thenReturn(mockBlob);
    GcsClientImpl client = createClientWithMockStorage(mockStorage, bidiClientOptions());

    try (SeekableByteChannel channel =
        client.openReadChannel(
            TEST_ITEM_ID,
            GcsReadOptions.builder().setUserProjectId("standalone-read-proj").build())) {
      assertThat(channel.size()).isEqualTo(256L);
    }

    ArgumentCaptor<Storage.BlobGetOption[]> getCaptor =
        ArgumentCaptor.forClass(Storage.BlobGetOption[].class);
    verify(mockStorage).get(eq(expectedBlobId), getCaptor.capture());
    assertThat(getCaptor.getValue())
        .asList()
        .containsExactly(
            Storage.BlobGetOption.fields(GcsClientImpl.BLOB_METADATA_FIELDS_ARRAY),
            Storage.BlobGetOption.userProject("standalone-read-proj"))
        .inOrder();
  }

  @Test
  void createBucket_withPaddedUserProject_passesTrimmedUserProjectOption() throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientOptions options =
        GcsClientOptions.builder()
            .setProjectId(TEST_PROJECT)
            .setUserProject("  billing-project  ")
            .build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, options);

    client.createBucket(TEST_BUCKET_NAME);

    ArgumentCaptor<Storage.BucketTargetOption[]> targetCaptor =
        ArgumentCaptor.forClass(Storage.BucketTargetOption[].class);
    verify(mockStorage).create(eq(BucketInfo.of(TEST_BUCKET_NAME)), targetCaptor.capture());
    assertThat(targetCaptor.getValue())
        .asList()
        .containsExactly(Storage.BucketTargetOption.userProject("billing-project"));
  }

  @Test
  void createBucket_withBlankUserProject_omitsUserProjectOption() throws IOException {
    Storage mockStorage = mock(Storage.class);
    GcsClientOptions options =
        GcsClientOptions.builder().setProjectId(TEST_PROJECT).setUserProject("   ").build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, options);

    client.createBucket(TEST_BUCKET_NAME);

    ArgumentCaptor<Storage.BucketTargetOption[]> targetCaptor =
        ArgumentCaptor.forClass(Storage.BucketTargetOption[].class);
    verify(mockStorage).create(eq(BucketInfo.of(TEST_BUCKET_NAME)), targetCaptor.capture());
    assertThat(targetCaptor.getValue()).isEmpty();
  }

  @Test
  void getBucketProperties_forbiddenAccessWithUserProject_returnsDisabledHnsAndRapid()
      throws Exception {
    Storage mockStorage = mock(Storage.class);
    GcsClientImpl client = createClientWithMockStorage(mockStorage, billingProjectClientOptions());
    doThrow(new StorageException(403, "Forbidden"))
        .when(mockStorage)
        .get(eq(TEST_FORBIDDEN_BUCKET), any(BucketGetOption[].class));

    BucketProperties properties = client.getBucketProperties(TEST_FORBIDDEN_BUCKET);

    assertThat(properties.isHnsEnabled()).isFalse();
    assertThat(properties.isRapid()).isFalse();
  }

  @Test
  void listObjectsPage_defaultMethodOnUnimplementedClient_throwsUnsupportedOperationException() {
    GcsClient minimalClient = mock(GcsClient.class, Answers.CALLS_REAL_METHODS);

    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class,
            () -> minimalClient.listObjectsPage(TEST_DIR_ITEM_ID, GcsListOptions.LIST_DIRECTORY));

    assertThat(e).hasMessageThat().contains("listObjectsPage is not implemented by");
  }

  @Test
  void listObjectsPage_localStorageRecursive_returnsAllObjectsUnderPrefix() throws IOException {
    String bucket = "local-rec-bucket";
    StorageTestUtils.createBlobInStorage(storage, BlobId.of(bucket, "rec/"), "");
    StorageTestUtils.createBlobInStorage(storage, BlobId.of(bucket, "rec/a.txt"), "a");
    StorageTestUtils.createBlobInStorage(storage, BlobId.of(bucket, "rec/sub/b.txt"), "b");
    StorageTestUtils.createBlobInStorage(storage, BlobId.of(bucket, "other/c.txt"), "c");
    GcsItemId prefixId = GcsItemId.builder().setBucketName(bucket).setObjectName("rec/").build();

    GcsListPage<GcsItemInfo> page =
        gcsClient.listObjectsPage(prefixId, GcsListOptions.LIST_RECURSIVE);

    assertThat(page.getItems().stream().map(i -> i.getItemId().getObjectName().orElse("")))
        .containsExactly("rec/a.txt", "rec/sub/b.txt");
    assertThat(page.getPrefixes()).isEmpty();
    assertThat(page.getPrefixObject()).isPresent();
    assertThat(page.getPrefixObject().get().getItemId().getObjectName()).hasValue("rec/");
  }

  @Test
  void listObjectsPage_allOptionsSet_forwardsExactBlobListOptionsUnchanged() throws IOException {
    Storage mockStorage = createMockStorageWithBlobs(TEST_BUCKET_NAME);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);
    GcsListOptions options =
        GcsListOptions.builder()
            .setDelimiter("/")
            .setIncludeFoldersAsPrefixes(true)
            .setPageSize(25)
            .setPageToken("tok-1")
            .setStartOffset("dir/a")
            .setEndOffset("dir/z")
            .setMatchGlob("dir/*.parquet")
            .setFields(GcsListOptions.ListField.NAME)
            .build();
    ArgumentCaptor<BlobListOption[]> captor = ArgumentCaptor.forClass(BlobListOption[].class);

    client.listObjectsPage(TEST_DIR_ITEM_ID, options);

    verify(mockStorage).list(eq(TEST_BUCKET_NAME), captor.capture());
    assertThat(Arrays.asList(captor.getValue()))
        .containsExactly(
            BlobListOption.prefix(TEST_DIR),
            BlobListOption.delimiter("/"),
            BlobListOption.includeTrailingDelimiter(),
            BlobListOption.includeFolders(true),
            BlobListOption.pageSize(25),
            BlobListOption.pageToken("tok-1"),
            BlobListOption.startOffset("dir/a"),
            BlobListOption.endOffset("dir/z"),
            BlobListOption.matchGlob("dir/*.parquet"),
            BlobListOption.fields(BlobField.NAME, BlobField.BUCKET));
  }

  @Test
  void listObjectsPage_clearedDelimiterDefaultPageSizeAndFields_usesDefaultsAndOmitsDelimiter()
      throws IOException {
    Storage mockStorage = createMockStorageWithBlobs(TEST_BUCKET_NAME);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);
    GcsListOptions options = GcsListOptions.builder().clearDelimiter().build();
    ArgumentCaptor<BlobListOption[]> captor = ArgumentCaptor.forClass(BlobListOption[].class);

    client.listObjectsPage(GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).build(), options);

    verify(mockStorage).list(eq(TEST_BUCKET_NAME), captor.capture());
    BlobField[] defaultFields = GcsClientImpl.resolveBlobFields(options);
    assertThat(defaultFields).hasLength(12);
    assertThat(Arrays.asList(defaultFields)).doesNotContain(BlobField.STORAGE_CLASS);
    assertThat(Arrays.asList(captor.getValue()))
        .containsExactly(
            BlobListOption.prefix(""),
            BlobListOption.pageSize(GcsListOptions.DEFAULT_MAX_LIST_ITEMS_PER_CALL),
            BlobListOption.fields(defaultFields));
  }

  @ParameterizedTest
  @MethodSource("channelOnlyUserProjectCases")
  void listObjectsPage_channelOnlyUserProjects_omitsUserProject(
      String readProject, String writeProject) throws IOException {
    Storage mockStorage = createMockStorageWithBlobs(TEST_BUCKET_NAME);
    GcsReadOptions.Builder readBuilder = GcsReadOptions.builder();
    if (readProject != null) {
      readBuilder.setUserProjectId(readProject);
    }
    GcsWriteOptions.Builder writeBuilder = GcsWriteOptions.builder();
    if (writeProject != null) {
      writeBuilder.setUserProject(writeProject);
    }
    GcsClientOptions clientOpts =
        TEST_GCS_CLIENT_OPTIONS.toBuilder()
            .setGcsReadOptions(readBuilder.build())
            .setGcsWriteOptions(writeBuilder.build())
            .build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, clientOpts);
    ArgumentCaptor<BlobListOption[]> captor = ArgumentCaptor.forClass(BlobListOption[].class);

    client.listObjectsPage(TEST_DIR_ITEM_ID, GcsListOptions.EMPTINESS_CHECK_FLAT);

    verify(mockStorage).list(eq(TEST_BUCKET_NAME), captor.capture());
    assertThat(
            Arrays.stream(captor.getValue())
                .anyMatch(option -> option.toString().contains("USER_PROJECT")))
        .isFalse();
  }

  @Test
  void listObjectsPage_clientUserProject_forwardsClientUserProject() throws IOException {
    Storage mockStorage = createMockStorageWithBlobs(TEST_BUCKET_NAME);
    GcsClientOptions clientOpts =
        TEST_GCS_CLIENT_OPTIONS.toBuilder().setUserProject("client-proj").build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, clientOpts);
    ArgumentCaptor<BlobListOption[]> captor = ArgumentCaptor.forClass(BlobListOption[].class);

    client.listObjectsPage(TEST_DIR_ITEM_ID, GcsListOptions.EMPTINESS_CHECK_FLAT);

    verify(mockStorage).list(eq(TEST_BUCKET_NAME), captor.capture());
    assertThat(Arrays.asList(captor.getValue()))
        .contains(BlobListOption.userProject("client-proj"));
  }

  @Test
  void listObjectsPage_clientAndReadUserProject_forwardsClientUserProject() throws IOException {
    Storage mockStorage = createMockStorageWithBlobs(TEST_BUCKET_NAME);
    GcsClientOptions clientOpts =
        TEST_GCS_CLIENT_OPTIONS.toBuilder()
            .setUserProject("client-proj")
            .setGcsReadOptions(GcsReadOptions.builder().setUserProjectId("read-proj").build())
            .setGcsWriteOptions(GcsWriteOptions.builder().setUserProject("write-proj").build())
            .build();
    GcsClientImpl client = createClientWithMockStorage(mockStorage, clientOpts);
    ArgumentCaptor<BlobListOption[]> captor = ArgumentCaptor.forClass(BlobListOption[].class);

    client.listObjectsPage(TEST_DIR_ITEM_ID, GcsListOptions.EMPTINESS_CHECK_FLAT);

    verify(mockStorage).list(eq(TEST_BUCKET_NAME), captor.capture());
    assertThat(Arrays.asList(captor.getValue()))
        .contains(BlobListOption.userProject("client-proj"));
    assertThat(Arrays.asList(captor.getValue()))
        .doesNotContain(BlobListOption.userProject("read-proj"));
    assertThat(Arrays.asList(captor.getValue()))
        .doesNotContain(BlobListOption.userProject("write-proj"));
  }

  @Test
  void listObjectsPage_selfDirectoryMarkerExcluded_surfacesInPrefixObject() throws IOException {
    Blob selfMarker = createMockBlob(TEST_BUCKET_NAME, TEST_DIR);
    Blob syntheticSelf = createMockDirectoryPrefixBlob(TEST_BUCKET_NAME, TEST_DIR);
    Blob child = createMockBlob(TEST_BUCKET_NAME, TEST_DIR + "file.parquet");
    Storage mockStorage =
        createMockStorageWithBlobs(TEST_BUCKET_NAME, selfMarker, syntheticSelf, child);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);
    GcsListOptions options =
        GcsListOptions.LIST_DIRECTORY.toBuilder().setIncludePrefixObject(false).build();

    GcsListPage<GcsItemInfo> page = client.listObjectsPage(TEST_DIR_ITEM_ID, options);

    assertThat(page.getPrefixes()).isEmpty();
    assertThat(page.getPrefixObject()).isPresent();
    assertThat(page.getPrefixObject().get().getItemId().getObjectName()).hasValue(TEST_DIR);
    assertThat(page.getItems().stream().map(i -> i.getItemId().getObjectName().orElse("")))
        .containsExactly(TEST_DIR + "file.parquet");
  }

  @Test
  void listObjectsPage_selfDirectoryMarkerIncluded_surfacesInItems() throws IOException {
    Blob selfMarker = createMockBlob(TEST_BUCKET_NAME, TEST_DIR);
    Blob syntheticSelf = createMockDirectoryPrefixBlob(TEST_BUCKET_NAME, TEST_DIR);
    Blob child = createMockBlob(TEST_BUCKET_NAME, TEST_DIR + "file.parquet");
    Storage mockStorage =
        createMockStorageWithBlobs(TEST_BUCKET_NAME, selfMarker, syntheticSelf, child);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);
    GcsListOptions options =
        GcsListOptions.LIST_DIRECTORY.toBuilder().setIncludePrefixObject(true).build();

    GcsListPage<GcsItemInfo> page = client.listObjectsPage(TEST_DIR_ITEM_ID, options);

    assertThat(page.getPrefixes()).isEmpty();
    assertThat(page.getPrefixObject()).isEmpty();
    assertThat(page.getItems().stream().map(i -> i.getItemId().getObjectName().orElse("")))
        .containsExactly(TEST_DIR, TEST_DIR + "file.parquet")
        .inOrder();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void listObjectsPage_childPlaceholderAndSyntheticPrefixes_deduplicatesAndSkipsFromBlobOnPrefixes(
      boolean syntheticFirst) throws IOException {
    Blob realSub = createMockBlob(TEST_BUCKET_NAME, "dir/sub/");
    Blob syntheticSub = createMockDirectoryPrefixBlob(TEST_BUCKET_NAME, "dir/sub/");
    Blob syntheticOther = createMockDirectoryPrefixBlob(TEST_BUCKET_NAME, "dir/other/");
    Blob[] blobs =
        syntheticFirst
            ? new Blob[] {syntheticSub, realSub, syntheticOther}
            : new Blob[] {realSub, syntheticSub, syntheticOther};
    Storage mockStorage = createMockStorageWithBlobs(TEST_BUCKET_NAME, blobs);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);

    GcsListPage<GcsItemInfo> page =
        client.listObjectsPage(TEST_DIR_ITEM_ID, GcsListOptions.LIST_DIRECTORY);

    assertThat(page.getItems()).hasSize(1);
    assertThat(page.getItems().get(0).getItemType())
        .isEqualTo(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY);
    assertThat(page.getPrefixes())
        .containsExactly(
            GcsItemId.builder()
                .setBucketName(TEST_BUCKET_NAME)
                .setObjectName("dir/other/")
                .build());
    verify(syntheticSub, never()).getSize();
    verify(syntheticOther, never()).getSize();
  }

  @Test
  @SuppressWarnings("unchecked")
  void listObjectsPage_nullBlobEntry_skipsNullEntry() throws IOException {
    Blob blob = createMockBlob(TEST_BUCKET_NAME, TEST_DIR + "cold.parquet");
    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.getValues()).thenReturn(Arrays.asList(null, blob));
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.list(eq(TEST_BUCKET_NAME), any(BlobListOption[].class))).thenReturn(mockPage);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);

    GcsListPage<GcsItemInfo> page =
        client.listObjectsPage(TEST_DIR_ITEM_ID, GcsListOptions.LIST_DIRECTORY);

    assertThat(page.getItems()).hasSize(1);
    assertThat(page.getItems().get(0).getItemId().getObjectName())
        .hasValue(TEST_DIR + "cold.parquet");
  }

  @Test
  @SuppressWarnings("unchecked")
  void listObjectsPage_grpcEmptyNextPageToken_normalizesToAbsentNextPage() throws IOException {
    Blob blob = createMockBlob(TEST_BUCKET_NAME, TEST_DIR + "cold.parquet");
    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.getValues()).thenReturn(ImmutableList.of(blob));
    when(mockPage.getNextPageToken()).thenReturn("");
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.list(eq(TEST_BUCKET_NAME), any(BlobListOption[].class))).thenReturn(mockPage);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);

    GcsListPage<GcsItemInfo> page =
        client.listObjectsPage(TEST_DIR_ITEM_ID, GcsListOptions.LIST_DIRECTORY);

    assertThat(page.getNextPageToken()).isEmpty();
    assertThat(page.hasNextPage()).isFalse();
  }

  @Test
  @SuppressWarnings("unchecked")
  void listObjectsPage_singleRpcDefaultOptions_requestsDefaultPageSizeAndDoesNotIterateAll()
      throws IOException {
    Blob blob = createMockBlob(TEST_BUCKET_NAME, TEST_DIR + "cold.parquet");
    Page<Blob> mockPage = mock(Page.class);
    when(mockPage.getValues()).thenReturn(ImmutableList.of(blob));
    Storage mockStorage = mock(Storage.class);
    when(mockStorage.list(eq(TEST_BUCKET_NAME), any(BlobListOption[].class))).thenReturn(mockPage);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);
    ArgumentCaptor<BlobListOption[]> captor = ArgumentCaptor.forClass(BlobListOption[].class);

    client.listObjectsPage(TEST_DIR_ITEM_ID, GcsListOptions.LIST_DIRECTORY);

    verify(mockStorage).list(eq(TEST_BUCKET_NAME), captor.capture());
    assertThat(Arrays.asList(captor.getValue())).contains(BlobListOption.pageSize(5000));
    assertThat(GcsClientImpl.resolveBlobFields(GcsListOptions.LIST_DIRECTORY))
        .asList()
        .containsExactlyElementsIn(
            Arrays.asList(
                Arrays.stream(GcsListOptions.ListField.values())
                    .filter(f -> f != GcsListOptions.ListField.STORAGE_CLASS)
                    .map(GcsClientImpl::toBlobField)
                    .toArray(BlobField[]::new)));
    verify(mockPage, never()).iterateAll();
  }

  @ParameterizedTest
  @EnumSource(GcsListOptions.ListField.class)
  void listObjectsPage_eachListField_mapsToExpectedBlobFieldWithAutoIncludedNameAndBucket(
      GcsListOptions.ListField field) throws IOException {
    Blob blob = createMockBlob(TEST_BUCKET_NAME, TEST_DIR + "obj.parquet");
    when(blob.getStorageClass()).thenReturn(StorageClass.NEARLINE);
    Storage mockStorage = createMockStorageWithBlobs(TEST_BUCKET_NAME, blob);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);
    GcsListOptions options = GcsListOptions.LIST_DIRECTORY.toBuilder().setFields(field).build();
    ArgumentCaptor<BlobListOption[]> captor = ArgumentCaptor.forClass(BlobListOption[].class);

    GcsListPage<GcsItemInfo> page = client.listObjectsPage(TEST_DIR_ITEM_ID, options);

    verify(mockStorage).list(eq(TEST_BUCKET_NAME), captor.capture());
    BlobField[] expectedFields =
        options.getFields().stream()
            .map(f -> BlobField.valueOf(f.name()))
            .toArray(BlobField[]::new);
    assertThat(Arrays.asList(captor.getValue())).contains(BlobListOption.fields(expectedFields));
    assertThat(page.getItems()).hasSize(1);
    if (field == GcsListOptions.ListField.STORAGE_CLASS) {
      assertThat(page.getItems().get(0).getStorageClass()).hasValue("NEARLINE");
    } else {
      assertThat(page.getItems().get(0).getStorageClass()).isEmpty();
    }
  }

  @Test
  void listObjectsPage_grpcProtoDefaults_reportsGenerationAndContentHeadersAsAbsent()
      throws IOException {
    Blob blob = createMockBlob(TEST_BUCKET_NAME, TEST_DIR + "obj.parquet");
    when(blob.getGeneration()).thenReturn(0L);
    when(blob.getContentType()).thenReturn("");
    when(blob.getContentEncoding()).thenReturn("");
    when(blob.getMd5()).thenReturn("");
    when(blob.getCrc32c()).thenReturn("");
    GcsClientImpl client =
        createClientWithMockStorage(createMockStorageWithBlobs(TEST_BUCKET_NAME, blob));

    GcsListPage<GcsItemInfo> page =
        client.listObjectsPage(TEST_DIR_ITEM_ID, GcsListOptions.LIST_DIRECTORY);

    GcsItemInfo item = page.getItems().get(0);
    assertThat(item.getItemId().getContentGeneration()).isEmpty();
    assertThat(item.getContentGeneration()).isEmpty();
    assertThat(item.getContentType()).isEmpty();
    assertThat(item.getContentEncoding()).isEmpty();
    assertThat(item.getVerificationAttributes()).isEmpty();
  }

  @Test
  void listObjectsPage_generationNotRequested_omitsGenerationReturnedByStorage()
      throws IOException {
    Blob blob = createMockBlob(TEST_BUCKET_NAME, TEST_DIR + "obj.parquet");
    when(blob.getGeneration()).thenReturn(TEST_CONTENT_GENERATION);
    when(blob.getSize()).thenReturn(10L);
    when(blob.getContentType()).thenReturn("application/octet-stream");
    GcsClientImpl client =
        createClientWithMockStorage(createMockStorageWithBlobs(TEST_BUCKET_NAME, blob));
    GcsListOptions options =
        GcsListOptions.LIST_DIRECTORY.toBuilder()
            .setFields(GcsListOptions.ListField.NAME, GcsListOptions.ListField.SIZE)
            .build();

    GcsListPage<GcsItemInfo> page = client.listObjectsPage(TEST_DIR_ITEM_ID, options);

    GcsItemInfo item = page.getItems().get(0);
    assertThat(item.getSize()).isEqualTo(10L);
    assertThat(item.getItemId().getContentGeneration()).isEmpty();
    assertThat(item.getContentGeneration()).isEmpty();
    assertThat(item.getContentType()).isEmpty();
  }

  @Test
  void listObjectsPage_nonDirectoryPrefix_keepsExactObjectInItemsAndPreservesChildPrefix()
      throws IOException {
    Blob exactObject = createMockBlob(TEST_BUCKET_NAME, "part");
    Blob subPrefix = createMockDirectoryPrefixBlob(TEST_BUCKET_NAME, "part-sub/");
    Storage mockStorage = createMockStorageWithBlobs(TEST_BUCKET_NAME, exactObject, subPrefix);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);
    GcsItemId nonDirPrefix =
        GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("part").build();

    GcsListPage<GcsItemInfo> page =
        client.listObjectsPage(nonDirPrefix, GcsListOptions.LIST_DIRECTORY);

    assertThat(page.getPrefixObject()).isEmpty();
    assertThat(page.getItems().stream().map(i -> i.getItemId().getObjectName().orElse("")))
        .containsExactly("part");
    assertThat(page.getPrefixes())
        .containsExactly(
            GcsItemId.builder().setBucketName(TEST_BUCKET_NAME).setObjectName("part-sub/").build());
  }

  @Test
  void listObjectsPage_prefixIdWithGeneration_sendsSameRequestAsUnversionedPrefix()
      throws IOException {
    String bucket = "versioned-placeholder-dir-bucket";
    Storage versionedStorage =
        createMockStorageWithBlobs(
            bucket, createMockBlob(bucket, "dir/"), createMockBlob(bucket, "dir/child.parquet"));
    Storage unversionedStorage = createMockStorageWithBlobs(bucket);
    GcsItemId unversionedDirId =
        GcsItemId.builder().setBucketName(bucket).setObjectName("dir/").build();
    GcsItemId versionedDirId =
        GcsItemId.builder()
            .setBucketName(bucket)
            .setObjectName("dir/")
            .setContentGeneration(42L)
            .build();
    createClientWithMockStorage(unversionedStorage)
        .listObjectsPage(unversionedDirId, GcsListOptions.LIST_DIRECTORY);
    ArgumentCaptor<BlobListOption[]> expected = ArgumentCaptor.forClass(BlobListOption[].class);
    verify(unversionedStorage).list(eq(bucket), expected.capture());
    ArgumentCaptor<BlobListOption[]> actual = ArgumentCaptor.forClass(BlobListOption[].class);

    GcsListPage<GcsItemInfo> page =
        createClientWithMockStorage(versionedStorage)
            .listObjectsPage(versionedDirId, GcsListOptions.LIST_DIRECTORY);

    verify(versionedStorage).list(eq(bucket), actual.capture());
    assertThat(Arrays.asList(actual.getValue())).contains(BlobListOption.prefix("dir/"));
    assertThat(Arrays.asList(actual.getValue()))
        .containsExactlyElementsIn(Arrays.asList(expected.getValue()));
    assertThat(page.getPrefixObject()).isPresent();
    assertThat(page.getItems().stream().map(i -> i.getItemId().getObjectName().orElse("")))
        .containsExactly("dir/child.parquet");
  }

  @ParameterizedTest
  @MethodSource("invalidListObjectsPageInputs")
  void listObjectsPage_invalidArguments_throwsExpectedException(
      GcsItemId prefixId, GcsListOptions options, Class<? extends Throwable> expectedType) {
    assertThrows(expectedType, () -> gcsClient.listObjectsPage(prefixId, options));
  }

  private static Stream<Arguments> invalidListObjectsPageInputs() {
    GcsItemId emptyBucketWithObject =
        GcsItemId.builder().setBucketName("").setObjectName(TEST_DIR).build();
    return Stream.of(
        Arguments.of(null, GcsListOptions.LIST_DIRECTORY, NullPointerException.class),
        Arguments.of(TEST_DIR_ITEM_ID, null, NullPointerException.class),
        Arguments.of(GcsItemId.ROOT, GcsListOptions.LIST_DIRECTORY, IllegalArgumentException.class),
        Arguments.of(
            emptyBucketWithObject, GcsListOptions.LIST_DIRECTORY, IllegalArgumentException.class));
  }

  @ParameterizedTest
  @MethodSource("listStorageErrors")
  void listObjectsPage_storageException_translatesExceptionAndPreservesCause(
      int statusCode, Class<? extends IOException> expectedType, String expectedMsgFragment) {
    Storage mockStorage = mock(Storage.class);
    StorageException cause = new StorageException(statusCode, "Storage failure " + statusCode);
    when(mockStorage.list(eq(TEST_BUCKET_NAME), any(BlobListOption[].class))).thenThrow(cause);
    GcsClientImpl client = createClientWithMockStorage(mockStorage);

    IOException e =
        assertThrows(
            expectedType,
            () -> client.listObjectsPage(TEST_DIR_ITEM_ID, GcsListOptions.LIST_DIRECTORY));

    assertThat(e).hasMessageThat().contains(expectedMsgFragment);
    assertThat(e).hasCauseThat().isSameInstanceAs(cause);
  }

  private static Stream<Arguments> listStorageErrors() {
    return Stream.of(
        Arguments.of(404, FileNotFoundException.class, "Bucket not found: " + TEST_BUCKET_NAME),
        Arguments.of(401, AccessDeniedException.class, "Access denied during list"),
        Arguments.of(403, AccessDeniedException.class, "Access denied during list"),
        Arguments.of(
            500,
            IOException.class,
            "Failed to list objects for prefix: " + UriUtil.getStringPath(TEST_DIR_ITEM_ID)));
  }

  private static Blob createMockDirectoryPrefixBlob(String bucket, String prefixName) {
    Blob mockBlob = createMockBlob(bucket, prefixName);
    when(mockBlob.isDirectory()).thenReturn(true);
    return mockBlob;
  }
}
