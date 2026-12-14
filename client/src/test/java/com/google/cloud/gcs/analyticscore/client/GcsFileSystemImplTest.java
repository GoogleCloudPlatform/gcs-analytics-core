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
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import com.google.auth.Credentials;
import com.google.auth.http.HttpTransportFactory;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.UserCredentials;
import com.google.cloud.NoCredentials;
import com.google.cloud.gcs.analyticscore.client.auth.AuthType;
import com.google.cloud.gcs.analyticscore.client.auth.GcsAuthOptions;
import com.google.cloud.gcs.analyticscore.common.RedactedString;
import com.google.cloud.gcs.analyticscore.common.telemetry.CloudMonitoringOpenTelemetryProvider;
import com.google.cloud.gcs.analyticscore.common.telemetry.CustomTelemetryOptions;
import com.google.cloud.gcs.analyticscore.common.telemetry.LoggingTelemetryOptions;
import com.google.cloud.gcs.analyticscore.common.telemetry.LoggingTelemetryReporter;
import com.google.cloud.gcs.analyticscore.common.telemetry.OpenTelemetryOptions;
import com.google.cloud.gcs.analyticscore.common.telemetry.OpenTelemetryReporter;
import com.google.cloud.gcs.analyticscore.common.telemetry.Operation;
import com.google.cloud.gcs.analyticscore.common.telemetry.OperationListener;
import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import com.google.cloud.gcs.analyticscore.common.telemetry.TelemetryOptions;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.contrib.nio.testing.LocalStorageHelper;
import com.google.common.base.Supplier;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.opentelemetry.api.OpenTelemetry;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.net.Authenticator;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class GcsFileSystemImplTest {

  private static final String TEST_PROJECT = "test-project";
  private static final String TEST_BUCKET = "test-bucket";
  private static final String TEST_OBJECT = "test-dir/test-object.txt";
  private static final String TEST_SUBDIR = "dir/subdir/";
  private static final String TUNNELING_DISABLED_SCHEMES_PROPERTY =
      "jdk.http.auth.tunneling.disabledSchemes";
  private static final GcsClientOptions TEST_GCS_CLIENT_OPTIONS =
      GcsClientOptions.builder().setProjectId(TEST_PROJECT).build();
  private static final GcsFileSystemOptions TEST_GCS_FILESYSTEM_OPTIONS =
      testOptionsBuilder().build();

  private static GcsFileSystemOptions.Builder testOptionsBuilder() {
    return GcsFileSystemOptions.builder()
        .setGcsClientOptions(TEST_GCS_CLIENT_OPTIONS)
        .setGcsAuthOptions(GcsAuthOptions.builder().setAuthType(AuthType.UNAUTHENTICATED).build());
  }

  @Mock private GcsClient mockClient;

  private GcsFileSystem gcsFileSystem;
  private Authenticator originalAuthenticator;
  private String originalTunnelingDisabledSchemes;

  @BeforeEach
  void setUp() throws IOException {
    captureGlobalState();
    lenient()
        .when(mockClient.getBucketProperties(anyString()))
        .thenReturn(BucketProperties.create(false, false));
    lenient().doCallRealMethod().when(mockClient).deleteObjects(any());
    gcsFileSystem = new GcsFileSystemImpl(mockClient, TEST_GCS_FILESYSTEM_OPTIONS);
  }

  @AfterEach
  void tearDown() {
    restoreGlobalState();
    if (gcsFileSystem != null) {
      gcsFileSystem.close();
    }
  }

  private void captureGlobalState() {
    originalAuthenticator = Authenticator.getDefault();
    originalTunnelingDisabledSchemes = System.getProperty(TUNNELING_DISABLED_SCHEMES_PROPERTY);
  }

  private void restoreGlobalState() {
    Authenticator.setDefault(originalAuthenticator);
    if (originalTunnelingDisabledSchemes == null) {
      System.clearProperty(TUNNELING_DISABLED_SCHEMES_PROPERTY);
    } else {
      System.setProperty(TUNNELING_DISABLED_SCHEMES_PROPERTY, originalTunnelingDisabledSchemes);
    }
  }

  @Test
  void constructor_withCredentials_createsClientWithProvidedCredentials() {
    try (GcsFileSystemImpl gcsFileSystem =
        new GcsFileSystemImpl(NoCredentials.getInstance(), TEST_GCS_FILESYSTEM_OPTIONS)) {
      GcsClientImpl gcsClientImpl = (GcsClientImpl) gcsFileSystem.getGcsClient();

      assertThat(gcsClientImpl.storage.getOptions().getCredentials())
          .isEqualTo(NoCredentials.getInstance());
      assertThat(gcsFileSystem.getTelemetry()).isNotNull();
      assertThat(gcsFileSystem.getCacheManager()).isNotNull();
      assertThat(gcsFileSystem.getFlatStrategy()).isNotNull();
      assertThat(gcsFileSystem.getHnsStrategy()).isNotNull();
    }
  }

  @Test
  void constructor_withCredentialsAndNullOptions_throwsNullPointerException() {
    NullPointerException exception =
        assertThrows(
            NullPointerException.class,
            () -> new GcsFileSystemImpl(NoCredentials.getInstance(), null));

    assertThat(exception).hasMessageThat().contains("fileSystemOptions should not be null");
  }

  @Test
  void constructor_withNullCredentials_throwsNullPointerException() {
    NullPointerException exception =
        assertThrows(
            NullPointerException.class,
            () -> new GcsFileSystemImpl((Credentials) null, TEST_GCS_FILESYSTEM_OPTIONS));

    assertThat(exception).hasMessageThat().contains("credentials should not be null");
  }

  @Test
  void constructor_withNullOptions_throwsNullPointerException() {
    NullPointerException exception =
        assertThrows(NullPointerException.class, () -> new GcsFileSystemImpl(null));

    assertThat(exception).hasMessageThat().contains("fileSystemOptions should not be null");
  }

  @Test
  void constructor_withFileSystemOptions_initializesClientAndComponents() {
    GcsClientOptions clientOptions =
        GcsClientOptions.builder().setProjectId("test-project-default").build();
    GcsFileSystemOptions fileSystemOptions =
        testOptionsBuilder().setGcsClientOptions(clientOptions).build();

    try (GcsFileSystemImpl gcsFileSystem = new GcsFileSystemImpl(fileSystemOptions)) {
      GcsClientImpl gcsClient = (GcsClientImpl) gcsFileSystem.getGcsClient();

      assertThat(gcsFileSystem.getFileSystemOptions()).isSameInstanceAs(fileSystemOptions);
      assertThat(gcsClient).isNotNull();
      assertThat(gcsClient.storage.getOptions().getProjectId()).isEqualTo("test-project-default");
      assertThat(gcsFileSystem.getTelemetry()).isNotNull();
      assertThat(gcsFileSystem.getCacheManager()).isNotNull();
      assertThat(gcsFileSystem.getFlatStrategy()).isNotNull();
      assertThat(gcsFileSystem.getHnsStrategy()).isNotNull();
    }
  }

  @Test
  void constructor_withValidOptions_passesMemorizedExecutorServiceAndTelemetryToGcsClient() {
    final AtomicReference<Supplier<ExecutorService>> capturedSupplier = new AtomicReference<>();
    final AtomicReference<Telemetry> capturedTelemetry = new AtomicReference<>();
    final AtomicReference<Object> capturedBucketPropertiesCache = new AtomicReference<>();
    try (MockedConstruction<GcsClientImpl> mockGcsClientConstruction =
        Mockito.mockConstruction(
            GcsClientImpl.class,
            (mock, context) -> {
              @SuppressWarnings("unchecked") // Safe cast due to constructor signature
              Supplier<ExecutorService> supplier =
                  (Supplier<ExecutorService>) context.arguments().get(2);
              capturedSupplier.set(supplier);

              Telemetry telemetry = (Telemetry) context.arguments().get(3);
              capturedTelemetry.set(telemetry);

              capturedBucketPropertiesCache.set(context.arguments().get(4));
            })) {

      try (GcsFileSystemImpl fs = new GcsFileSystemImpl(TEST_GCS_FILESYSTEM_OPTIONS)) {
        ExecutorService executorService1 = capturedSupplier.get().get();
        ExecutorService executorService2 = capturedSupplier.get().get();

        assertThat(mockGcsClientConstruction.constructed()).hasSize(1);
        assertThat(capturedSupplier.get()).isNotNull();
        assertThat(capturedSupplier.get().get()).isNotNull();
        assertThat(executorService1).isEqualTo(executorService2);
        assertThat(capturedTelemetry.get()).isNotNull();
        assertThat(capturedTelemetry.get()).isSameInstanceAs(fs.getTelemetry());
        assertThat(capturedBucketPropertiesCache.get())
            .isSameInstanceAs(fs.getCacheManager().getBucketPropertiesCache());
        assertThat(fs.getFlatStrategy()).isNotNull();
        assertThat(fs.getHnsStrategy()).isNotNull();
      }
    }
  }

  @Test
  void open_withFileInfo_callsGcsClientOpen() throws IOException {
    URI testUri = URI.create("gs://test-bucket/test-object");
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(1024L).build();
    GcsFileInfo fileInfo =
        GcsFileInfo.builder()
            .setUri(testUri)
            .setItemInfo(itemInfo)
            .setAttributes(Collections.emptyMap())
            .build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setUserProjectId("test-project").build();
    VectoredSeekableByteChannel mockChannel = mock(VectoredSeekableByteChannel.class);
    when(mockClient.openReadChannel(eq(itemInfo), eq(readOptions))).thenReturn(mockChannel);

    try (VectoredSeekableByteChannel resultChannel = gcsFileSystem.open(fileInfo, readOptions)) {
      verify(mockClient).openReadChannel(itemInfo, readOptions);
      assertThat(resultChannel).isSameInstanceAs(mockChannel);
    }
  }

  @Test
  void open_withNullFileInfo_throwsNullPointerException() {
    GcsReadOptions readOptions = GcsReadOptions.builder().setUserProjectId("test-project").build();

    NullPointerException e =
        assertThrows(
            NullPointerException.class, () -> gcsFileSystem.open((GcsFileInfo) null, readOptions));

    assertThat(e).hasMessageThat().contains("fileInfo should not be null");
  }

  @Test
  void open_withNonObjectFileInfo_throwsIllegalArgumentException() throws URISyntaxException {
    URI bucketUri = new URI("gs://" + TEST_BUCKET);
    GcsItemId bucketItemId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    GcsItemInfo bucketItemInfo =
        GcsItemInfo.builder()
            .setItemId(bucketItemId)
            .setSize(0L)
            .setItemType(GcsItemInfo.ItemType.BUCKET)
            .build();
    GcsFileInfo fileInfo =
        GcsFileInfo.builder()
            .setUri(bucketUri)
            .setItemInfo(bucketItemInfo)
            .setAttributes(Collections.emptyMap())
            .build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setUserProjectId("test-project").build();

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> gcsFileSystem.open(fileInfo, readOptions));

    assertThat(e).hasMessageThat().startsWith("Expected GCS object to be provided");
  }

  @Test
  void open_withFileInfo_usesItemInfoItemIdWithoutParsingUri() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName("folder//object.parquet")
            .build();
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(1024L).build();
    GcsFileInfo fileInfo =
        GcsFileInfo.builder()
            .setUri(URI.create("gs://" + TEST_BUCKET + "/folder//object.parquet"))
            .setItemInfo(itemInfo)
            .setAttributes(Collections.emptyMap())
            .build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setUserProjectId("test-project").build();
    VectoredSeekableByteChannel mockChannel = mock(VectoredSeekableByteChannel.class);
    when(mockClient.openReadChannel(eq(itemInfo), eq(readOptions))).thenReturn(mockChannel);

    try (VectoredSeekableByteChannel resultChannel = gcsFileSystem.open(fileInfo, readOptions)) {
      verify(mockClient).openReadChannel(itemInfo, readOptions);
      assertThat(resultChannel).isSameInstanceAs(mockChannel);
    }
  }

  @Test
  void getFileInfo_withValidPath_returnsGcsFileInfo() throws IOException, URISyntaxException {
    String content = "file info test";
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    URI gcsPath = new URI("gs://" + TEST_BUCKET + "/" + TEST_OBJECT);
    GcsItemInfo mockItemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize((long) content.length())
            .setContentGeneration(12345L) // A sample generation ID
            .build();
    when(mockClient.getGcsItemInfo(eq(itemId))).thenReturn(mockItemInfo);

    GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(gcsPath);

    assertThat(fileInfo.getUri()).isEqualTo(gcsPath);
    assertThat(fileInfo.getItemInfo()).isEqualTo(mockItemInfo);
    assertThat(fileInfo.getAttributes()).isEmpty();
  }

  @Test
  void getFileInfo_objectWithMetadata_populatesAttributes() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    ImmutableMap<String, byte[]> metadata =
        ImmutableMap.of("owner", "alice".getBytes(StandardCharsets.UTF_8));
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(10L)
            .setExtendedAttributes(metadata)
            .build();
    when(mockClient.getGcsItemInfo(eq(itemId))).thenReturn(itemInfo);

    GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(itemId);

    assertThat(fileInfo.getAttributes()).isEqualTo(metadata);
  }

  @Test
  void getFileInfo_withNonExistentPath_shouldThrowException()
      throws URISyntaxException, IOException {
    GcsItemId nonExistentItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("non-existent-object").build();
    GcsItemId prefixId = nonExistentItemId.toDirectoryId();
    URI nonExistentPath = new URI("gs://" + TEST_BUCKET + "/non-existent-object");
    when(mockClient.getGcsItemInfo(eq(nonExistentItemId)))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(nonExistentItemId));
    when(mockClient.listFirstObjectWithPrefix(eq(prefixId))).thenReturn(Optional.empty());

    FileNotFoundException e =
        assertThrows(FileNotFoundException.class, () -> gcsFileSystem.getFileInfo(nonExistentPath));

    assertThat(e)
        .hasMessageThat()
        .contains(
            "Location does not exist or generation not found: gs://"
                + TEST_BUCKET
                + "/non-existent-object");
    assertThat(e.getCause()).isInstanceOf(StorageException.class);
    assertThat(((StorageException) e.getCause()).getCode()).isEqualTo(404);
  }

  @Test
  void getFileInfo_nullUri_throwsNullPointerException() {
    NullPointerException e =
        assertThrows(NullPointerException.class, () -> gcsFileSystem.getFileInfo((URI) null));
    assertThat(e).hasMessageThat().contains("path should not be null");
  }

  @Test
  void getFileInfo_uriWithoutBucket_throwsIllegalArgumentException() {
    URI uriWithoutBucket = URI.create("gs:///path");
    assertThrows(IllegalArgumentException.class, () -> gcsFileSystem.getFileInfo(uriWithoutBucket));
  }

  @Test
  void getFileInfo_percentEncodedUri_looksUpDecodedObjectNameAndReturnsSameUri()
      throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/my report.txt").build();
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(10L).build();
    URI encodedUri = URI.create("gs://" + TEST_BUCKET + "/dir/my%20report.txt");
    when(mockClient.getGcsItemInfo(eq(itemId))).thenReturn(itemInfo);

    GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(encodedUri);

    assertThat(fileInfo.getItemInfo()).isSameInstanceAs(itemInfo);
    assertThat(fileInfo.getUri()).isEqualTo(encodedUri);
  }

  @ParameterizedTest
  @ValueSource(strings = {"/dir/a?b.txt", "/dir/a#b.txt"})
  void getFileInfo_uriWithQueryOrFragment_throwsIllegalArgumentException(String path) {
    URI uri = URI.create("gs://" + TEST_BUCKET + path);

    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> gcsFileSystem.getFileInfo(uri));

    assertThat(e).hasMessageThat().contains("percent-encode '?' as %3F and '#' as %23");
    verifyNoInteractions(mockClient);
  }

  @Test
  void getFileInfo_nullItemId_throwsNullPointerException() {
    NullPointerException e =
        assertThrows(NullPointerException.class, () -> gcsFileSystem.getFileInfo((GcsItemId) null));
    assertThat(e).hasMessageThat().contains("itemId should not be null");
  }

  @Test
  void getFileInfoObject_existingObject_returnsObjectInfo() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(10L).build();
    when(mockClient.getGcsItemInfo(eq(itemId))).thenReturn(itemInfo);

    GcsFileInfo fileInfo = gcsFileSystem.getFileInfoObject(itemId);

    assertThat(fileInfo.getItemInfo()).isSameInstanceAs(itemInfo);
  }

  @Test
  void getFileInfoObject_existingObject_sendsOnlyObjectLookup() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    when(mockClient.getGcsItemInfo(eq(itemId)))
        .thenReturn(GcsItemInfo.builder().setItemId(itemId).setSize(10L).build());

    gcsFileSystem.getFileInfoObject(itemId);

    verify(mockClient).getGcsItemInfo(itemId);
    verifyNoMoreInteractions(mockClient);
  }

  @Test
  void getFileInfoObject_missingObject_throwsFileNotFoundException() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("missing-object").build();
    when(mockClient.getGcsItemInfo(eq(itemId)))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemId));

    assertThrows(FileNotFoundException.class, () -> gcsFileSystem.getFileInfoObject(itemId));
  }

  @Test
  void getFileInfoObject_missingObject_doesNotLookUpDirectory() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("test-dir").build();
    when(mockClient.getGcsItemInfo(eq(itemId)))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemId));

    assertThrows(FileNotFoundException.class, () -> gcsFileSystem.getFileInfoObject(itemId));

    verify(mockClient).getGcsItemInfo(itemId);
    verifyNoMoreInteractions(mockClient);
  }

  @Test
  void getFileInfoObject_directoryPath_throwsIllegalArgumentException() {
    GcsItemId dirId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("test-dir/").build();

    assertThrows(IllegalArgumentException.class, () -> gcsFileSystem.getFileInfoObject(dirId));
  }

  @Test
  void getFileInfoObject_bucket_throwsIllegalArgumentException() {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();

    assertThrows(IllegalArgumentException.class, () -> gcsFileSystem.getFileInfoObject(bucketId));
  }

  @Test
  void getFileInfoObject_root_throwsIllegalArgumentException() {
    assertThrows(
        IllegalArgumentException.class, () -> gcsFileSystem.getFileInfoObject(GcsItemId.ROOT));
  }

  @Test
  void getFileInfoObject_withUri_returnsObjectInfo() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(10L).build();
    when(mockClient.getGcsItemInfo(eq(itemId))).thenReturn(itemInfo);

    GcsFileInfo fileInfo =
        gcsFileSystem.getFileInfoObject(URI.create("gs://" + TEST_BUCKET + "/" + TEST_OBJECT));

    assertThat(fileInfo.getItemInfo()).isSameInstanceAs(itemInfo);
  }

  @Test
  void getFileInfoObject_percentEncodedUri_looksUpDecodedObjectNameAndReturnsSameUri()
      throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/my report.txt").build();
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(10L).build();
    URI encodedUri = URI.create("gs://" + TEST_BUCKET + "/dir/my%20report.txt");
    when(mockClient.getGcsItemInfo(eq(itemId))).thenReturn(itemInfo);

    GcsFileInfo fileInfo = gcsFileSystem.getFileInfoObject(encodedUri);

    assertThat(fileInfo.getItemInfo()).isSameInstanceAs(itemInfo);
    assertThat(fileInfo.getUri()).isEqualTo(encodedUri);
  }

  @ParameterizedTest
  @ValueSource(strings = {"/dir/a?b.txt", "/dir/a#b.txt"})
  void getFileInfoObject_uriWithQueryOrFragment_throwsIllegalArgumentException(String path) {
    URI uri = URI.create("gs://" + TEST_BUCKET + path);

    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> gcsFileSystem.getFileInfoObject(uri));

    assertThat(e).hasMessageThat().contains("percent-encode '?' as %3F and '#' as %23");
    verifyNoInteractions(mockClient);
  }

  @Test
  void getFileInfoObject_percentEncodedTrailingSlash_throwsIllegalArgumentException() {
    URI uri = URI.create("gs://" + TEST_BUCKET + "/dir%2F");

    assertThrows(IllegalArgumentException.class, () -> gcsFileSystem.getFileInfoObject(uri));

    verifyNoInteractions(mockClient);
  }

  @Test
  void getFileInfoObject_nullUri_throwsNullPointerException() {
    NullPointerException e =
        assertThrows(NullPointerException.class, () -> gcsFileSystem.getFileInfoObject((URI) null));
    assertThat(e).hasMessageThat().contains("path should not be null");
  }

  @Test
  void getFileInfoObject_nullItemId_throwsNullPointerException() {
    NullPointerException e =
        assertThrows(
            NullPointerException.class, () -> gcsFileSystem.getFileInfoObject((GcsItemId) null));
    assertThat(e).hasMessageThat().contains("itemId should not be null");
  }

  @Test
  void getFileInfo_whenPathTypeIsRoot_returnsRootInfo() throws IOException {
    GcsItemId rootId = GcsItemId.ROOT;
    GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(rootId);
    assertThat(fileInfo).isSameInstanceAs(GcsFileInfo.ROOT_INFO);
    assertThat(fileInfo.getItemInfo().getItemType()).isEqualTo(GcsItemInfo.ItemType.ROOT);
  }

  @Test
  void getFileInfo_whenPathTypeIsBucket_returnsBucketInfo() throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    GcsItemInfo bucketItemInfo =
        GcsItemInfo.builder()
            .setItemId(bucketId)
            .setSize(0L)
            .setItemType(GcsItemInfo.ItemType.BUCKET)
            .build();
    when(mockClient.getBucketInfo(eq(bucketId))).thenReturn(bucketItemInfo);

    GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(bucketId);

    assertThat(fileInfo).isNotNull();
    assertThat(fileInfo.getItemInfo().getItemType()).isEqualTo(GcsItemInfo.ItemType.BUCKET);
    assertThat(fileInfo.getUri().toString()).isEqualTo("gs://" + TEST_BUCKET + "/");
  }

  @Test
  void open_withItemId_callsGcsClientOpen() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setUserProjectId("test-project").build();
    VectoredSeekableByteChannel mockChannel = mock(VectoredSeekableByteChannel.class);
    when(mockClient.openReadChannel(eq(itemId), eq(readOptions))).thenReturn(mockChannel);

    try (VectoredSeekableByteChannel resultChannel = gcsFileSystem.open(itemId, readOptions)) {
      verify(mockClient).openReadChannel(itemId, readOptions);
      assertThat(resultChannel).isSameInstanceAs(mockChannel);
    }
  }

  @Test
  void open_withNullItemId_throwsNullPointerException() {
    GcsReadOptions readOptions = GcsReadOptions.builder().setUserProjectId("test-project").build();

    NullPointerException e =
        assertThrows(
            NullPointerException.class, () -> gcsFileSystem.open((GcsItemId) null, readOptions));

    assertThat(e).hasMessageThat().contains("gcsItemId should not be null");
  }

  @Test
  void open_withNonObjectItemId_throwsIllegalArgumentException() {
    GcsItemId itemId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    GcsReadOptions readOptions = GcsReadOptions.builder().setUserProjectId("test-project").build();

    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> gcsFileSystem.open(itemId, readOptions));

    assertThat(e).hasMessageThat().startsWith("Expected GCS object to be provided");
  }

  @Test
  void getFileInfo_withValidItemId_returnsGcsFileInfo() throws IOException {
    String content = "file info test";
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    GcsItemInfo mockItemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize((long) content.length())
            .setContentGeneration(12345L) // A sample generation ID
            .build();
    when(mockClient.getGcsItemInfo(eq(itemId))).thenReturn(mockItemInfo);

    GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(itemId);

    assertThat(fileInfo.getUri().toString()).isEqualTo("gs://" + TEST_BUCKET + "/" + TEST_OBJECT);
    assertThat(fileInfo.getItemInfo()).isEqualTo(mockItemInfo);
    assertThat(fileInfo.getAttributes()).isEmpty();
  }

  @Test
  void getFileInfo_objectLookupThrowsIOException_propagatesIOException() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    when(mockClient.getGcsItemInfo(eq(itemId)))
        .thenThrow(new IOException("GCS object lookup failure"));

    IOException e = assertThrows(IOException.class, () -> gcsFileSystem.getFileInfo(itemId));

    assertThat(e).hasMessageThat().contains("GCS object lookup failure");
  }

  @Test
  void getFileInfo_lazyExecution_objectExists_skipsDirectoryLookupAndPrefersObjectOverDirectory()
      throws IOException {
    GcsFileSystemOptions lazyOptions =
        GcsFileSystemOptions.builder().setMetadataLookupParallelEnabled(false).build();
    try (GcsFileSystemImpl lazyFs = new GcsFileSystemImpl(mockClient, lazyOptions)) {
      GcsItemId itemId =
          GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("foo").build();
      GcsItemId dirId = itemId.toDirectoryId();
      GcsItemInfo objectInfo =
          GcsItemInfo.builder()
              .setItemId(itemId)
              .setSize(128L)
              .setContentGeneration(1L)
              .setModificationTime(1000L)
              .build();
      GcsItemInfo childInfo =
          GcsItemInfo.builder()
              .setItemId(
                  GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("foo/bar").build())
              .setSize(64L)
              .setContentGeneration(2L)
              .build();
      when(mockClient.getGcsItemInfo(eq(itemId))).thenReturn(objectInfo);
      lenient()
          .when(mockClient.listFirstObjectWithPrefix(eq(dirId)))
          .thenReturn(Optional.of(childInfo));

      GcsFileInfo fileInfo = lazyFs.getFileInfo(itemId);

      assertThat(fileInfo.getItemInfo()).isEqualTo(objectInfo);
      verify(mockClient, never()).getBucketProperties(any());
      verify(mockClient, never()).getGcsItemInfo(eq(dirId));
      verify(mockClient, never()).listFirstObjectWithPrefix(any());
      verify(mockClient, never()).getFolderInfo(any());
    }
  }

  @Test
  void getFileInfo_lazyExecution_objectLookupThrowsAccessDenied_skipsDirectoryLookup()
      throws IOException {
    GcsFileSystemOptions lazyOptions =
        GcsFileSystemOptions.builder().setMetadataLookupParallelEnabled(false).build();
    try (GcsFileSystemImpl lazyFs = new GcsFileSystemImpl(mockClient, lazyOptions)) {
      GcsItemId itemId =
          GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("foo").build();
      GcsItemId dirId = itemId.toDirectoryId();
      when(mockClient.getGcsItemInfo(eq(itemId)))
          .thenThrow(new AccessDeniedException("gs://" + TEST_BUCKET + "/foo"));

      assertThrows(AccessDeniedException.class, () -> lazyFs.getFileInfo(itemId));

      verify(mockClient, never()).getBucketProperties(any());
      verify(mockClient, never()).getGcsItemInfo(eq(dirId));
      verify(mockClient, never()).listFirstObjectWithPrefix(any());
      verify(mockClient, never()).getFolderInfo(any());
    }
  }

  @Test
  void getFileInfo_lazyExecution_objectNotFoundAndDirectoryExists_returnsDirectoryInfo()
      throws IOException {
    GcsFileSystemOptions lazyOptions =
        GcsFileSystemOptions.builder().setMetadataLookupParallelEnabled(false).build();
    try (GcsFileSystemImpl lazyFs = new GcsFileSystemImpl(mockClient, lazyOptions)) {
      GcsItemId itemId =
          GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir").build();
      GcsItemId dirId = itemId.toDirectoryId();
      when(mockClient.getGcsItemInfo(eq(itemId)))
          .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemId));
      when(mockClient.listFirstObjectWithPrefix(eq(dirId)))
          .thenReturn(
              Optional.of(
                  GcsItemInfo.builder()
                      .setItemId(
                          GcsItemId.builder()
                              .setBucketName(TEST_BUCKET)
                              .setObjectName("dir/file.txt")
                              .build())
                      .setSize(10L)
                      .setContentGeneration(1L)
                      .build()));

      GcsFileInfo fileInfo = lazyFs.getFileInfo(itemId);

      assertThat(fileInfo.getItemInfo().getItemId()).isEqualTo(dirId);
      assertThat(fileInfo.getItemInfo().getItemType())
          .isEqualTo(GcsItemInfo.ItemType.INFERRED_DIRECTORY);
    }
  }

  @Test
  void getFileInfo_lazyExecution_bothObjectAndDirectoryNotFound_throwsFileNotFoundException()
      throws IOException {
    GcsFileSystemOptions lazyOptions =
        GcsFileSystemOptions.builder().setMetadataLookupParallelEnabled(false).build();
    try (GcsFileSystemImpl lazyFs = new GcsFileSystemImpl(mockClient, lazyOptions)) {
      GcsItemId itemId =
          GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("missing").build();
      GcsItemId dirId = itemId.toDirectoryId();
      when(mockClient.getGcsItemInfo(eq(itemId)))
          .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemId));
      when(mockClient.listFirstObjectWithPrefix(eq(dirId))).thenReturn(Optional.empty());

      FileNotFoundException exception =
          assertThrows(FileNotFoundException.class, () -> lazyFs.getFileInfo(itemId));

      assertThat(exception).hasMessageThat().contains("gs://" + TEST_BUCKET + "/missing");
      assertThat(exception).hasMessageThat().doesNotContain("gs://" + TEST_BUCKET + "/missing/");
    }
  }

  @Test
  void getFileInfo_parallelExecution_objectExistsAndDirectoryLookupThrowsError_returnsObjectInfo()
      throws IOException {
    GcsItemId itemId = GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("data").build();
    GcsItemId dirId = itemId.toDirectoryId();
    GcsItemInfo objectInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(256L)
            .setContentGeneration(1L)
            .setModificationTime(1000L)
            .build();
    CountDownLatch directoryLookupFailed = new CountDownLatch(1);
    lenient()
        .when(mockClient.listFirstObjectWithPrefix(eq(dirId)))
        .thenAnswer(
            invocation -> {
              directoryLookupFailed.countDown();
              throw new AccessDeniedException("gs://" + TEST_BUCKET + "/data/");
            });
    when(mockClient.getGcsItemInfo(eq(itemId)))
        .thenAnswer(
            invocation -> {
              assertThat(directoryLookupFailed.await(5, TimeUnit.SECONDS)).isTrue();
              return objectInfo;
            });

    GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(itemId);

    assertThat(fileInfo.getItemInfo()).isSameInstanceAs(objectInfo);
    assertThat(directoryLookupFailed.getCount()).isEqualTo(0);
  }

  @Test
  void getFileInfo_whenDirectLookupNotFound_fallsThroughAndFindsImplicitDirectory()
      throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("data.parquet").build();
    GcsItemId prefixId = itemId.toDirectoryId();
    GcsItemInfo childItem =
        GcsItemInfo.builder()
            .setItemId(
                GcsItemId.builder()
                    .setBucketName(TEST_BUCKET)
                    .setObjectName("data.parquet/part-0.parquet")
                    .build())
            .setSize(100L)
            .build();
    when(mockClient.getGcsItemInfo(eq(itemId)))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemId));
    when(mockClient.listFirstObjectWithPrefix(eq(prefixId))).thenReturn(Optional.of(childItem));

    GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(itemId);

    assertThat(fileInfo).isNotNull();
    assertThat(fileInfo.getItemInfo().getItemType())
        .isEqualTo(GcsItemInfo.ItemType.INFERRED_DIRECTORY);
    assertThat(fileInfo.getUri().toString()).isEqualTo("gs://" + TEST_BUCKET + "/data.parquet/");
  }

  @Test
  void getFileInfo_whenDirectLookupNotFound_fallsThroughAndFindsPlaceholderDirectory()
      throws IOException {
    GcsItemId itemId = GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("data").build();
    GcsItemId prefixId = itemId.toDirectoryId();
    GcsItemInfo placeholderItem =
        GcsItemInfo.builder()
            .setItemId(
                GcsItemId.builder()
                    .setBucketName(TEST_BUCKET)
                    .setObjectName("data/")
                    .setContentGeneration(123L)
                    .build())
            .setSize(0L)
            .setContentGeneration(123L)
            .setItemType(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY)
            .build();
    when(mockClient.getGcsItemInfo(eq(itemId)))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemId));
    when(mockClient.listFirstObjectWithPrefix(eq(prefixId)))
        .thenReturn(Optional.of(placeholderItem));

    GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(itemId);

    assertThat(fileInfo.getItemInfo()).isSameInstanceAs(placeholderItem);
    assertThat(fileInfo.getUri().toString()).isEqualTo("gs://" + TEST_BUCKET + "/data/");
  }

  @Test
  void getFileInfo_whenDirectLookupNotFoundAndNotDirectory_throwsFileNotFoundException()
      throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("data.parquet").build();
    GcsItemId prefixId = itemId.toDirectoryId();
    when(mockClient.getGcsItemInfo(eq(itemId)))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemId));
    when(mockClient.listFirstObjectWithPrefix(eq(prefixId))).thenReturn(Optional.empty());

    FileNotFoundException e =
        assertThrows(FileNotFoundException.class, () -> gcsFileSystem.getFileInfo(itemId));

    assertThat(e)
        .hasMessageThat()
        .contains(
            "Location does not exist or generation not found: gs://"
                + TEST_BUCKET
                + "/data.parquet");
    assertThat(e.getCause()).isInstanceOf(StorageException.class);
    assertThat(((StorageException) e.getCause()).getCode()).isEqualTo(404);
  }

  @Test
  void getFileInfo_whenPathTypeIsDirectory_callsStrategyGetDirectoryInfoDirectly()
      throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("data/").build();
    GcsItemInfo childItem =
        GcsItemInfo.builder()
            .setItemId(
                GcsItemId.builder()
                    .setBucketName(TEST_BUCKET)
                    .setObjectName("data/part-0.parquet")
                    .build())
            .setSize(100L)
            .build();
    AtomicReference<Thread> executionThread = new AtomicReference<>();
    when(mockClient.listFirstObjectWithPrefix(eq(itemId)))
        .thenAnswer(
            invocation -> {
              executionThread.set(Thread.currentThread());
              return Optional.of(childItem);
            });

    GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(itemId);

    assertThat(fileInfo).isNotNull();
    assertThat(fileInfo.getItemInfo().getItemType())
        .isEqualTo(GcsItemInfo.ItemType.INFERRED_DIRECTORY);
    assertThat(executionThread.get()).isSameInstanceAs(Thread.currentThread());
    verify(mockClient, never()).getGcsItemInfo(any(GcsItemId.class));
  }

  @Test
  void getFileInfo_whenHnsDirectory_returnsNativeFolderInfo() throws IOException {
    GcsItemId folderId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("my-folder/").build();
    GcsItemInfo folderInfo =
        GcsItemInfo.builder()
            .setItemId(folderId)
            .setSize(0L)
            .setItemType(GcsItemInfo.ItemType.NATIVE_FOLDER)
            .build();
    AtomicReference<Thread> executionThread = new AtomicReference<>();
    when(mockClient.getBucketProperties(TEST_BUCKET))
        .thenReturn(BucketProperties.create(true, false));
    when(mockClient.getFolderInfo(eq(folderId)))
        .thenAnswer(
            invocation -> {
              executionThread.set(Thread.currentThread());
              return folderInfo;
            });

    GcsFileInfo fileInfo = gcsFileSystem.getFileInfo(folderId);

    assertThat(fileInfo).isNotNull();
    assertThat(fileInfo.getItemInfo().getItemType()).isEqualTo(GcsItemInfo.ItemType.NATIVE_FOLDER);
    assertThat(fileInfo.getUri().toString()).isEqualTo("gs://" + TEST_BUCKET + "/my-folder/");
    assertThat(executionThread.get()).isSameInstanceAs(Thread.currentThread());
    verify(mockClient, never()).getGcsItemInfo(any(GcsItemId.class));
  }

  @Test
  void getFileInfoInternal_whenInferImplicitDirectoriesFalseAndDirectoryPath_checksPlaceholderOnly()
      throws IOException {
    GcsItemId dirId = GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("data/").build();
    GcsItemInfo placeholderInfo =
        GcsItemInfo.builder()
            .setItemId(dirId)
            .setSize(0L)
            .setContentGeneration(42L)
            .setItemType(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY)
            .build();
    when(mockClient.getGcsItemInfo(eq(dirId))).thenReturn(placeholderInfo);

    GcsFileInfo fileInfo =
        ((GcsFileSystemImpl) gcsFileSystem)
            .getFileInfoInternal(dirId, /* inferImplicitDirectories= */ false);

    assertThat(fileInfo.getItemInfo()).isSameInstanceAs(placeholderInfo);
    verify(mockClient).getGcsItemInfo(eq(dirId));
    verify(mockClient, never()).listFirstObjectWithPrefix(any(GcsItemId.class));
  }

  @Test
  void getFileInfoInternal_whenInferImplicitDirectoriesFalseAndUnknownPath_checksPlaceholderOnly()
      throws IOException {
    GcsItemId itemId = GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("data").build();
    GcsItemId dirId = itemId.toDirectoryId();
    GcsItemInfo placeholderInfo =
        GcsItemInfo.builder()
            .setItemId(dirId)
            .setSize(0L)
            .setContentGeneration(42L)
            .setItemType(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY)
            .build();
    when(mockClient.getGcsItemInfo(eq(itemId)))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemId));
    when(mockClient.getGcsItemInfo(eq(dirId))).thenReturn(placeholderInfo);

    GcsFileInfo fileInfo =
        ((GcsFileSystemImpl) gcsFileSystem)
            .getFileInfoInternal(itemId, /* inferImplicitDirectories= */ false);

    assertThat(fileInfo.getItemInfo()).isSameInstanceAs(placeholderInfo);
    verify(mockClient, never()).listFirstObjectWithPrefix(any(GcsItemId.class));
  }

  @Test
  void getFileInfoInternal_whenInferImplicitDirectoriesFalseOnHnsBucket_returnsNativeFolderInfo()
      throws IOException {
    GcsItemId folderId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("my-folder/").build();
    GcsItemInfo folderInfo =
        GcsItemInfo.builder()
            .setItemId(folderId)
            .setSize(0L)
            .setItemType(GcsItemInfo.ItemType.NATIVE_FOLDER)
            .build();
    when(mockClient.getBucketProperties(TEST_BUCKET))
        .thenReturn(BucketProperties.create(true, false));
    when(mockClient.getFolderInfo(eq(folderId))).thenReturn(folderInfo);

    GcsFileInfo fileInfo =
        ((GcsFileSystemImpl) gcsFileSystem)
            .getFileInfoInternal(folderId, /* inferImplicitDirectories= */ false);

    assertThat(fileInfo.getItemInfo()).isSameInstanceAs(folderInfo);
    verify(mockClient).getFolderInfo(eq(folderId));
    verify(mockClient, never()).getGcsItemInfo(any(GcsItemId.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void getFromFuture_whenInterrupted_throwsInterruptedIOExceptionAndRestoresInterrupt()
      throws Exception {
    Future<String> mockFuture = mock(Future.class);
    InterruptedException interrupted = new InterruptedException("interrupted");
    when(mockFuture.get()).thenThrow(interrupted);

    InterruptedIOException e =
        assertThrows(
            InterruptedIOException.class, () -> GcsFileSystemImpl.getFromFuture(mockFuture));

    assertThat(e).hasMessageThat().contains("Thread interrupted while waiting on future");
    assertThat(e).hasCauseThat().isSameInstanceAs(interrupted);
    assertThat(Thread.interrupted()).isTrue();
    verify(mockFuture).cancel(true);
  }

  @Test
  @SuppressWarnings("unchecked")
  void getFromFuture_whenExecutionExceptionWithRuntimeException_rethrowsRuntimeException()
      throws Exception {
    Future<String> mockFuture = mock(Future.class);
    RuntimeException expected = new IllegalStateException("runtime failure");
    when(mockFuture.get()).thenThrow(new ExecutionException(expected));

    RuntimeException actual =
        assertThrows(RuntimeException.class, () -> GcsFileSystemImpl.getFromFuture(mockFuture));

    assertThat(actual).isSameInstanceAs(expected);
  }

  @Test
  @SuppressWarnings("unchecked")
  void getFromFuture_whenExecutionExceptionWithError_rethrowsError() throws Exception {
    Future<String> mockFuture = mock(Future.class);
    AssertionError expected = new AssertionError("assertion failure");
    when(mockFuture.get()).thenThrow(new ExecutionException(expected));

    AssertionError actual =
        assertThrows(AssertionError.class, () -> GcsFileSystemImpl.getFromFuture(mockFuture));

    assertThat(actual).isSameInstanceAs(expected);
  }

  @Test
  @SuppressWarnings("unchecked")
  void getFromFuture_whenExecutionExceptionWithCheckedException_wrapsInIOException()
      throws Exception {
    Future<String> mockFuture = mock(Future.class);
    Exception checkedCause = new Exception("checked failure");
    when(mockFuture.get()).thenThrow(new ExecutionException(checkedCause));

    IOException actual =
        assertThrows(IOException.class, () -> GcsFileSystemImpl.getFromFuture(mockFuture));

    assertThat(actual.getCause()).isSameInstanceAs(checkedCause);
  }

  @Test
  @SuppressWarnings("unchecked")
  void getFromFuture_whenExecutionExceptionWithNullCause_wrapsInIOException() throws Exception {
    Future<String> mockFuture = mock(Future.class);
    when(mockFuture.get()).thenThrow(new ExecutionException(null));
    IOException e =
        assertThrows(IOException.class, () -> GcsFileSystemImpl.getFromFuture(mockFuture));
    assertThat(e).isNotNull();
  }

  @Test
  void initializeReadExecutionServiceSupplier_shouldReturnMemoizedExecutorService() {
    GcsFileSystemImpl fileSystemImpl = (GcsFileSystemImpl) gcsFileSystem;

    Supplier<ExecutorService> readExecutorServiceSupplier =
        fileSystemImpl.initializeReadExecutionServiceSupplier();

    assertThat(readExecutorServiceSupplier).isNotNull();
    assertThat(readExecutorServiceSupplier.get()).isNotNull();
    assertThat(readExecutorServiceSupplier.get()).isInstanceOf(ThreadPoolExecutor.class);
    assertThat(((ThreadPoolExecutor) readExecutorServiceSupplier.get()).getCorePoolSize())
        .isEqualTo(16);
    assertThat(readExecutorServiceSupplier.get())
        .isSameInstanceAs(readExecutorServiceSupplier.get());
  }

  @Test
  void
      initializeStatusExecutionServiceSupplier_whenMetadataLookupParallelEnabled_shouldReturnCachedExecutorService() {
    GcsFileSystemImpl fileSystemImpl = (GcsFileSystemImpl) gcsFileSystem;

    Supplier<ExecutorService> statusExecutorServiceSupplier =
        fileSystemImpl.initializeStatusExecutionServiceSupplier();

    assertThat(statusExecutorServiceSupplier).isNotNull();
    assertThat(statusExecutorServiceSupplier.get()).isNotNull();
    assertThat(((ThreadPoolExecutor) statusExecutorServiceSupplier.get()).getQueue())
        .isInstanceOf(LinkedBlockingQueue.class);
    assertThat(statusExecutorServiceSupplier.get())
        .isSameInstanceAs(statusExecutorServiceSupplier.get());
  }

  @Test
  void
      initializeStatusExecutionServiceSupplier_whenMetadataLookupParallelDisabled_shouldReturnLazyExecutorService()
          throws Exception {
    GcsFileSystemOptions options =
        TEST_GCS_FILESYSTEM_OPTIONS.toBuilder().setMetadataLookupParallelEnabled(false).build();
    // Use try-with-resources to ensure GcsFileSystemImpl is closed with its internal executors.
    try (GcsFileSystemImpl fileSystemImpl = new GcsFileSystemImpl(mock(GcsClient.class), options)) {

      Supplier<ExecutorService> statusExecutorServiceSupplier =
          fileSystemImpl.initializeStatusExecutionServiceSupplier();

      assertThat(statusExecutorServiceSupplier).isNotNull();
      assertThat(statusExecutorServiceSupplier.get()).isNotNull();
      assertThat(statusExecutorServiceSupplier.get()).isInstanceOf(LazyExecutorService.class);
    }
  }

  @Test
  void constructor_prefetchEnabled_createsPrefetchBufferCache() {
    try (GcsFileSystemImpl fileSystemImpl =
        new GcsFileSystemImpl(mock(GcsClient.class), prefetchEnabledOptions())) {

      Optional<PrefetchBufferCache> bufferCache =
          fileSystemImpl.getCacheManager().getPrefetchBufferCache();

      assertThat(bufferCache).isPresent();
    }
  }

  @Test
  void constructor_prefetchDisabled_createsNoPrefetchBufferCache() {
    try (GcsFileSystemImpl fileSystemImpl =
        new GcsFileSystemImpl(mock(GcsClient.class), TEST_GCS_FILESYSTEM_OPTIONS)) {

      Optional<PrefetchBufferCache> bufferCache =
          fileSystemImpl.getCacheManager().getPrefetchBufferCache();

      assertThat(bufferCache).isEmpty();
    }
  }

  @Test
  void close_prefetchEnabled_clearsSchemaAccessHistory() {
    GcsFileSystemImpl fileSystemImpl =
        new GcsFileSystemImpl(mock(GcsClient.class), prefetchEnabledOptions());
    SchemaAccessHistory accessHistory =
        fileSystemImpl.getCacheManager().getSchemaAccessHistory().get();
    accessHistory.recordDataAccess(/* schemaFingerprint= */ 1L, "column");

    fileSystemImpl.close();

    assertThat(accessHistory.getDataColumns(/* schemaFingerprint= */ 1L)).isEmpty();
  }

  private static GcsFileSystemOptions prefetchEnabledOptions() {
    return testOptionsBuilder()
        .setGcsPrefetchOptions(GcsPrefetchOptions.builder().setEnabled(true).build())
        .build();
  }

  @Test
  void close_whenTerminationSucceeds_shutsDownGracefully() throws InterruptedException {
    ExecutorService mockReadExecutorService = mock(ExecutorService.class);
    ExecutorService mockStatusExecutorService = mock(ExecutorService.class);
    when(mockReadExecutorService.awaitTermination(anyLong(), any(TimeUnit.class))).thenReturn(true);
    when(mockStatusExecutorService.awaitTermination(anyLong(), any(TimeUnit.class)))
        .thenReturn(true);
    GcsFileSystemImpl fileSystemWithMockExecutor =
        new GcsFileSystemImpl(mockClient, TEST_GCS_FILESYSTEM_OPTIONS) {
          @Override
          Supplier<ExecutorService> initializeReadExecutionServiceSupplier() {
            return () -> mockReadExecutorService;
          }

          @Override
          Supplier<ExecutorService> initializeStatusExecutionServiceSupplier() {
            return () -> mockStatusExecutorService;
          }
        };

    fileSystemWithMockExecutor.close();
    InOrder inOrder = inOrder(mockReadExecutorService, mockStatusExecutorService, mockClient);

    inOrder.verify(mockReadExecutorService).shutdown();
    inOrder.verify(mockStatusExecutorService).shutdown();
    inOrder.verify(mockReadExecutorService).awaitTermination(anyLong(), any(TimeUnit.class));
    inOrder.verify(mockStatusExecutorService).awaitTermination(anyLong(), any(TimeUnit.class));
    inOrder.verify(mockClient).close();
    verify(mockReadExecutorService, never()).shutdownNow();
    verify(mockStatusExecutorService, never()).shutdownNow();
  }

  @Test
  void close_whenTerminationTimesOut_shutsDownNow() throws InterruptedException {
    ExecutorService mockReadExecutorService = mock(ExecutorService.class);
    ExecutorService mockStatusExecutorService = mock(ExecutorService.class);
    when(mockReadExecutorService.awaitTermination(anyLong(), any(TimeUnit.class)))
        .thenReturn(false);
    when(mockStatusExecutorService.awaitTermination(anyLong(), any(TimeUnit.class)))
        .thenReturn(false);
    GcsFileSystemImpl fileSystemWithMockExecutor =
        new GcsFileSystemImpl(mockClient, TEST_GCS_FILESYSTEM_OPTIONS) {
          @Override
          Supplier<ExecutorService> initializeReadExecutionServiceSupplier() {
            return () -> mockReadExecutorService;
          }

          @Override
          Supplier<ExecutorService> initializeStatusExecutionServiceSupplier() {
            return () -> mockStatusExecutorService;
          }
        };

    fileSystemWithMockExecutor.close();
    InOrder inOrder = inOrder(mockReadExecutorService, mockStatusExecutorService, mockClient);

    inOrder.verify(mockReadExecutorService).shutdown();
    inOrder.verify(mockStatusExecutorService).shutdown();
    inOrder.verify(mockReadExecutorService).awaitTermination(anyLong(), any(TimeUnit.class));
    inOrder.verify(mockReadExecutorService).shutdownNow();
    inOrder.verify(mockStatusExecutorService).awaitTermination(anyLong(), any(TimeUnit.class));
    inOrder.verify(mockStatusExecutorService).shutdownNow();
    inOrder.verify(mockClient).close();
  }

  @Test
  void close_whenInterrupted_reInterruptsThreadAndShutsDownNow() throws InterruptedException {
    ExecutorService mockReadExecutorService = mock(ExecutorService.class);
    ExecutorService mockStatusExecutorService = mock(ExecutorService.class);
    when(mockReadExecutorService.awaitTermination(anyLong(), any(TimeUnit.class)))
        .thenThrow(new InterruptedException());
    GcsFileSystemImpl fileSystemWithMockExecutor =
        new GcsFileSystemImpl(mockClient, TEST_GCS_FILESYSTEM_OPTIONS) {
          @Override
          Supplier<ExecutorService> initializeReadExecutionServiceSupplier() {
            return () -> mockReadExecutorService;
          }

          @Override
          Supplier<ExecutorService> initializeStatusExecutionServiceSupplier() {
            return () -> mockStatusExecutorService;
          }
        };

    fileSystemWithMockExecutor.close();
    InOrder inOrder = inOrder(mockReadExecutorService, mockStatusExecutorService, mockClient);

    inOrder.verify(mockReadExecutorService).shutdown();
    inOrder.verify(mockStatusExecutorService).shutdown();
    inOrder.verify(mockReadExecutorService).awaitTermination(anyLong(), any(TimeUnit.class));
    inOrder.verify(mockReadExecutorService).shutdownNow();
    inOrder.verify(mockStatusExecutorService).shutdownNow();
    inOrder.verify(mockClient).close();
    assertThat(Thread.currentThread().isInterrupted()).isTrue();
    Thread.interrupted(); // Clear interrupted status to not affect other tests
  }

  @Test
  void close_whenInterruptedWithQueuedVectoredRead_failsQueuedRange() throws Exception {
    CountDownLatch workerStarted = new CountDownLatch(1);
    CountDownLatch releaseWorker = new CountDownLatch(1);
    ThreadPoolExecutor readExecutor =
        new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
    ExecutorService statusExecutor = new LazyExecutorService();
    GcsFileSystemImpl fs =
        new GcsFileSystemImpl(mockClient, TEST_GCS_FILESYSTEM_OPTIONS) {
          @Override
          Supplier<ExecutorService> initializeReadExecutionServiceSupplier() {
            return () -> readExecutor;
          }

          @Override
          Supplier<ExecutorService> initializeStatusExecutionServiceSupplier() {
            return () -> statusExecutor;
          }
        };
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    Storage fakeStorage = LocalStorageHelper.getOptions().getService();
    StorageTestUtils.createBlobInStorage(
        fakeStorage, BlobId.of(TEST_BUCKET, TEST_OBJECT), "hello world");
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(11L).build();
    GcsObjectRange queuedRange =
        GcsObjectRange.builder()
            .setOffset(0L)
            .setLength(4)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    boolean wasInterrupted;

    try (GcsReadChannel channel =
        new GcsReadChannel(
            fakeStorage,
            itemInfo,
            GcsReadOptions.builder().build(),
            () -> readExecutor,
            fs.getTelemetry())) {
      readExecutor.execute(
          () -> {
            workerStarted.countDown();
            try {
              releaseWorker.await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          });
      assertThat(workerStarted.await(5, TimeUnit.SECONDS)).isTrue();
      channel.readVectored(ImmutableList.of(queuedRange), ByteBuffer::allocate);

      Thread.currentThread().interrupt();
      try {
        fs.close();
      } finally {
        wasInterrupted = Thread.interrupted();
      }
    } finally {
      releaseWorker.countDown();
      readExecutor.shutdownNow();
      readExecutor.awaitTermination(5, TimeUnit.SECONDS);
    }

    assertThat(wasInterrupted).isTrue();
    ExecutionException exception =
        assertThrows(
            ExecutionException.class,
            () -> queuedRange.getByteBufferFuture().get(5, TimeUnit.SECONDS));
    assertThat(exception).hasCauseThat().isInstanceOf(IOException.class);
    assertThat(exception.getCause()).hasCauseThat().isInstanceOf(IOException.class);
    assertThat(exception.getCause().getCause())
        .hasMessageThat()
        .isEqualTo("Read cancelled because GcsFileSystem is closed");
  }

  @Test
  void close_whenTerminationTimesOutWithPendingTasks_abortsAndCancels()
      throws InterruptedException {
    ExecutorService mockReadExecutorService = mock(ExecutorService.class);
    ExecutorService mockStatusExecutorService = mock(ExecutorService.class);
    AbortableTask mockAbortable = mock(AbortableTask.class);
    FutureTask<Void> readFutureTask = new FutureTask<>(() -> null);
    AtomicBoolean plainRunnableExecuted = new AtomicBoolean(false);
    Runnable plainRunnable = () -> plainRunnableExecuted.set(true);
    FutureTask<Void> statusFutureTask = new FutureTask<>(() -> null);
    when(mockReadExecutorService.awaitTermination(anyLong(), any(TimeUnit.class)))
        .thenReturn(false);
    when(mockStatusExecutorService.awaitTermination(anyLong(), any(TimeUnit.class)))
        .thenReturn(false);
    ImmutableList<Runnable> pendingReadTasks =
        ImmutableList.of(mockAbortable, readFutureTask, plainRunnable);
    ImmutableList<Runnable> pendingStatusTasks = ImmutableList.of(statusFutureTask);
    when(mockReadExecutorService.shutdownNow()).thenReturn(pendingReadTasks);
    when(mockStatusExecutorService.shutdownNow()).thenReturn(pendingStatusTasks);
    GcsFileSystemImpl fs =
        new GcsFileSystemImpl(mockClient, TEST_GCS_FILESYSTEM_OPTIONS) {
          @Override
          Supplier<ExecutorService> initializeReadExecutionServiceSupplier() {
            return () -> mockReadExecutorService;
          }

          @Override
          Supplier<ExecutorService> initializeStatusExecutionServiceSupplier() {
            return () -> mockStatusExecutorService;
          }
        };

    fs.close();

    ArgumentCaptor<IOException> causeCaptor = ArgumentCaptor.forClass(IOException.class);
    verify(mockAbortable).abort(causeCaptor.capture());
    assertThat(causeCaptor.getValue())
        .hasMessageThat()
        .isEqualTo("Read cancelled because GcsFileSystem is closed");
    assertThat(readFutureTask.isCancelled()).isTrue();
    assertThat(statusFutureTask.isCancelled()).isTrue();
    assertThat(plainRunnableExecuted.get()).isFalse();
  }

  @Test
  void close_whenInterruptedAndReadShutdownNowThrows_stillShutsDownStatusAndRestoresInterrupt()
      throws InterruptedException {
    ExecutorService mockReadExecutorService = mock(ExecutorService.class);
    ExecutorService mockStatusExecutorService = mock(ExecutorService.class);
    Telemetry mockTelemetry = mock(Telemetry.class);
    AnalyticsCacheManager mockCacheManager = mock(AnalyticsCacheManager.class);
    RuntimeException readShutdownNowFailure = new RuntimeException("read shutdownNow failed");
    when(mockReadExecutorService.awaitTermination(anyLong(), any(TimeUnit.class)))
        .thenThrow(new InterruptedException());
    doThrow(readShutdownNowFailure).when(mockReadExecutorService).shutdownNow();
    GcsFileSystemImpl fs =
        new GcsFileSystemImpl(
            mockClient, TEST_GCS_FILESYSTEM_OPTIONS, mockTelemetry, mockCacheManager) {
          @Override
          Supplier<ExecutorService> initializeReadExecutionServiceSupplier() {
            return () -> mockReadExecutorService;
          }

          @Override
          Supplier<ExecutorService> initializeStatusExecutionServiceSupplier() {
            return () -> mockStatusExecutorService;
          }
        };

    boolean wasInterrupted;
    RuntimeException thrown;
    try {
      thrown = assertThrows(RuntimeException.class, fs::close);
    } finally {
      wasInterrupted = Thread.interrupted();
    }

    assertThat(thrown).isSameInstanceAs(readShutdownNowFailure);
    assertThat(wasInterrupted).isTrue();
    verify(mockStatusExecutorService).shutdownNow();
    verify(mockCacheManager).invalidateAll();
    verify(mockClient).close();
    verify(mockTelemetry).close();
  }

  @Test
  void close_whenAbortingPendingTaskThrows_stillAbortsAndCancelsRemainingTasks()
      throws InterruptedException {
    ExecutorService mockReadExecutorService = mock(ExecutorService.class);
    ExecutorService mockStatusExecutorService = mock(ExecutorService.class);
    AbortableTask failingAbortable = mock(AbortableTask.class);
    RuntimeException abortFailure = new RuntimeException("abort failed");
    doThrow(abortFailure).when(failingAbortable).abort(any(Throwable.class));
    AbortableTask secondAbortable = mock(AbortableTask.class);
    FutureTask<Void> pendingFuture = new FutureTask<>(() -> null);
    when(mockReadExecutorService.awaitTermination(anyLong(), any(TimeUnit.class)))
        .thenReturn(false);
    when(mockStatusExecutorService.awaitTermination(anyLong(), any(TimeUnit.class)))
        .thenReturn(true);
    when(mockReadExecutorService.shutdownNow())
        .thenReturn(ImmutableList.of(failingAbortable, secondAbortable, pendingFuture));
    GcsFileSystemImpl fs =
        new GcsFileSystemImpl(mockClient, TEST_GCS_FILESYSTEM_OPTIONS) {
          @Override
          Supplier<ExecutorService> initializeReadExecutionServiceSupplier() {
            return () -> mockReadExecutorService;
          }

          @Override
          Supplier<ExecutorService> initializeStatusExecutionServiceSupplier() {
            return () -> mockStatusExecutorService;
          }
        };

    RuntimeException thrown = assertThrows(RuntimeException.class, fs::close);

    assertThat(thrown).isSameInstanceAs(abortFailure);
    verify(secondAbortable).abort(any(IOException.class));
    assertThat(pendingFuture.isCancelled()).isTrue();
    verify(mockStatusExecutorService).awaitTermination(anyLong(), any(TimeUnit.class));
    verify(mockClient).close();
  }

  @Test
  void close_whenReadExecutorShutdownThrows_stillShutsDownStatusExecutor()
      throws InterruptedException {
    ExecutorService mockReadExecutorService = mock(ExecutorService.class);
    ExecutorService mockStatusExecutorService = mock(ExecutorService.class);
    RuntimeException readShutdownFailure = new RuntimeException("read shutdown failed");
    doThrow(readShutdownFailure).when(mockReadExecutorService).shutdown();
    when(mockStatusExecutorService.awaitTermination(anyLong(), any(TimeUnit.class)))
        .thenReturn(true);
    GcsFileSystemImpl fs =
        new GcsFileSystemImpl(mockClient, TEST_GCS_FILESYSTEM_OPTIONS) {
          @Override
          Supplier<ExecutorService> initializeReadExecutionServiceSupplier() {
            return () -> mockReadExecutorService;
          }

          @Override
          Supplier<ExecutorService> initializeStatusExecutionServiceSupplier() {
            return () -> mockStatusExecutorService;
          }
        };

    RuntimeException thrown = assertThrows(RuntimeException.class, fs::close);

    assertThat(thrown).isSameInstanceAs(readShutdownFailure);
    verify(mockReadExecutorService, never()).awaitTermination(anyLong(), any(TimeUnit.class));
    verify(mockStatusExecutorService).shutdown();
    verify(mockStatusExecutorService).awaitTermination(anyLong(), any(TimeUnit.class));
    verify(mockClient).close();
  }

  @Test
  void getOptions_shouldReturnConfiguredOptions() {
    assertEquals(TEST_GCS_FILESYSTEM_OPTIONS, gcsFileSystem.getFileSystemOptions());
  }

  @Test
  void getGcsClient_shouldReturnConfiguredClient() {
    assertEquals(mockClient, gcsFileSystem.getGcsClient());
  }

  @Test
  void getCacheManager_default_returnsNonNullInstance() {
    assertThat(gcsFileSystem.getCacheManager()).isNotNull();
  }

  @Test
  void initializeTelemetry_registerListenersToTelemetry() {
    OperationListener mockListener = mock(OperationListener.class);
    CustomTelemetryOptions customTelemetryOptions =
        CustomTelemetryOptions.builder()
            .setOperationListeners(ImmutableList.of(mockListener))
            .build();
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder().setCustomTelemetryOptions(customTelemetryOptions).build();
    GcsFileSystemOptions options =
        testOptionsBuilder().setAnalyticsCoreTelemetryOptions(telemetryOptions).build();

    try (GcsFileSystemImpl unused = new GcsFileSystemImpl(options)) {
      verify(mockListener, times(1)).onOperationStart(any(Operation.class));
    }
  }

  @Test
  void initializeTelemetry_loggingOptionsEnabled_registersLoggingTelemetryReporter() {
    LoggingTelemetryOptions loggingOptions =
        LoggingTelemetryOptions.builder().setEnabled(true).build();
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder().setLoggingTelemetryOptions(loggingOptions).build();
    GcsFileSystemOptions options =
        testOptionsBuilder().setAnalyticsCoreTelemetryOptions(telemetryOptions).build();

    try (GcsFileSystemImpl fileSystem = new GcsFileSystemImpl(options)) {
      List<OperationListener> registeredListeners =
          getRegisteredTelemetryListeners(fileSystem.getTelemetry());
      OperationListener reporter = registeredListeners.get(0);

      assertThat(reporter).isInstanceOf(LoggingTelemetryReporter.class);
      assertThat(getRegisteredTelemetryListeners(fileSystem.getTelemetry())).contains(reporter);
    }
  }

  @Test
  void initializeTelemetry_loggingOptionsDisabled_doesNotRegisterReporter() {
    LoggingTelemetryOptions loggingOptions =
        LoggingTelemetryOptions.builder().setEnabled(false).build();
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder().setLoggingTelemetryOptions(loggingOptions).build();
    GcsFileSystemOptions options =
        testOptionsBuilder().setAnalyticsCoreTelemetryOptions(telemetryOptions).build();

    try (GcsFileSystemImpl fileSystem = new GcsFileSystemImpl(options)) {
      assertThat(getRegisteredTelemetryListeners(fileSystem.getTelemetry())).isEmpty();
    }
  }

  @Test
  void initializeTelemetry_openTelemetryOptionsEnabled_registersOpenTelemetryReporter() {
    OpenTelemetryOptions openTelemetryOptions =
        OpenTelemetryOptions.builder().setEnabled(true).build();
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder().setOpenTelemetryOptions(openTelemetryOptions).build();
    GcsFileSystemOptions options =
        testOptionsBuilder().setAnalyticsCoreTelemetryOptions(telemetryOptions).build();

    try (GcsFileSystemImpl fileSystem = new GcsFileSystemImpl(options)) {
      List<OperationListener> registeredListeners =
          getRegisteredTelemetryListeners(fileSystem.getTelemetry());
      OperationListener reporter = registeredListeners.get(0);

      assertThat(reporter).isInstanceOf(OpenTelemetryReporter.class);
    }
  }

  @Test
  void initializeTelemetry_openTelemetryOptionsDisabled_doesNotRegisterReporter() {
    OpenTelemetryOptions openTelemetryOptions =
        OpenTelemetryOptions.builder().setEnabled(false).build();
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder().setOpenTelemetryOptions(openTelemetryOptions).build();
    GcsFileSystemOptions options =
        testOptionsBuilder().setAnalyticsCoreTelemetryOptions(telemetryOptions).build();

    try (GcsFileSystemImpl fileSystem = new GcsFileSystemImpl(options)) {
      assertThat(getRegisteredTelemetryListeners(fileSystem.getTelemetry())).isEmpty();
    }
  }

  @Test
  void close_openTelemetryEnabled_removesRegisteredReporters() {
    OpenTelemetryOptions openTelemetryOptions =
        OpenTelemetryOptions.builder().setEnabled(true).build();
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder().setOpenTelemetryOptions(openTelemetryOptions).build();
    GcsFileSystemOptions options =
        testOptionsBuilder().setAnalyticsCoreTelemetryOptions(telemetryOptions).build();

    GcsFileSystemImpl fileSystem = new GcsFileSystemImpl(options);
    int listnerCountBeforeClose = getRegisteredTelemetryListeners(fileSystem.getTelemetry()).size();

    fileSystem.close();

    assertThat(listnerCountBeforeClose).isEqualTo(1);
    assertThat(getRegisteredTelemetryListeners(fileSystem.getTelemetry())).isEmpty();
  }

  @Test
  void close_loggingTelemetryEnabled_removesRegisteredReporters() {
    LoggingTelemetryOptions loggingOptions =
        LoggingTelemetryOptions.builder().setEnabled(true).build();
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder().setLoggingTelemetryOptions(loggingOptions).build();
    GcsFileSystemOptions options =
        testOptionsBuilder().setAnalyticsCoreTelemetryOptions(telemetryOptions).build();

    GcsFileSystemImpl fileSystem = new GcsFileSystemImpl(options);
    List<OperationListener> registeredListeners =
        getRegisteredTelemetryListeners(fileSystem.getTelemetry());
    assertThat(registeredListeners).hasSize(1);
    OperationListener reporter = registeredListeners.get(0);

    assertThat(getRegisteredTelemetryListeners(fileSystem.getTelemetry())).contains(reporter);

    fileSystem.close();

    assertThat(getRegisteredTelemetryListeners(fileSystem.getTelemetry())).isEmpty();
    assertThat(getRegisteredTelemetryListeners(fileSystem.getTelemetry())).doesNotContain(reporter);
  }

  @Test
  void createTelemetry_whenSubsequentListenerThrows_closesAlreadyCreatedListeners() {
    LoggingTelemetryOptions loggingOptions =
        LoggingTelemetryOptions.builder().setEnabled(true).build();
    OpenTelemetryOptions invalidOpenTelemetryOptions =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.PRE_CONFIGURED)
            .build();
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder()
            .setLoggingTelemetryOptions(loggingOptions)
            .setOpenTelemetryOptions(invalidOpenTelemetryOptions)
            .build();

    try (MockedConstruction<LoggingTelemetryReporter> loggingConstruction =
        mockConstruction(LoggingTelemetryReporter.class)) {
      assertThrows(
          IllegalStateException.class, () -> GcsFileSystemImpl.createTelemetry(telemetryOptions));

      assertThat(loggingConstruction.constructed()).hasSize(1);
      verify(loggingConstruction.constructed().get(0)).close();
    }
  }

  @Test
  void constructor_whenGcsClientCreationThrows_closesTelemetryListeners() {
    OperationListener mockListener = mock(OperationListener.class);
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder()
            .setCustomTelemetryOptions(
                CustomTelemetryOptions.builder()
                    .setOperationListeners(ImmutableList.of(mockListener))
                    .build())
            .build();
    GcsFileSystemOptions options =
        testOptionsBuilder().setAnalyticsCoreTelemetryOptions(telemetryOptions).build();

    try (MockedConstruction<GcsClientImpl> ignored =
        mockConstruction(
            GcsClientImpl.class,
            (mock, context) -> {
              throw new IllegalStateException("GcsClientImpl creation failed");
            })) {
      RuntimeException exception =
          assertThrows(RuntimeException.class, () -> new GcsFileSystemImpl(options));

      assertThat(exception).hasCauseThat().isInstanceOf(IllegalStateException.class);
      assertThat(exception.getCause()).hasMessageThat().isEqualTo("GcsClientImpl creation failed");
      verify(mockListener).close();
    }
  }

  @Test
  void close_whenGcsClientCloseThrows_stillClosesTelemetry() {
    OperationListener mockListener = mock(OperationListener.class);
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder()
            .setCustomTelemetryOptions(
                CustomTelemetryOptions.builder()
                    .setOperationListeners(ImmutableList.of(mockListener))
                    .build())
            .build();
    GcsFileSystemOptions options =
        testOptionsBuilder().setAnalyticsCoreTelemetryOptions(telemetryOptions).build();
    GcsClient failingCloseClient = mock(GcsClient.class);
    doThrow(new IllegalStateException("client close failed")).when(failingCloseClient).close();

    GcsFileSystemImpl fileSystem = new GcsFileSystemImpl(failingCloseClient, options);
    IllegalStateException exception = assertThrows(IllegalStateException.class, fileSystem::close);

    assertThat(exception).hasMessageThat().isEqualTo("client close failed");
    verify(mockListener).close();
  }

  @Test
  void close_whenGcsClientAndTelemetryCloseBothThrow_preservesClientExceptionAsPrimary() {
    OperationListener failingListener = mock(OperationListener.class);
    doThrow(new IllegalStateException("telemetry close failed")).when(failingListener).close();
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder()
            .setCustomTelemetryOptions(
                CustomTelemetryOptions.builder()
                    .setOperationListeners(ImmutableList.of(failingListener))
                    .build())
            .build();
    GcsFileSystemOptions options =
        testOptionsBuilder().setAnalyticsCoreTelemetryOptions(telemetryOptions).build();
    GcsClient failingCloseClient = mock(GcsClient.class);
    doThrow(new IllegalStateException("client close failed")).when(failingCloseClient).close();

    GcsFileSystemImpl fileSystem = new GcsFileSystemImpl(failingCloseClient, options);
    IllegalStateException exception = assertThrows(IllegalStateException.class, fileSystem::close);

    assertThat(exception).hasMessageThat().isEqualTo("client close failed");
    assertThat(exception.getSuppressed()).hasLength(1);
    assertThat(exception.getSuppressed()[0]).isInstanceOf(IllegalStateException.class);
    assertThat(exception.getSuppressed()[0]).hasMessageThat().isEqualTo("telemetry close failed");
  }

  @Test
  void createTelemetry_whenPriorListenerCloseThrowsOnFailure_attachesSuppressedException() {
    LoggingTelemetryOptions loggingOptions =
        LoggingTelemetryOptions.builder().setEnabled(true).build();
    OpenTelemetryOptions invalidOpenTelemetryOptions =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.PRE_CONFIGURED)
            .build();
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder()
            .setLoggingTelemetryOptions(loggingOptions)
            .setOpenTelemetryOptions(invalidOpenTelemetryOptions)
            .build();
    IllegalStateException closeFailure = new IllegalStateException("logging close failed");

    try (MockedConstruction<LoggingTelemetryReporter> ignored =
        mockConstruction(
            LoggingTelemetryReporter.class,
            (mock, context) -> doThrow(closeFailure).when(mock).close())) {
      IllegalStateException thrown =
          assertThrows(
              IllegalStateException.class,
              () -> GcsFileSystemImpl.createTelemetry(telemetryOptions));

      assertThat(thrown.getSuppressed()).asList().containsExactly(closeFailure);
    }
  }

  @Test
  void constructor_whenOnOperationEndThrowsErrorAfterClientCreation_closesClientAndTelemetry() {
    AssertionError endError = new AssertionError("onOperationEnd error");
    OperationListener failingListener = mock(OperationListener.class);
    doThrow(endError).when(failingListener).onOperationEnd(any(Operation.class), any());
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder()
            .setCustomTelemetryOptions(
                CustomTelemetryOptions.builder()
                    .setOperationListeners(ImmutableList.of(failingListener))
                    .build())
            .build();
    GcsFileSystemOptions options =
        testOptionsBuilder().setAnalyticsCoreTelemetryOptions(telemetryOptions).build();

    try (MockedConstruction<GcsClientImpl> clientConstruction =
        mockConstruction(GcsClientImpl.class)) {
      AssertionError thrown =
          assertThrows(AssertionError.class, () -> new GcsFileSystemImpl(options));

      assertThat(thrown).isSameInstanceAs(endError);
      assertThat(clientConstruction.constructed()).hasSize(1);
      verify(clientConstruction.constructed().get(0)).close();
      verify(failingListener).close();
    }
  }

  @Test
  void constructor_whenOnOperationEndThrowsErrorAndClientCloseThrows_attachesSuppressedFailure() {
    AssertionError endError = new AssertionError("onOperationEnd error");
    IllegalStateException clientCloseFailure = new IllegalStateException("client close failed");
    OperationListener failingListener = mock(OperationListener.class);
    doThrow(endError).when(failingListener).onOperationEnd(any(Operation.class), any());
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder()
            .setCustomTelemetryOptions(
                CustomTelemetryOptions.builder()
                    .setOperationListeners(ImmutableList.of(failingListener))
                    .build())
            .build();
    GcsFileSystemOptions options =
        testOptionsBuilder().setAnalyticsCoreTelemetryOptions(telemetryOptions).build();

    try (MockedConstruction<GcsClientImpl> clientConstruction =
        mockConstruction(
            GcsClientImpl.class,
            (mock, context) -> doThrow(clientCloseFailure).when(mock).close())) {
      AssertionError thrown =
          assertThrows(AssertionError.class, () -> new GcsFileSystemImpl(options));

      assertThat(thrown).isSameInstanceAs(endError);
      assertThat(thrown.getSuppressed()).asList().containsExactly(clientCloseFailure);
      assertThat(clientConstruction.constructed()).hasSize(1);
      verify(failingListener).close();
    }
  }

  @Test
  void constructor_whenCacheManagerCreationFailsInTwoArgConstructor_closesTelemetry() {
    OperationListener mockListener = mock(OperationListener.class);
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder()
            .setCustomTelemetryOptions(
                CustomTelemetryOptions.builder()
                    .setOperationListeners(ImmutableList.of(mockListener))
                    .build())
            .build();
    GcsFileSystemOptions options =
        testOptionsBuilder().setAnalyticsCoreTelemetryOptions(telemetryOptions).build();

    try (MockedConstruction<AnalyticsCacheManager> ignored =
        mockConstruction(
            AnalyticsCacheManager.class,
            (mock, context) -> {
              throw new IllegalStateException("cache manager failed");
            })) {
      RuntimeException thrown =
          assertThrows(RuntimeException.class, () -> new GcsFileSystemImpl(mockClient, options));

      assertThat(thrown).hasCauseThat().isInstanceOf(IllegalStateException.class);
      assertThat(thrown.getCause()).hasMessageThat().isEqualTo("cache manager failed");
      verify(mockListener).close();
    }
  }

  @Test
  void
      constructor_whenStrategyCreationFailsInFourArgConstructor_closesTelemetryAndAttachesSuppressed() {
    Telemetry mockTelemetry = mock(Telemetry.class);
    IllegalStateException telemetryCloseFailure =
        new IllegalStateException("telemetry close failed");
    doThrow(telemetryCloseFailure).when(mockTelemetry).close();
    AnalyticsCacheManager cacheManager =
        new AnalyticsCacheManager(TEST_GCS_FILESYSTEM_OPTIONS.getGcsCacheOptions());

    try (MockedConstruction<FlatNamespaceStrategyImpl> ignored =
        mockConstruction(
            FlatNamespaceStrategyImpl.class,
            (mock, context) -> {
              throw new IllegalStateException("strategy failed");
            })) {
      RuntimeException thrown =
          assertThrows(
              RuntimeException.class,
              () ->
                  new GcsFileSystemImpl(
                      mockClient, TEST_GCS_FILESYSTEM_OPTIONS, mockTelemetry, cacheManager));

      assertThat(thrown).hasCauseThat().isInstanceOf(IllegalStateException.class);
      assertThat(thrown.getCause()).hasMessageThat().isEqualTo("strategy failed");
      assertThat(thrown.getSuppressed()).asList().containsExactly(telemetryCloseFailure);
      verify(mockTelemetry).close();
    }
  }

  @Test
  void constructor_whenStrategyCreationFailsWithNullTelemetry_rethrowsWithoutNpe() {
    AnalyticsCacheManager cacheManager =
        new AnalyticsCacheManager(TEST_GCS_FILESYSTEM_OPTIONS.getGcsCacheOptions());

    try (MockedConstruction<FlatNamespaceStrategyImpl> ignored =
        mockConstruction(
            FlatNamespaceStrategyImpl.class,
            (mock, context) -> {
              throw new IllegalStateException("strategy failed");
            })) {
      RuntimeException thrown =
          assertThrows(
              RuntimeException.class,
              () ->
                  new GcsFileSystemImpl(
                      mockClient, TEST_GCS_FILESYSTEM_OPTIONS, null, cacheManager));

      assertThat(thrown).hasCauseThat().isInstanceOf(IllegalStateException.class);
      assertThat(thrown.getCause()).hasMessageThat().isEqualTo("strategy failed");
    }
  }

  @Test
  void close_whenExecutorShutdownThrows_stillClosesClientAndTelemetryWithSuppressed() {
    OperationListener failingListener = mock(OperationListener.class);
    IllegalStateException telemetryFailure = new IllegalStateException("telemetry close failed");
    doThrow(telemetryFailure).when(failingListener).close();
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder()
            .setCustomTelemetryOptions(
                CustomTelemetryOptions.builder()
                    .setOperationListeners(ImmutableList.of(failingListener))
                    .build())
            .build();
    GcsFileSystemOptions options =
        testOptionsBuilder().setAnalyticsCoreTelemetryOptions(telemetryOptions).build();
    ExecutorService failingExecutor = mock(ExecutorService.class);
    RuntimeException executorFailure = new RuntimeException("executor shutdown failed");
    doThrow(executorFailure).when(failingExecutor).shutdown();
    GcsClient failingCloseClient = mock(GcsClient.class);
    IllegalStateException clientFailure = new IllegalStateException("client close failed");
    doThrow(clientFailure).when(failingCloseClient).close();

    GcsFileSystemImpl fileSystem =
        new GcsFileSystemImpl(failingCloseClient, options) {
          @Override
          Supplier<ExecutorService> initializeReadExecutionServiceSupplier() {
            return () -> failingExecutor;
          }
        };

    RuntimeException thrown = assertThrows(RuntimeException.class, fileSystem::close);

    assertThat(thrown).isSameInstanceAs(executorFailure);
    assertThat(thrown.getSuppressed()).asList().containsExactly(clientFailure, telemetryFailure);
    verify(failingCloseClient).close();
    verify(failingListener).close();
  }

  @Test
  void close_whenClientCloseThrowsError_rethrowsErrorAndClosesTelemetry() {
    OperationListener mockListener = mock(OperationListener.class);
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder()
            .setCustomTelemetryOptions(
                CustomTelemetryOptions.builder()
                    .setOperationListeners(ImmutableList.of(mockListener))
                    .build())
            .build();
    GcsFileSystemOptions options =
        testOptionsBuilder().setAnalyticsCoreTelemetryOptions(telemetryOptions).build();
    GcsClient failingCloseClient = mock(GcsClient.class);
    AssertionError closeError = new AssertionError("client close error");
    doThrow(closeError).when(failingCloseClient).close();

    GcsFileSystemImpl fileSystem = new GcsFileSystemImpl(failingCloseClient, options);
    AssertionError thrown = assertThrows(AssertionError.class, fileSystem::close);

    assertThat(thrown).isSameInstanceAs(closeError);
    verify(mockListener).close();
  }

  @Test
  void close_whenClientAndTelemetryThrowSameExceptionInstance_avoidsSelfSuppression() {
    IllegalStateException sharedFailure = new IllegalStateException("shared failure");
    OperationListener failingListener = mock(OperationListener.class);
    doThrow(sharedFailure).when(failingListener).close();
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder()
            .setCustomTelemetryOptions(
                CustomTelemetryOptions.builder()
                    .setOperationListeners(ImmutableList.of(failingListener))
                    .build())
            .build();
    GcsFileSystemOptions options =
        testOptionsBuilder().setAnalyticsCoreTelemetryOptions(telemetryOptions).build();
    GcsClient failingCloseClient = mock(GcsClient.class);
    doThrow(sharedFailure).when(failingCloseClient).close();

    GcsFileSystemImpl fileSystem = new GcsFileSystemImpl(failingCloseClient, options);
    IllegalStateException thrown = assertThrows(IllegalStateException.class, fileSystem::close);

    assertThat(thrown).isSameInstanceAs(sharedFailure);
    assertThat(thrown.getSuppressed()).isEmpty();
    verify(failingListener).close();
  }

  @Test
  void close_whenCacheManagerInvalidateAllThrows_stillClosesClientAndTelemetry() {
    AnalyticsCacheManager failingCacheManager = mock(AnalyticsCacheManager.class);
    IllegalStateException cacheFailure = new IllegalStateException("cache invalidation failed");
    doThrow(cacheFailure).when(failingCacheManager).invalidateAll();
    GcsClient failingCloseClient = mock(GcsClient.class);
    IllegalStateException clientFailure = new IllegalStateException("client close failed");
    doThrow(clientFailure).when(failingCloseClient).close();
    Telemetry failingTelemetry = mock(Telemetry.class);
    IllegalStateException telemetryFailure = new IllegalStateException("telemetry close failed");
    doThrow(telemetryFailure).when(failingTelemetry).close();

    GcsFileSystemImpl fileSystem =
        new GcsFileSystemImpl(
            failingCloseClient, TEST_GCS_FILESYSTEM_OPTIONS, failingTelemetry, failingCacheManager);

    IllegalStateException thrown = assertThrows(IllegalStateException.class, fileSystem::close);

    assertThat(thrown).isSameInstanceAs(cacheFailure);
    assertThat(thrown.getSuppressed()).asList().containsExactly(clientFailure, telemetryFailure);
    InOrder order = inOrder(failingCacheManager, failingCloseClient, failingTelemetry);
    order.verify(failingCacheManager).invalidateAll();
    order.verify(failingCloseClient).close();
    order.verify(failingTelemetry).close();
  }

  @Test
  void createTelemetry_whenPriorListenerCloseThrowsSameInstance_avoidsSelfSuppression() {
    IllegalStateException sharedFailure = new IllegalStateException("shared telemetry failure");
    LoggingTelemetryOptions loggingOptions =
        LoggingTelemetryOptions.builder().setEnabled(true).build();
    OpenTelemetryOptions openTelemetryOptions =
        OpenTelemetryOptions.builder()
            .setEnabled(true)
            .setProviderType(OpenTelemetryOptions.ProviderType.CLOUD_MONITORING)
            .setProjectId("test-project-self-suppressed")
            .build();
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder()
            .setLoggingTelemetryOptions(loggingOptions)
            .setOpenTelemetryOptions(openTelemetryOptions)
            .build();

    try (MockedConstruction<LoggingTelemetryReporter> loggingConstruction =
            mockConstruction(
                LoggingTelemetryReporter.class,
                (mock, context) -> doThrow(sharedFailure).when(mock).close());
        MockedConstruction<CloudMonitoringOpenTelemetryProvider> ignoredProvider =
            mockConstruction(
                CloudMonitoringOpenTelemetryProvider.class,
                (mock, context) -> when(mock.getOpenTelemetry()).thenThrow(sharedFailure))) {
      IllegalStateException thrown =
          assertThrows(
              IllegalStateException.class,
              () -> GcsFileSystemImpl.createTelemetry(telemetryOptions));

      assertThat(thrown).isSameInstanceAs(sharedFailure);
      assertThat(thrown.getSuppressed()).isEmpty();
      assertThat(loggingConstruction.constructed()).hasSize(1);
      verify(loggingConstruction.constructed().get(0)).close();
    }
  }

  @Test
  void constructor_whenOnOperationEndAndClientCloseThrowSameInstance_avoidsSelfSuppression() {
    AssertionError sharedError = new AssertionError("shared error");
    OperationListener failingListener = mock(OperationListener.class);
    doThrow(sharedError).when(failingListener).onOperationEnd(any(Operation.class), any());
    TelemetryOptions telemetryOptions =
        TelemetryOptions.builder()
            .setCustomTelemetryOptions(
                CustomTelemetryOptions.builder()
                    .setOperationListeners(ImmutableList.of(failingListener))
                    .build())
            .build();
    GcsFileSystemOptions options =
        testOptionsBuilder().setAnalyticsCoreTelemetryOptions(telemetryOptions).build();

    try (MockedConstruction<GcsClientImpl> clientConstruction =
        mockConstruction(
            GcsClientImpl.class, (mock, context) -> doThrow(sharedError).when(mock).close())) {
      AssertionError thrown =
          assertThrows(AssertionError.class, () -> new GcsFileSystemImpl(options));

      assertThat(thrown).isSameInstanceAs(sharedError);
      assertThat(thrown.getSuppressed()).isEmpty();
      assertThat(clientConstruction.constructed()).hasSize(1);
      verify(clientConstruction.constructed().get(0)).close();
      verify(failingListener).close();
    }
  }

  @Test
  void constructor_whenInitAndTelemetryCloseThrowSameInstance_avoidsSelfSuppression() {
    IllegalStateException sharedFailure = new IllegalStateException("shared failure");
    Telemetry mockTelemetry = mock(Telemetry.class);
    doThrow(sharedFailure).when(mockTelemetry).close();
    AnalyticsCacheManager cacheManager =
        new AnalyticsCacheManager(TEST_GCS_FILESYSTEM_OPTIONS.getGcsCacheOptions());

    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () ->
                new GcsFileSystemImpl(
                    mockClient, TEST_GCS_FILESYSTEM_OPTIONS, mockTelemetry, cacheManager) {
                  @Override
                  Supplier<ExecutorService> initializeReadExecutionServiceSupplier() {
                    throw sharedFailure;
                  }
                });

    assertThat(thrown).isSameInstanceAs(sharedFailure);
    assertThat(thrown.getSuppressed()).isEmpty();
    verify(mockTelemetry).close();
  }

  @Test
  void listFileInfo_existingObject_returnsOnlyThatObject() throws IOException {
    GcsItemId itemId = listItemId("data/file.parquet");
    GcsItemInfo objectInfo = listObjectInfo("data/file.parquet");
    when(mockClient.getGcsItemInfo(itemId)).thenReturn(objectInfo);
    lenient()
        .when(mockClient.listObjectsPage(any(), any()))
        .thenReturn(listPage(List.of(listObjectInfo("data/file.parquet/child")), List.of()));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(itemId);

    assertThat(listed).hasSize(1);
    assertThat(listed.get(0).getItemInfo()).isSameInstanceAs(objectInfo);
    assertThat(listed.get(0).getUri().toString())
        .isEqualTo("gs://" + TEST_BUCKET + "/data/file.parquet");
  }

  @Test
  void listFileInfo_lazyExecution_existingObject_doesNotListDirectory() throws IOException {
    GcsFileSystemOptions lazyOptions =
        testOptionsBuilder().setMetadataLookupParallelEnabled(false).build();
    GcsItemId itemId = listItemId("data");
    when(mockClient.getGcsItemInfo(itemId)).thenReturn(listObjectInfo("data"));

    try (GcsFileSystemImpl lazyFs = new GcsFileSystemImpl(mockClient, lazyOptions)) {
      lazyFs.listFileInfo(itemId);
    }

    verify(mockClient, never()).listObjectsPage(any(), any());
    verify(mockClient, never()).getBucketProperties(any());
  }

  @Test
  void listFileInfo_parallelExecution_existingObject_interruptsBackgroundListing()
      throws Exception {
    GcsItemId itemId = listItemId("data");
    CountDownLatch listingStarted = new CountDownLatch(1);
    CountDownLatch listingInterrupted = new CountDownLatch(1);
    when(mockClient.listObjectsPage(eq(itemId.toDirectoryId()), any()))
        .thenAnswer(
            invocation -> {
              listingStarted.countDown();
              try {
                // Blocks until the listing is cancelled.
                new CountDownLatch(1).await();
              } catch (InterruptedException e) {
                listingInterrupted.countDown();
              }
              throw new InterruptedIOException("listing interrupted");
            });
    when(mockClient.getGcsItemInfo(itemId))
        .thenAnswer(
            invocation -> {
              assertThat(listingStarted.await(5, TimeUnit.SECONDS)).isTrue();
              return listObjectInfo("data");
            });

    gcsFileSystem.listFileInfo(itemId);

    assertThat(listingInterrupted.await(5, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void listFileInfo_lazyExecution_objectLookupAccessDenied_rethrowsWithoutListing()
      throws IOException {
    GcsFileSystemOptions lazyOptions =
        testOptionsBuilder().setMetadataLookupParallelEnabled(false).build();
    GcsItemId itemId = listItemId("data");
    AccessDeniedException denied = new AccessDeniedException("gs://" + TEST_BUCKET + "/data");
    when(mockClient.getGcsItemInfo(itemId)).thenThrow(denied);

    try (GcsFileSystemImpl lazyFs = new GcsFileSystemImpl(mockClient, lazyOptions)) {
      AccessDeniedException thrown =
          assertThrows(AccessDeniedException.class, () -> lazyFs.listFileInfo(itemId));

      assertThat(thrown).isSameInstanceAs(denied);
    }
    verify(mockClient, never()).listObjectsPage(any(), any());
  }

  @Test
  void listFileInfo_objectNotFound_listsDirectoryWithSameName() throws IOException {
    GcsItemId itemId = listItemId("data");
    GcsItemInfo child = listObjectInfo("data/part-0.parquet");
    when(mockClient.getGcsItemInfo(itemId))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemId));
    when(mockClient.listObjectsPage(itemId.toDirectoryId(), GcsListOptions.LIST_DIRECTORY))
        .thenReturn(listPage(List.of(child), List.of()));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(itemId);

    assertThat(listedItemInfos(listed)).containsExactly(child);
  }

  @Test
  void listFileInfo_lazyExecution_objectNotFound_listsDirectoryWithSameName() throws IOException {
    GcsFileSystemOptions lazyOptions =
        testOptionsBuilder().setMetadataLookupParallelEnabled(false).build();
    GcsItemId itemId = listItemId("data");
    GcsItemInfo child = listObjectInfo("data/part-0.parquet");
    when(mockClient.getGcsItemInfo(itemId))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemId));
    when(mockClient.listObjectsPage(itemId.toDirectoryId(), GcsListOptions.LIST_DIRECTORY))
        .thenReturn(listPage(List.of(child), List.of()));

    try (GcsFileSystemImpl lazyFs = new GcsFileSystemImpl(mockClient, lazyOptions)) {
      List<GcsFileInfo> listed = lazyFs.listFileInfo(itemId);

      assertThat(listedItemInfos(listed)).containsExactly(child);
    }
  }

  @Test
  void listFileInfo_directoryIdWithContentGeneration_ignoresGeneration() throws IOException {
    GcsItemId dirIdWithGeneration =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName("data/")
            .setContentGeneration(5L)
            .build();
    GcsItemInfo child = listObjectInfo("data/part-0.parquet");
    when(mockClient.listObjectsPage(listItemId("data/"), GcsListOptions.LIST_DIRECTORY))
        .thenReturn(listPage(List.of(child), List.of()));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(dirIdWithGeneration);

    assertThat(listedItemInfos(listed)).containsExactly(child);
  }

  @Test
  void listFileInfo_existingObjectWithContentGeneration_ignoresGeneration() throws IOException {
    GcsItemId itemIdWithGeneration =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName("data/file.txt")
            .setContentGeneration(5L)
            .build();
    GcsItemId itemIdWithoutGeneration = listItemId("data/file.txt");
    GcsItemInfo objectInfo = listObjectInfo("data/file.txt");
    when(mockClient.getGcsItemInfo(itemIdWithoutGeneration)).thenReturn(objectInfo);

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(itemIdWithGeneration);

    assertThat(listedItemInfos(listed)).containsExactly(objectInfo);
    verify(mockClient).getGcsItemInfo(itemIdWithoutGeneration);
  }

  @Test
  void listFileInfo_objectIdWithContentGeneration_objectNotFound_listsDirectoryWithoutGeneration()
      throws IOException {
    GcsItemId itemIdWithGeneration =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName("data")
            .setContentGeneration(5L)
            .build();
    GcsItemId itemIdWithoutGeneration = listItemId("data");
    GcsItemInfo child = listObjectInfo("data/part-0.parquet");
    when(mockClient.getGcsItemInfo(itemIdWithoutGeneration))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemIdWithoutGeneration));
    when(mockClient.listObjectsPage(listItemId("data/"), GcsListOptions.LIST_DIRECTORY))
        .thenReturn(listPage(List.of(child), List.of()));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(itemIdWithGeneration);

    assertThat(listedItemInfos(listed)).containsExactly(child);
    verify(mockClient).getGcsItemInfo(itemIdWithoutGeneration);
  }

  @Test
  void listFileInfo_missingObjectWithContentGeneration_omitsGenerationFromNotFoundMessage()
      throws IOException {
    GcsItemId itemIdWithGeneration =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName("missing")
            .setContentGeneration(5L)
            .build();
    GcsItemId itemIdWithoutGeneration = listItemId("missing");
    when(mockClient.getGcsItemInfo(itemIdWithoutGeneration))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemIdWithoutGeneration));
    when(mockClient.listObjectsPage(listItemId("missing/"), GcsListOptions.LIST_DIRECTORY))
        .thenReturn(listPage(List.of(), List.of()));

    FileNotFoundException thrown =
        assertThrows(
            FileNotFoundException.class, () -> gcsFileSystem.listFileInfo(itemIdWithGeneration));

    assertThat(thrown).hasMessageThat().contains("gs://" + TEST_BUCKET + "/missing");
    assertThat(thrown).hasMessageThat().doesNotContain("#5");
  }

  @Test
  void listFileInfo_parallelExecution_objectLookupThrowsError_cancelsBackgroundListing()
      throws Exception {
    GcsItemId itemId = listItemId("data");
    CountDownLatch listingStarted = new CountDownLatch(1);
    CountDownLatch listingInterrupted = new CountDownLatch(1);
    AssertionError lookupError = new AssertionError("object lookup error");
    when(mockClient.listObjectsPage(itemId.toDirectoryId(), GcsListOptions.LIST_DIRECTORY))
        .thenAnswer(
            invocation -> {
              listingStarted.countDown();
              try {
                new CountDownLatch(1).await();
              } catch (InterruptedException e) {
                listingInterrupted.countDown();
              }
              return listPage(List.of(), List.of());
            });
    when(mockClient.getGcsItemInfo(itemId))
        .thenAnswer(
            invocation -> {
              assertThat(listingStarted.await(5, TimeUnit.SECONDS)).isTrue();
              throw lookupError;
            });

    AssertionError thrown =
        assertThrows(AssertionError.class, () -> gcsFileSystem.listFileInfo(itemId));

    assertThat(thrown).isSameInstanceAs(lookupError);
    assertThat(listingInterrupted.await(5, TimeUnit.SECONDS)).isTrue();
  }

  @ParameterizedTest
  @ValueSource(strings = {"data", "data/"})
  void listFileInfo_callingThreadInterrupted_throwsInterruptedIOExceptionWithoutAnyRequest(
      String objectName) {
    GcsItemId itemId = listItemId(objectName);
    ExecutorService mockStatusExecutorService = mock(ExecutorService.class);
    GcsFileSystemImpl fileSystemWithMockExecutor =
        new GcsFileSystemImpl(mockClient, TEST_GCS_FILESYSTEM_OPTIONS) {
          @Override
          Supplier<ExecutorService> initializeStatusExecutionServiceSupplier() {
            return () -> mockStatusExecutorService;
          }
        };
    boolean callerInterruptStatus;
    Thread.currentThread().interrupt();

    InterruptedIOException e;
    try {
      e =
          assertThrows(
              InterruptedIOException.class, () -> fileSystemWithMockExecutor.listFileInfo(itemId));
    } finally {
      // Read and clear the flag so that it does not leak into other tests.
      callerInterruptStatus = Thread.interrupted();
    }

    assertThat(e)
        .hasMessageThat()
        .isEqualTo("Interrupted before listing gs://" + TEST_BUCKET + "/" + objectName);
    assertThat(callerInterruptStatus).isTrue();
    verifyNoInteractions(mockClient, mockStatusExecutorService);
  }

  private static Stream<Arguments> invalidListFileInfoArguments() {
    return Stream.of(
        Arguments.of(null, NullPointerException.class),
        Arguments.of(GcsItemId.ROOT, UnsupportedOperationException.class),
        Arguments.of(
            GcsItemId.builder().setBucketName("").setObjectName("data").build(),
            IllegalArgumentException.class));
  }

  @ParameterizedTest
  @MethodSource("invalidListFileInfoArguments")
  void listFileInfo_callingThreadInterruptedAndInvalidArgument_throwsArgumentException(
      GcsItemId invalidItemId, Class<? extends RuntimeException> expectedException) {
    ExecutorService mockStatusExecutorService = mock(ExecutorService.class);
    GcsFileSystemImpl fileSystemWithMockExecutor =
        new GcsFileSystemImpl(mockClient, TEST_GCS_FILESYSTEM_OPTIONS) {
          @Override
          Supplier<ExecutorService> initializeStatusExecutionServiceSupplier() {
            return () -> mockStatusExecutorService;
          }
        };
    boolean callerInterruptStatus;
    Thread.currentThread().interrupt();

    try {
      assertThrows(expectedException, () -> fileSystemWithMockExecutor.listFileInfo(invalidItemId));
    } finally {
      // Read and clear the flag so that it does not leak into other tests.
      callerInterruptStatus = Thread.interrupted();
    }

    assertThat(callerInterruptStatus).isTrue();
    verifyNoInteractions(mockClient, mockStatusExecutorService);
  }

  @Test
  void listFileInfo_parallelExecution_callerInterruptedWhileWaiting_interruptsBackgroundListing()
      throws Exception {
    GcsItemId itemId = listItemId("data");
    Thread callerThread = Thread.currentThread();
    CountDownLatch objectLookupDone = new CountDownLatch(1);
    CountDownLatch listingInterrupted = new CountDownLatch(1);
    when(mockClient.getGcsItemInfo(itemId))
        .thenAnswer(
            invocation -> {
              objectLookupDone.countDown();
              throw GcsExceptionUtil.createFileNotFoundException(itemId);
            });
    when(mockClient.listObjectsPage(itemId.toDirectoryId(), GcsListOptions.LIST_DIRECTORY))
        .thenAnswer(
            invocation -> {
              // Interrupts the caller once it has only the listing left to wait for.
              assertThat(objectLookupDone.await(5, TimeUnit.SECONDS)).isTrue();
              callerThread.interrupt();
              try {
                // Blocks until the listing is cancelled.
                new CountDownLatch(1).await();
              } catch (InterruptedException e) {
                listingInterrupted.countDown();
              }
              throw new InterruptedIOException("listing interrupted");
            });
    boolean callerInterruptStatus;

    try {
      assertThrows(InterruptedIOException.class, () -> gcsFileSystem.listFileInfo(itemId));
    } finally {
      // Read and clear the flag so that it does not leak into other tests.
      callerInterruptStatus = Thread.interrupted();
    }

    assertThat(callerInterruptStatus).isTrue();
    assertThat(listingInterrupted.await(5, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void listFileInfo_objectNotFoundAndListingAccessDenied_throwsAccessDeniedException()
      throws IOException {
    GcsItemId itemId = listItemId("data");
    AccessDeniedException denied = new AccessDeniedException("gs://" + TEST_BUCKET + "/data/");
    when(mockClient.getGcsItemInfo(itemId))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemId));
    when(mockClient.listObjectsPage(itemId.toDirectoryId(), GcsListOptions.LIST_DIRECTORY))
        .thenThrow(denied);

    AccessDeniedException thrown =
        assertThrows(AccessDeniedException.class, () -> gcsFileSystem.listFileInfo(itemId));

    assertThat(thrown).isSameInstanceAs(denied);
  }

  @Test
  void listFileInfo_directoryPath_listsOnCallingThreadWithoutObjectLookup() throws IOException {
    GcsItemId dirId = listItemId("data/");
    AtomicReference<Thread> listingThread = new AtomicReference<>();
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenAnswer(
            invocation -> {
              listingThread.set(Thread.currentThread());
              return listPage(List.of(listObjectInfo("data/part-0.parquet")), List.of());
            });

    gcsFileSystem.listFileInfo(dirId);

    assertThat(listingThread.get()).isSameInstanceAs(Thread.currentThread());
    verify(mockClient, never()).getGcsItemInfo(any());
  }

  @Test
  void listFileInfo_directoryWithObjectsAndPrefixes_returnsObjectsAndInferredDirectories()
      throws IOException {
    GcsItemId dirId = listItemId("data/");
    GcsItemInfo file = listObjectInfo("data/file.txt");
    GcsItemInfo childPlaceholder =
        GcsItemInfo.createPlaceholderDirectory(listItemId("data/placeholder/"));
    GcsItemId implicitDirId = listItemId("data/implicit/");
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(listPage(List.of(file, childPlaceholder), List.of(implicitDirId)));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(dirId);

    assertThat(listedItemInfos(listed))
        .containsExactly(
            file, childPlaceholder, GcsItemInfo.createInferredDirectory(implicitDirId));
  }

  @Test
  void listFileInfo_inferredDirectory_hasUriWithTrailingSlash() throws IOException {
    GcsItemId dirId = listItemId("data/");
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(listPage(List.of(), List.of(listItemId("data/implicit/"))));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(dirId);

    assertThat(listedUris(listed)).containsExactly("gs://" + TEST_BUCKET + "/data/implicit/");
  }

  @Test
  void listFileInfo_children_sortedByUriLengthThenLexicographically() throws IOException {
    GcsItemId dirId = listItemId("dir/");
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(
            listPage(
                List.of(
                    listObjectInfo("dir/aa"),
                    listObjectInfo("dir/aaa.txt"),
                    listObjectInfo("dir/b")),
                List.of(listItemId("dir/a/"))));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(dirId);

    assertThat(listedUris(listed))
        .containsExactly(
            "gs://" + TEST_BUCKET + "/dir/b",
            "gs://" + TEST_BUCKET + "/dir/a/",
            "gs://" + TEST_BUCKET + "/dir/aa",
            "gs://" + TEST_BUCKET + "/dir/aaa.txt")
        .inOrder();
  }

  @Test
  void listFileInfo_multiplePages_returnsChildrenOfEveryPage() throws IOException {
    GcsItemId dirId = listItemId("dir/");
    GcsItemInfo first = listObjectInfo("dir/a");
    GcsItemInfo second = listObjectInfo("dir/b");
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(List.of(first))
                .setNextPageToken("token-1")
                .build());
    when(mockClient.listObjectsPage(
            dirId, GcsListOptions.LIST_DIRECTORY.toBuilder().setPageToken("token-1").build()))
        .thenReturn(listPage(List.of(second), List.of()));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(dirId);

    assertThat(listedItemInfos(listed)).containsExactly(first, second).inOrder();
  }

  @Test
  void listFileInfo_parallelExecution_multiPageDirectory_fetchesLaterPagesOnCallingThread()
      throws IOException {
    GcsItemId itemId = listItemId("dir");
    GcsItemId dirId = itemId.toDirectoryId();
    GcsItemInfo first = listObjectInfo("dir/a");
    GcsItemInfo second = listObjectInfo("dir/b");
    AtomicReference<Thread> page1Thread = new AtomicReference<>();
    AtomicReference<Thread> page2Thread = new AtomicReference<>();
    when(mockClient.getGcsItemInfo(itemId))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemId));
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenAnswer(
            invocation -> {
              page1Thread.set(Thread.currentThread());
              return GcsListPage.<GcsItemInfo>builder()
                  .setItems(List.of(first))
                  .setNextPageToken("token-1")
                  .build();
            });
    when(mockClient.listObjectsPage(
            dirId, GcsListOptions.LIST_DIRECTORY.toBuilder().setPageToken("token-1").build()))
        .thenAnswer(
            invocation -> {
              page2Thread.set(Thread.currentThread());
              return listPage(List.of(second), List.of());
            });

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(itemId);

    assertThat(listedItemInfos(listed)).containsExactly(first, second).inOrder();
    assertThat(page1Thread.get()).isNotSameInstanceAs(Thread.currentThread());
    assertThat(page2Thread.get()).isSameInstanceAs(Thread.currentThread());
  }

  @Test
  void listFileInfo_parallelExecution_hnsEmptyFolder_checksFolderInfoOnCallingThread()
      throws IOException {
    GcsItemId itemId = listItemId("empty");
    GcsItemId dirId = itemId.toDirectoryId();
    AtomicReference<Thread> page1Thread = new AtomicReference<>();
    AtomicReference<Thread> folderLookupThread = new AtomicReference<>();
    when(mockClient.getBucketProperties(TEST_BUCKET))
        .thenReturn(BucketProperties.create(/* isHierarchicalNamespaceEnabled= */ true, false));
    when(mockClient.getGcsItemInfo(itemId))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemId));
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY_HNS))
        .thenAnswer(
            invocation -> {
              page1Thread.set(Thread.currentThread());
              return listPage(List.of(), List.of());
            });
    when(mockClient.getFolderInfo(itemId))
        .thenAnswer(
            invocation -> {
              folderLookupThread.set(Thread.currentThread());
              return GcsItemInfo.builder()
                  .setItemId(dirId)
                  .setItemType(GcsItemInfo.ItemType.NATIVE_FOLDER)
                  .build();
            });

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(itemId);

    assertThat(listed).isEmpty();
    assertThat(page1Thread.get()).isNotSameInstanceAs(Thread.currentThread());
    assertThat(folderLookupThread.get()).isSameInstanceAs(Thread.currentThread());
  }

  @Test
  void listFileInfo_parallelExecution_existingObject_neverFetchesSecondDirectoryPage()
      throws Exception {
    GcsItemId itemId = listItemId("name");
    GcsItemId dirId = itemId.toDirectoryId();
    GcsItemInfo objectInfo = listObjectInfo("name");
    CountDownLatch firstPageDone = new CountDownLatch(1);
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenAnswer(
            invocation -> {
              firstPageDone.countDown();
              return GcsListPage.<GcsItemInfo>builder()
                  .setItems(List.of(listObjectInfo("name/child")))
                  .setNextPageToken("token-1")
                  .build();
            });
    when(mockClient.getGcsItemInfo(itemId))
        .thenAnswer(
            invocation -> {
              assertThat(firstPageDone.await(5, TimeUnit.SECONDS)).isTrue();
              return objectInfo;
            });

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(itemId);

    assertThat(listedItemInfos(listed)).containsExactly(objectInfo);
    verify(mockClient, never())
        .listObjectsPage(
            dirId, GcsListOptions.LIST_DIRECTORY.toBuilder().setPageToken("token-1").build());
  }

  @Test
  void listFileInfo_emptyDirectoryWithPlaceholder_returnsEmptyList() throws IOException {
    GcsItemId dirId = listItemId("empty/");
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setPrefixObject(GcsItemInfo.createPlaceholderDirectory(dirId))
                .build());

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(dirId);

    assertThat(listed).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(strings = {"missing", "missing/"})
  void listFileInfo_neitherObjectNorDirectoryExists_throwsFileNotFoundExceptionNamingPath(
      String objectName) throws IOException {
    GcsItemId itemId = listItemId(objectName);
    lenient()
        .when(mockClient.getGcsItemInfo(itemId))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemId));
    when(mockClient.listObjectsPage(itemId.toDirectoryId(), GcsListOptions.LIST_DIRECTORY))
        .thenReturn(listPage(List.of(), List.of()));

    FileNotFoundException e =
        assertThrows(FileNotFoundException.class, () -> gcsFileSystem.listFileInfo(itemId));

    assertThat(e)
        .hasMessageThat()
        .isEqualTo(
            "Location does not exist or generation not found: gs://"
                + TEST_BUCKET
                + "/"
                + objectName);
  }

  @Test
  void listFileInfo_bucket_listsTopLevelWithoutObjectLookup() throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    GcsItemInfo file = listObjectInfo("file.txt");
    when(mockClient.listObjectsPage(bucketId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(listPage(List.of(file), List.of(listItemId("dir/"))));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(bucketId);

    assertThat(listedUris(listed))
        .containsExactly("gs://" + TEST_BUCKET + "/dir/", "gs://" + TEST_BUCKET + "/file.txt")
        .inOrder();
    verify(mockClient, never()).getGcsItemInfo(any());
  }

  @Test
  void listFileInfo_emptyBucket_returnsEmptyList() throws IOException {
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    when(mockClient.listObjectsPage(bucketId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(listPage(List.of(), List.of()));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(bucketId);

    assertThat(listed).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(strings = {"gs://missing-bucket", "gs://missing-bucket/dir/"})
  void listFileInfo_missingBucket_directoryPath_throwsBucketNotFoundFromBucketLookup(
      String directoryPath) throws IOException {
    FileNotFoundException bucketNotFound =
        GcsExceptionUtil.createBucketNotFoundException("missing-bucket");
    when(mockClient.getBucketProperties("missing-bucket")).thenThrow(bucketNotFound);

    FileNotFoundException thrown =
        assertThrows(
            FileNotFoundException.class,
            () -> gcsFileSystem.listFileInfo(URI.create(directoryPath)));

    assertThat(thrown).isSameInstanceAs(bucketNotFound);
    verify(mockClient, never()).listObjectsPage(any(), any());
    verify(mockClient, never()).getGcsItemInfo(any());
  }

  @Test
  void listFileInfo_missingBucket_objectPath_throwsBucketNotFoundFromBucketLookup()
      throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("missing-bucket").setObjectName("dir").build();
    FileNotFoundException bucketNotFound =
        GcsExceptionUtil.createBucketNotFoundException("missing-bucket");
    when(mockClient.getGcsItemInfo(itemId))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemId));
    when(mockClient.getBucketProperties("missing-bucket")).thenThrow(bucketNotFound);

    FileNotFoundException thrown =
        assertThrows(
            FileNotFoundException.class,
            () -> gcsFileSystem.listFileInfo(URI.create("gs://missing-bucket/dir")));

    assertThat(thrown).isSameInstanceAs(bucketNotFound);
    verify(mockClient, never()).listObjectsPage(any(), any());
  }

  @ParameterizedTest
  @ValueSource(strings = {"gs://missing-bucket", "gs://missing-bucket/dir/"})
  void listFileInfo_missingBucketAndHnsApiDisabled_directoryPath_throwsBucketNotFoundFromListing(
      String directoryPath) throws IOException {
    GcsFileSystemOptions options = testOptionsBuilder().setHnsApiEnabled(false).build();
    FileNotFoundException bucketNotFound =
        GcsExceptionUtil.createBucketNotFoundException("missing-bucket");
    when(mockClient.listObjectsPage(any(), eq(GcsListOptions.LIST_DIRECTORY)))
        .thenThrow(bucketNotFound);

    try (GcsFileSystemImpl customFs = new GcsFileSystemImpl(mockClient, options)) {
      FileNotFoundException thrown =
          assertThrows(
              FileNotFoundException.class, () -> customFs.listFileInfo(URI.create(directoryPath)));

      assertThat(thrown).isSameInstanceAs(bucketNotFound);
    }
    verify(mockClient, never()).getBucketProperties(any());
    verify(mockClient, never()).getGcsItemInfo(any());
  }

  @Test
  void listFileInfo_missingBucketAndHnsApiDisabled_objectPath_throwsBucketNotFoundFromListing()
      throws IOException {
    GcsFileSystemOptions options = testOptionsBuilder().setHnsApiEnabled(false).build();
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("missing-bucket").setObjectName("dir").build();
    FileNotFoundException bucketNotFound =
        GcsExceptionUtil.createBucketNotFoundException("missing-bucket");
    when(mockClient.getGcsItemInfo(itemId))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemId));
    when(mockClient.listObjectsPage(itemId.toDirectoryId(), GcsListOptions.LIST_DIRECTORY))
        .thenThrow(bucketNotFound);

    try (GcsFileSystemImpl customFs = new GcsFileSystemImpl(mockClient, options)) {
      FileNotFoundException thrown =
          assertThrows(
              FileNotFoundException.class,
              () -> customFs.listFileInfo(URI.create("gs://missing-bucket/dir")));

      assertThat(thrown).isSameInstanceAs(bucketNotFound);
    }
    verify(mockClient, never()).getBucketProperties(any());
  }

  @Test
  void listFileInfo_hnsBucket_listsFoldersAsPrefixes() throws IOException {
    GcsItemId folderId = listItemId("folder/");
    GcsItemInfo file = listObjectInfo("folder/file.txt");
    GcsItemId childFolderId = listItemId("folder/child/");
    when(mockClient.getBucketProperties(TEST_BUCKET))
        .thenReturn(BucketProperties.create(true, false));
    when(mockClient.listObjectsPage(folderId, GcsListOptions.LIST_DIRECTORY_HNS))
        .thenReturn(listPage(List.of(file), List.of(childFolderId)));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(folderId);

    assertThat(listedItemInfos(listed))
        .containsExactly(file, GcsItemInfo.createInferredDirectory(childFolderId));
  }

  @ParameterizedTest
  @ValueSource(strings = {"folder", "folder/"})
  void listFileInfo_hnsEmptyFolder_returnsEmptyList(String objectName) throws IOException {
    GcsItemId itemId = listItemId(objectName);
    when(mockClient.getBucketProperties(TEST_BUCKET))
        .thenReturn(BucketProperties.create(true, false));
    lenient()
        .when(mockClient.getGcsItemInfo(itemId))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(itemId));
    when(mockClient.listObjectsPage(itemId.toDirectoryId(), GcsListOptions.LIST_DIRECTORY_HNS))
        .thenReturn(listPage(List.of(), List.of()));
    when(mockClient.getFolderInfo(itemId))
        .thenReturn(GcsItemInfo.createFolder(itemId.toDirectoryId(), 1L, 1L, 1L));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(itemId);

    assertThat(listed).isEmpty();
  }

  @Test
  void listFileInfo_hnsMissingFolder_throwsFileNotFoundException() throws IOException {
    GcsItemId folderId = listItemId("missing/");
    FileNotFoundException notFound = GcsExceptionUtil.createFileNotFoundException(folderId);
    when(mockClient.getBucketProperties(TEST_BUCKET))
        .thenReturn(BucketProperties.create(true, false));
    when(mockClient.listObjectsPage(folderId, GcsListOptions.LIST_DIRECTORY_HNS))
        .thenReturn(listPage(List.of(), List.of()));
    when(mockClient.getFolderInfo(folderId)).thenThrow(notFound);

    FileNotFoundException thrown =
        assertThrows(FileNotFoundException.class, () -> gcsFileSystem.listFileInfo(folderId));

    assertThat(thrown).isSameInstanceAs(notFound);
  }

  @Test
  void listFileInfo_hnsApiDisabled_listsWithoutBucketLookup() throws IOException {
    GcsFileSystemOptions options = testOptionsBuilder().setHnsApiEnabled(false).build();
    GcsItemId dirId = listItemId("data/");
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(listPage(List.of(listObjectInfo("data/file.txt")), List.of()));

    try (GcsFileSystemImpl customFs = new GcsFileSystemImpl(mockClient, options)) {
      customFs.listFileInfo(dirId);
    }

    verify(mockClient, never()).getBucketProperties(any());
  }

  @Test
  void listFileInfo_parallelExecution_objectLookupAccessDenied_interruptsBackgroundListing()
      throws Exception {
    GcsItemId itemId = listItemId("data");
    CountDownLatch listingStarted = new CountDownLatch(1);
    CountDownLatch listingInterrupted = new CountDownLatch(1);
    when(mockClient.listObjectsPage(eq(itemId.toDirectoryId()), any()))
        .thenAnswer(
            invocation -> {
              listingStarted.countDown();
              try {
                // Blocks until the listing is cancelled.
                new CountDownLatch(1).await();
              } catch (InterruptedException e) {
                listingInterrupted.countDown();
              }
              throw new InterruptedIOException("listing interrupted");
            });
    when(mockClient.getGcsItemInfo(itemId))
        .thenAnswer(
            invocation -> {
              assertThat(listingStarted.await(5, TimeUnit.SECONDS)).isTrue();
              throw new AccessDeniedException("gs://" + TEST_BUCKET + "/data");
            });

    assertThrows(AccessDeniedException.class, () -> gcsFileSystem.listFileInfo(itemId));

    assertThat(listingInterrupted.await(5, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void listFileInfo_parallelExecution_objectExistsAndListingFails_returnsObject()
      throws IOException {
    GcsItemId itemId = listItemId("data");
    GcsItemInfo objectInfo = listObjectInfo("data");
    CountDownLatch listingFailed = new CountDownLatch(1);
    when(mockClient.listObjectsPage(eq(itemId.toDirectoryId()), any()))
        .thenAnswer(
            invocation -> {
              listingFailed.countDown();
              throw new AccessDeniedException("gs://" + TEST_BUCKET + "/data/");
            });
    when(mockClient.getGcsItemInfo(itemId))
        .thenAnswer(
            invocation -> {
              assertThat(listingFailed.await(5, TimeUnit.SECONDS)).isTrue();
              return objectInfo;
            });

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(itemId);

    assertThat(listedItemInfos(listed)).containsExactly(objectInfo);
  }

  @Test
  void listFileInfo_hnsApiDisabledAndNothingListed_throwsFileNotFoundWithoutFolderLookup()
      throws IOException {
    GcsFileSystemOptions options = testOptionsBuilder().setHnsApiEnabled(false).build();
    GcsItemId folderId = listItemId("empty-folder/");
    when(mockClient.listObjectsPage(folderId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(listPage(List.of(), List.of()));

    try (GcsFileSystemImpl customFs = new GcsFileSystemImpl(mockClient, options)) {
      assertThrows(FileNotFoundException.class, () -> customFs.listFileInfo(folderId));
    }

    verify(mockClient, never()).getFolderInfo(any());
  }

  @Test
  void listFileInfo_hnsFolderLookupAccessDenied_throwsAccessDeniedException() throws IOException {
    GcsItemId folderId = listItemId("folder/");
    AccessDeniedException denied = new AccessDeniedException("gs://" + TEST_BUCKET + "/folder/");
    when(mockClient.getBucketProperties(TEST_BUCKET))
        .thenReturn(BucketProperties.create(true, false));
    when(mockClient.listObjectsPage(folderId, GcsListOptions.LIST_DIRECTORY_HNS))
        .thenReturn(listPage(List.of(), List.of()));
    when(mockClient.getFolderInfo(folderId)).thenThrow(denied);

    AccessDeniedException thrown =
        assertThrows(AccessDeniedException.class, () -> gcsFileSystem.listFileInfo(folderId));

    assertThat(thrown).isSameInstanceAs(denied);
  }

  @Test
  void listFileInfo_directoryChildNamesWithSpace_returnPercentEncodedUris() throws IOException {
    GcsItemId dirId = listItemId("data/");
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(
            listPage(
                List.of(listObjectInfo("data/my report.txt")),
                List.of(listItemId("data/my dir/"))));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(dirId);

    assertThat(listedUris(listed))
        .containsExactly(
            "gs://" + TEST_BUCKET + "/data/my%20dir/",
            "gs://" + TEST_BUCKET + "/data/my%20report.txt")
        .inOrder();
  }

  @Test
  void listFileInfo_existingObjectNameWithSpace_returnsPercentEncodedUri() throws IOException {
    GcsItemId itemId = listItemId("data/my report.txt");
    when(mockClient.getGcsItemInfo(itemId)).thenReturn(listObjectInfo("data/my report.txt"));
    lenient()
        .when(mockClient.listObjectsPage(any(), any()))
        .thenReturn(listPage(List.of(), List.of()));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(itemId);

    assertThat(listedUris(listed)).containsExactly("gs://" + TEST_BUCKET + "/data/my%20report.txt");
  }

  @ParameterizedTest
  @CsvSource({
    "data/a%20b.txt,data/a%2520b.txt",
    "data/a#b.txt,data/a%23b.txt",
    "data/a?b.txt,data/a%3Fb.txt"
  })
  void listFileInfo_listedNameWithUriSyntaxCharacters_returnsPercentEncodedUri(
      String objectName, String encodedObjectName) throws IOException {
    GcsItemId dirId = listItemId("data/");
    GcsItemInfo child = listObjectInfo(objectName);
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(listPage(List.of(child), List.of()));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(dirId);

    assertThat(listedItemInfos(listed)).containsExactly(child);
    assertThat(listedUris(listed)).containsExactly("gs://" + TEST_BUCKET + "/" + encodedObjectName);
    assertThat(listed.get(0).getUri().getPath()).isEqualTo("/" + objectName);
  }

  @Test
  void listFileInfo_childNamesNeedingEncoding_sortedByEncodedUriString() throws IOException {
    GcsItemId dirId = listItemId("dir/");
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(
            listPage(List.of(listObjectInfo("dir/a b"), listObjectInfo("dir/abcd")), List.of()));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(dirId);

    assertThat(listedUris(listed))
        .containsExactly("gs://" + TEST_BUCKET + "/dir/abcd", "gs://" + TEST_BUCKET + "/dir/a%20b")
        .inOrder();
  }

  @Test
  void listFileInfo_listingAccessDenied_throwsAccessDeniedException() throws IOException {
    GcsItemId dirId = listItemId("data/");
    AccessDeniedException denied = new AccessDeniedException("gs://" + TEST_BUCKET + "/data/");
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY)).thenThrow(denied);

    AccessDeniedException thrown =
        assertThrows(AccessDeniedException.class, () -> gcsFileSystem.listFileInfo(dirId));

    assertThat(thrown).isSameInstanceAs(denied);
  }

  @Test
  void listFileInfo_directoryResult_isUnmodifiable() throws IOException {
    GcsItemId dirId = listItemId("data/");
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(listPage(List.of(listObjectInfo("data/file.txt")), List.of()));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(dirId);

    assertThrows(UnsupportedOperationException.class, listed::clear);
  }

  @Test
  void listFileInfo_objectResult_isUnmodifiable() throws IOException {
    GcsItemId itemId = listItemId("data");
    when(mockClient.getGcsItemInfo(itemId)).thenReturn(listObjectInfo("data"));
    lenient()
        .when(mockClient.listObjectsPage(any(), any()))
        .thenReturn(listPage(List.of(), List.of()));

    List<GcsFileInfo> listed = gcsFileSystem.listFileInfo(itemId);

    assertThrows(UnsupportedOperationException.class, listed::clear);
  }

  @Test
  void listFileInfo_rootItemId_throwsUnsupportedOperationException() {
    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class, () -> gcsFileSystem.listFileInfo(GcsItemId.ROOT));

    assertThat(e).hasMessageThat().contains("root");
    verifyNoInteractions(mockClient);
  }

  @Test
  void listFileInfo_rootUri_throwsUnsupportedOperationException() {
    assertThrows(
        UnsupportedOperationException.class,
        () -> gcsFileSystem.listFileInfo(GcsFileInfo.GCS_ROOT_URI));

    verifyNoInteractions(mockClient);
  }

  @ParameterizedTest
  @ValueSource(strings = {"dir/subdir", "dir/subdir/"})
  void listFileInfo_emptyBucketNameWithObjectName_throwsIllegalArgumentException(
      String objectName) {
    GcsItemId emptyBucketId =
        GcsItemId.builder().setBucketName("").setObjectName(objectName).build();

    assertThrows(IllegalArgumentException.class, () -> gcsFileSystem.listFileInfo(emptyBucketId));

    verifyNoInteractions(mockClient);
  }

  @Test
  void listFileInfo_uri_listsThePathItNames() throws IOException {
    GcsItemId dirId = listItemId("data/");
    GcsItemInfo file = listObjectInfo("data/file.txt");
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(listPage(List.of(file), List.of()));

    List<GcsFileInfo> listed =
        gcsFileSystem.listFileInfo(URI.create("gs://" + TEST_BUCKET + "/data/"));

    assertThat(listedItemInfos(listed)).containsExactly(file);
  }

  @Test
  void listFileInfo_percentEncodedUri_listsDirectoryWithDecodedName() throws IOException {
    GcsItemId dirId = listItemId("my data/");
    when(mockClient.listObjectsPage(dirId, GcsListOptions.LIST_DIRECTORY))
        .thenReturn(listPage(List.of(listObjectInfo("my data/file.txt")), List.of()));

    List<GcsFileInfo> listed =
        gcsFileSystem.listFileInfo(URI.create("gs://" + TEST_BUCKET + "/my%20data/"));

    assertThat(listedUris(listed)).containsExactly("gs://" + TEST_BUCKET + "/my%20data/file.txt");
  }

  @ParameterizedTest
  @ValueSource(strings = {"/dir/a?b", "/dir/a#b"})
  void listFileInfo_uriWithQueryOrFragment_throwsIllegalArgumentException(String path) {
    URI uri = URI.create("gs://" + TEST_BUCKET + path);

    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> gcsFileSystem.listFileInfo(uri));

    assertThat(e).hasMessageThat().contains("percent-encode '?' as %3F and '#' as %23");
    verifyNoInteractions(mockClient);
  }

  @Test
  void listFileInfo_invalidUri_throwsIllegalArgumentException() {
    assertThrows(
        IllegalArgumentException.class,
        () -> gcsFileSystem.listFileInfo(URI.create("gs://" + TEST_BUCKET + "/dir//subdir")));

    verifyNoInteractions(mockClient);
  }

  @Test
  void listFileInfo_nullItemId_throwsNullPointerException() {
    assertThrows(NullPointerException.class, () -> gcsFileSystem.listFileInfo((GcsItemId) null));
  }

  private static GcsItemId listItemId(String objectName) {
    return GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(objectName).build();
  }

  private static GcsItemInfo listObjectInfo(String objectName) {
    return GcsItemInfo.builder()
        .setItemId(listItemId(objectName))
        .setSize(100L)
        .setContentGeneration(1L)
        .build();
  }

  private static GcsListPage<GcsItemInfo> listPage(
      List<GcsItemInfo> items, List<GcsItemId> prefixes) {
    return GcsListPage.<GcsItemInfo>builder().setItems(items).setPrefixes(prefixes).build();
  }

  private static List<GcsItemInfo> listedItemInfos(List<GcsFileInfo> fileInfos) {
    return fileInfos.stream().map(GcsFileInfo::getItemInfo).collect(Collectors.toList());
  }

  private static List<String> listedUris(List<GcsFileInfo> fileInfos) {
    return fileInfos.stream()
        .map(fileInfo -> fileInfo.getUri().toString())
        .collect(Collectors.toList());
  }

  @Test
  void create_withValidArguments_delegatesToClient() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    GcsWriteOptions writeOptions = GcsWriteOptions.builder().build();
    WritableByteChannel mockChannel = mock(WritableByteChannel.class);
    when(mockClient.createWriteChannel(eq(itemId), eq(writeOptions))).thenReturn(mockChannel);

    WritableByteChannel resultChannel = gcsFileSystem.create(itemId, writeOptions);

    verify(mockClient).createWriteChannel(itemId, writeOptions);
    assertThat(resultChannel).isSameInstanceAs(mockChannel);
  }

  @Test
  void create_nullItemId_throwsNullPointerException() {
    GcsWriteOptions writeOptions = GcsWriteOptions.builder().build();

    NullPointerException e =
        assertThrows(
            NullPointerException.class, () -> gcsFileSystem.create((GcsItemId) null, writeOptions));

    assertThat(e).hasMessageThat().contains("itemId should not be null");
  }

  private static Stream<GcsItemId> nonObjectItemIds() {
    return Stream.of(
        GcsItemId.ROOT,
        GcsItemId.builder().setBucketName(TEST_BUCKET).build(),
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("").build(),
        GcsItemId.builder().setBucketName("").setObjectName(TEST_OBJECT).build());
  }

  @ParameterizedTest
  @MethodSource("nonObjectItemIds")
  void create_nonObjectItemId_throwsIllegalArgumentException(GcsItemId itemId) {
    GcsWriteOptions writeOptions = GcsWriteOptions.builder().build();

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> gcsFileSystem.create(itemId, writeOptions));

    assertThat(e).hasMessageThat().contains("Expected GCS object to be provided");
    verifyNoInteractions(mockClient);
  }

  @Test
  void create_nullWriteOptions_delegatesToClientWithNullOptions() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    WritableByteChannel mockChannel = mock(WritableByteChannel.class);
    when(mockClient.createWriteChannel(eq(itemId), eq(null))).thenReturn(mockChannel);

    WritableByteChannel resultChannel = gcsFileSystem.create(itemId, null);

    verify(mockClient).createWriteChannel(itemId, null);
    assertThat(resultChannel).isSameInstanceAs(mockChannel);
  }

  @Test
  void resolveStrategy_hnsFlagEnabledAndHnsBucket_returnsHnsStrategy() throws IOException {
    GcsFileSystemOptions options = testOptionsBuilder().setHnsApiEnabled(true).build();
    when(mockClient.getBucketProperties(TEST_BUCKET))
        .thenReturn(BucketProperties.create(true, false));

    try (GcsFileSystemImpl gcsFileSystem = new GcsFileSystemImpl(mockClient, options)) {
      NamespaceStrategy strategy = gcsFileSystem.resolveStrategy(TEST_BUCKET);

      assertThat(strategy).isInstanceOf(HierarchicalNamespaceStrategyImpl.class);
    }
  }

  @Test
  void resolveStrategy_hnsFlagDisabled_returnsFlatStrategy() throws IOException {
    GcsFileSystemOptions options = testOptionsBuilder().setHnsApiEnabled(false).build();

    try (GcsFileSystemImpl gcsFileSystem = new GcsFileSystemImpl(mockClient, options)) {
      NamespaceStrategy strategy = gcsFileSystem.resolveStrategy(TEST_BUCKET);

      assertThat(strategy).isInstanceOf(FlatNamespaceStrategyImpl.class);
      verify(mockClient, never()).getBucketProperties(anyString());
    }
  }

  @Test
  void resolveStrategy_hnsFlagEnabledAndFlatBucket_returnsFlatStrategy() throws IOException {
    GcsFileSystemOptions options = testOptionsBuilder().setHnsApiEnabled(true).build();
    when(mockClient.getBucketProperties(TEST_BUCKET))
        .thenReturn(BucketProperties.create(false, false));

    try (GcsFileSystemImpl gcsFileSystem = new GcsFileSystemImpl(mockClient, options)) {
      NamespaceStrategy strategy = gcsFileSystem.resolveStrategy(TEST_BUCKET);

      assertThat(strategy).isInstanceOf(FlatNamespaceStrategyImpl.class);
    }
  }

  @Test
  void resolveStrategy_getBucketPropertiesThrowsIoException_throwsIOException() throws IOException {
    GcsFileSystemOptions options = testOptionsBuilder().setHnsApiEnabled(true).build();
    when(mockClient.getBucketProperties(TEST_BUCKET)).thenThrow(new IOException("test exception"));

    try (GcsFileSystemImpl gcsFileSystem = new GcsFileSystemImpl(mockClient, options)) {
      IOException exception =
          assertThrows(IOException.class, () -> gcsFileSystem.resolveStrategy(TEST_BUCKET));

      assertThat(exception).hasMessageThat().isEqualTo("test exception");
    }
  }

  @Test
  void getDirs_returnsCorrectSubdirectories() {
    assertThat(GcsFileSystemImpl.getDirs("a/b/c/")).containsExactly("a", "a/b", "a/b/c").inOrder();
    assertThat(GcsFileSystemImpl.getDirs("a/b/c")).containsExactly("a", "a/b").inOrder();
    assertThat(GcsFileSystemImpl.getDirs("/a/b/")).containsExactly("/a", "/a/b").inOrder();
    assertThat(GcsFileSystemImpl.getDirs("dir/")).containsExactly("dir");
    assertThat(GcsFileSystemImpl.getDirs("dir")).isEmpty();
    assertThat(GcsFileSystemImpl.getDirs("")).isEmpty();
    assertThat(GcsFileSystemImpl.getDirs(null)).isEmpty();
  }

  @Test
  void checkNoFilesConflictingWithDirs_noConflictingFiles_succeeds() throws IOException {
    GcsItemId dirId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_SUBDIR).build();
    when(mockClient.getGcsItemInfo(any())).thenThrow(new FileNotFoundException("Not found"));

    assertDoesNotThrow(
        () -> ((GcsFileSystemImpl) gcsFileSystem).checkNoFilesConflictingWithDirs(dirId));
  }

  @Test
  void checkNoFilesConflictingWithDirs_withConflictingFile_throwsFileAlreadyExistsException()
      throws IOException {
    GcsItemId dirId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_SUBDIR).build();
    GcsItemId conflictingFileId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir").build();
    GcsItemInfo mockFileInfo =
        GcsItemInfo.builder()
            .setItemId(conflictingFileId)
            .setSize(100L)
            .setContentGeneration(1L)
            .build();
    when(mockClient.getGcsItemInfo(conflictingFileId)).thenReturn(mockFileInfo);

    FileAlreadyExistsException e =
        assertThrows(
            FileAlreadyExistsException.class,
            () -> ((GcsFileSystemImpl) gcsFileSystem).checkNoFilesConflictingWithDirs(dirId));
    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/" + TEST_SUBDIR);
    assertThat(e.getOtherFile()).isEqualTo("gs://" + TEST_BUCKET + "/dir");
    assertThat(e.getReason()).isEqualTo("Cannot create directory because of existing file");
  }

  @Test
  void checkNoFilesConflictingWithDirs_withConflictingNestedFile_throwsFileAlreadyExistsException()
      throws IOException {
    GcsItemId dirId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_SUBDIR).build();
    GcsItemId parentFileId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir").build();
    GcsItemId conflictingFileId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/subdir").build();
    GcsItemInfo mockFileInfo =
        GcsItemInfo.builder()
            .setItemId(conflictingFileId)
            .setSize(100L)
            .setContentGeneration(1L)
            .build();
    when(mockClient.getGcsItemInfo(parentFileId)).thenThrow(new FileNotFoundException("Not found"));
    when(mockClient.getGcsItemInfo(conflictingFileId)).thenReturn(mockFileInfo);

    FileAlreadyExistsException e =
        assertThrows(
            FileAlreadyExistsException.class,
            () -> ((GcsFileSystemImpl) gcsFileSystem).checkNoFilesConflictingWithDirs(dirId));
    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/" + TEST_SUBDIR);
    assertThat(e.getOtherFile()).isEqualTo("gs://" + TEST_BUCKET + "/dir/subdir");
    assertThat(e.getReason()).isEqualTo("Cannot create directory because of existing file");
  }

  @Test
  void checkNoFilesConflictingWithDirs_ioExceptionOtherThanFileNotFound_rethrowsIOException()
      throws IOException {
    GcsItemId dirId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_SUBDIR).build();
    when(mockClient.getGcsItemInfo(any())).thenThrow(new IOException("Server Error"));

    assertThrows(
        IOException.class,
        () -> ((GcsFileSystemImpl) gcsFileSystem).checkNoFilesConflictingWithDirs(dirId));
  }

  @Test
  void checkNoFilesConflictingWithDirs_accessDeniedParent_skipsItAndChecksRemainingPaths()
      throws IOException {
    GcsItemId dirId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_SUBDIR).build();
    GcsItemId parentFileId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir").build();
    GcsItemId nestedFileId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/subdir").build();
    when(mockClient.getGcsItemInfo(parentFileId))
        .thenThrow(new AccessDeniedException("gs://" + TEST_BUCKET + "/dir"));
    when(mockClient.getGcsItemInfo(nestedFileId)).thenThrow(new FileNotFoundException("Not found"));

    assertDoesNotThrow(
        () -> ((GcsFileSystemImpl) gcsFileSystem).checkNoFilesConflictingWithDirs(dirId));
    verify(mockClient).getGcsItemInfo(nestedFileId);
  }

  @Test
  void checkNoFilesConflictingWithDirs_accessDeniedParentThenConflictingFile_throws()
      throws IOException {
    GcsItemId dirId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_SUBDIR).build();
    GcsItemId parentFileId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir").build();
    GcsItemId conflictingFileId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/subdir").build();
    GcsItemInfo conflictingFileInfo =
        GcsItemInfo.builder()
            .setItemId(conflictingFileId)
            .setSize(100L)
            .setContentGeneration(1L)
            .build();
    when(mockClient.getGcsItemInfo(parentFileId))
        .thenThrow(new AccessDeniedException("gs://" + TEST_BUCKET + "/dir"));
    when(mockClient.getGcsItemInfo(conflictingFileId)).thenReturn(conflictingFileInfo);

    FileAlreadyExistsException e =
        assertThrows(
            FileAlreadyExistsException.class,
            () -> ((GcsFileSystemImpl) gcsFileSystem).checkNoFilesConflictingWithDirs(dirId));
    assertThat(e.getOtherFile()).isEqualTo("gs://" + TEST_BUCKET + "/dir/subdir");
  }

  @Test
  void mkdirs_conflictCheckAccessDeniedForAllPaths_createsDirectory() throws IOException {
    URI dirUri = URI.create("gs://" + TEST_BUCKET + "/" + TEST_SUBDIR);
    when(mockClient.getGcsItemInfo(any())).thenThrow(new AccessDeniedException("Access denied"));
    when(mockClient.getBucketProperties(TEST_BUCKET))
        .thenReturn(BucketProperties.create(false, false));

    gcsFileSystem.mkdirs(dirUri);

    verify(mockClient)
        .createEmptyObject(
            GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_SUBDIR).build());
  }

  @Test
  void mkdirs_rootUri_returnsImmediatelyWithoutAction() throws IOException {
    gcsFileSystem.mkdirs(URI.create("gs:/"));

    verifyNoInteractions(mockClient);
  }

  @Test
  void mkdirs_tripleSlashRootUri_throwsIllegalArgumentException() {
    assertThrows(IllegalArgumentException.class, () -> gcsFileSystem.mkdirs(URI.create("gs:///")));
  }

  @Test
  void mkdirs_rootItemId_returnsImmediatelyWithoutAction() throws IOException {
    GcsItemId rootItemId = GcsItemId.ROOT;

    gcsFileSystem.mkdirs(rootItemId);

    verifyNoInteractions(mockClient);
  }

  @Test
  void mkdirs_bucketUri_callsCreateBucket() throws IOException {
    URI bucketUri = URI.create("gs://test-bucket");

    gcsFileSystem.mkdirs(bucketUri);

    verify(mockClient).createBucket("test-bucket");
  }

  @Test
  void mkdirs_bucketUriWithTrailingSlash_callsCreateBucket() throws IOException {
    URI bucketUri = URI.create("gs://test-bucket/");

    gcsFileSystem.mkdirs(bucketUri);

    verify(mockClient).createBucket("test-bucket");
    verify(mockClient, never()).createEmptyObject(any());
    verify(mockClient, never()).createFolder(any(), anyBoolean());
  }

  @Test
  void mkdirs_bucketUri_bucketAlreadyExists_ignoresError() throws IOException {
    URI bucketUri = URI.create("gs://test-bucket");
    doThrow(new FileAlreadyExistsException("test-bucket"))
        .when(mockClient)
        .createBucket("test-bucket");

    assertDoesNotThrow(() -> gcsFileSystem.mkdirs(bucketUri));
  }

  @Test
  void mkdirs_flatBucket_withoutTrailingSlash_createsEmptyObject() throws IOException {
    URI dirUri = URI.create("gs://" + TEST_BUCKET + "/dir/subdir");
    when(mockClient.getGcsItemInfo(any())).thenThrow(new FileNotFoundException("Not found"));
    when(mockClient.getBucketProperties(TEST_BUCKET))
        .thenReturn(BucketProperties.create(false, false));

    gcsFileSystem.mkdirs(dirUri);

    GcsItemId expectedItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_SUBDIR).build();
    verify(mockClient).createEmptyObject(expectedItemId);
  }

  @Test
  void mkdirs_flatBucket_withTrailingSlash_createsEmptyObject() throws IOException {
    URI dirUri = URI.create("gs://" + TEST_BUCKET + "/dir/subdir/");
    when(mockClient.getGcsItemInfo(any())).thenThrow(new FileNotFoundException("Not found"));
    when(mockClient.getBucketProperties(TEST_BUCKET))
        .thenReturn(BucketProperties.create(false, false));

    gcsFileSystem.mkdirs(dirUri);

    GcsItemId expectedItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_SUBDIR).build();
    verify(mockClient).createEmptyObject(expectedItemId);
  }

  @Test
  void mkdirs_hnsBucket_withTrailingSlash_createsFolder() throws IOException {
    URI dirUri = URI.create("gs://" + TEST_BUCKET + "/dir/subdir/");
    when(mockClient.getGcsItemInfo(any())).thenThrow(new FileNotFoundException("Not found"));
    when(mockClient.getBucketProperties(TEST_BUCKET))
        .thenReturn(BucketProperties.create(true, false));

    gcsFileSystem.mkdirs(dirUri);

    GcsItemId expectedItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/subdir").build();
    verify(mockClient).createFolder(expectedItemId, true);
  }

  @Test
  void mkdirs_hnsBucket_withoutTrailingSlash_createsFolder() throws IOException {
    URI dirUri = URI.create("gs://" + TEST_BUCKET + "/dir/subdir");
    when(mockClient.getGcsItemInfo(any())).thenThrow(new FileNotFoundException("Not found"));
    when(mockClient.getBucketProperties(TEST_BUCKET))
        .thenReturn(BucketProperties.create(true, false));

    gcsFileSystem.mkdirs(dirUri);

    GcsItemId expectedItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/subdir").build();
    verify(mockClient).createFolder(expectedItemId, true);
  }

  @Test
  void mkdirs_itemId_createsDirectoryViaClient() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir/subdir").build();
    when(mockClient.getGcsItemInfo(any())).thenThrow(new FileNotFoundException("Not found"));
    when(mockClient.getBucketProperties(TEST_BUCKET))
        .thenReturn(BucketProperties.create(false, false));

    gcsFileSystem.mkdirs(itemId);

    GcsItemId expectedItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_SUBDIR).build();
    verify(mockClient).createEmptyObject(expectedItemId);
  }

  @Test
  void mkdirs_flatBucket_nonEmptyObjectAtDirectoryMarker_throwsFileAlreadyExistsException()
      throws IOException {
    URI dirUri = URI.create("gs://" + TEST_BUCKET + "/dir/subdir/");
    GcsItemId expectedItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_SUBDIR).build();
    when(mockClient.getGcsItemInfo(any())).thenThrow(new FileNotFoundException("Not found"));
    when(mockClient.getBucketProperties(TEST_BUCKET))
        .thenReturn(BucketProperties.create(false, false));
    doThrow(
            GcsExceptionUtil.createFileAlreadyExistsException(
                expectedItemId, new StorageException(412, "Precondition Failed")))
        .when(mockClient)
        .createEmptyObject(expectedItemId);

    FileAlreadyExistsException e =
        assertThrows(FileAlreadyExistsException.class, () -> gcsFileSystem.mkdirs(dirUri));
    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/" + TEST_SUBDIR);
    assertThat(e.getOtherFile()).isNull();
    assertThat(e.getReason())
        .isEqualTo("A non-empty object already exists at the directory marker path");
  }

  @Test
  void mkdirs_withConflictingFile_throwsFileAlreadyExistsException() throws IOException {
    URI dirUri = URI.create("gs://test-bucket/dir/subdir");
    GcsItemId conflictingFileId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("dir").build();
    GcsItemInfo mockFileInfo =
        GcsItemInfo.builder()
            .setItemId(conflictingFileId)
            .setSize(100L)
            .setContentGeneration(1L)
            .build();
    when(mockClient.getGcsItemInfo(conflictingFileId)).thenReturn(mockFileInfo);

    FileAlreadyExistsException e =
        assertThrows(FileAlreadyExistsException.class, () -> gcsFileSystem.mkdirs(dirUri));
    assertThat(e.getFile()).isEqualTo("gs://test-bucket/dir/subdir/");
    assertThat(e.getOtherFile()).isEqualTo("gs://test-bucket/dir");
    assertThat(e.getReason()).isEqualTo("Cannot create directory because of existing file");
  }

  @ParameterizedTest
  @CsvSource({"true, true", "true, false", "false, true", "false, false"})
  void mkdirs_nonExistentBucket_throwsFileNotFoundException(
      boolean hnsApiEnabled, boolean conflictCheckEnabled) throws IOException {
    GcsFileSystemOptions options =
        GcsFileSystemOptions.builder()
            .setGcsClientOptions(TEST_GCS_CLIENT_OPTIONS)
            .setHnsApiEnabled(hnsApiEnabled)
            .setCreateItemsConflictCheckEnabled(conflictCheckEnabled)
            .build();
    URI dirUri = URI.create("gs://missing-bucket/dir/subdir");
    lenient()
        .when(mockClient.getGcsItemInfo(any()))
        .thenThrow(new FileNotFoundException("Not found"));
    lenient()
        .when(mockClient.getBucketProperties("missing-bucket"))
        .thenThrow(GcsExceptionUtil.createBucketNotFoundException("missing-bucket"));
    lenient()
        .doThrow(GcsExceptionUtil.createBucketNotFoundException("missing-bucket"))
        .when(mockClient)
        .createEmptyObject(any());

    try (GcsFileSystemImpl customFs = new GcsFileSystemImpl(mockClient, options)) {
      assertThrows(FileNotFoundException.class, () -> customFs.mkdirs(dirUri));
    }
    if (hnsApiEnabled) {
      verify(mockClient, never()).getGcsItemInfo(any());
    }
  }

  @Test
  void mkdirs_lazyExecution_cancelsDeeperProbesAndReportsShallowestConflict() throws IOException {
    GcsFileSystemOptions lazyOptions =
        GcsFileSystemOptions.builder()
            .setGcsClientOptions(TEST_GCS_CLIENT_OPTIONS)
            .setMetadataLookupParallelEnabled(false)
            .build();
    GcsItemId aId = GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("a").build();
    GcsItemId abId = GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("a/b").build();
    GcsItemId abcId = GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("a/b/c").build();
    GcsItemInfo aInfo =
        GcsItemInfo.builder().setItemId(aId).setSize(10L).setContentGeneration(1L).build();
    when(mockClient.getGcsItemInfo(aId)).thenReturn(aInfo);

    try (GcsFileSystemImpl lazyFs = new GcsFileSystemImpl(mockClient, lazyOptions)) {
      FileAlreadyExistsException e =
          assertThrows(
              FileAlreadyExistsException.class,
              () -> lazyFs.mkdirs(URI.create("gs://" + TEST_BUCKET + "/a/b/c")));

      assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/a/b/c/");
      assertThat(e.getOtherFile()).isEqualTo("gs://" + TEST_BUCKET + "/a");
      verify(mockClient).getGcsItemInfo(aId);
      verify(mockClient, never()).getGcsItemInfo(abId);
      verify(mockClient, never()).getGcsItemInfo(abcId);
    }
  }

  @Test
  void mkdirs_parallelExecution_whenDeeperConflictFinishesFirst_reportsShallowestConflict()
      throws IOException {
    GcsItemId aId = GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("a").build();
    GcsItemId abId = GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("a/b").build();
    GcsItemInfo aInfo =
        GcsItemInfo.builder().setItemId(aId).setSize(10L).setContentGeneration(1L).build();
    GcsItemInfo abInfo =
        GcsItemInfo.builder().setItemId(abId).setSize(20L).setContentGeneration(2L).build();
    CountDownLatch deeperCompleted = new CountDownLatch(1);
    lenient()
        .when(mockClient.getGcsItemInfo(abId))
        .thenAnswer(
            invocation -> {
              deeperCompleted.countDown();
              return abInfo;
            });
    when(mockClient.getGcsItemInfo(aId))
        .thenAnswer(
            invocation -> {
              assertThat(deeperCompleted.await(5, TimeUnit.SECONDS)).isTrue();
              return aInfo;
            });

    FileAlreadyExistsException e =
        assertThrows(
            FileAlreadyExistsException.class,
            () -> gcsFileSystem.mkdirs(URI.create("gs://" + TEST_BUCKET + "/a/b")));

    assertThat(e.getFile()).isEqualTo("gs://" + TEST_BUCKET + "/a/b/");
    assertThat(e.getOtherFile()).isEqualTo("gs://" + TEST_BUCKET + "/a");
  }

  @Test
  void mkdirs_itemIdWithEmptyBucketAndNonEmptyObject_throwsIllegalArgumentException() {
    GcsItemId emptyBucketFileId =
        GcsItemId.builder().setBucketName("").setObjectName("dir/subdir").build();
    GcsItemId emptyBucketDirId =
        GcsItemId.builder().setBucketName("").setObjectName("dir/subdir/").build();

    assertThrows(IllegalArgumentException.class, () -> gcsFileSystem.mkdirs(emptyBucketFileId));
    assertThrows(IllegalArgumentException.class, () -> gcsFileSystem.mkdirs(emptyBucketDirId));
    verifyNoInteractions(mockClient);
  }

  @ParameterizedTest
  @ValueSource(strings = {"/", "//", "/dir/subdir", "dir//subdir", "dir/subdir//"})
  void mkdirs_itemIdWithLeadingOrConsecutiveSlashes_throwsIllegalArgumentException(
      String invalidObjectName) {
    GcsItemId invalidItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(invalidObjectName).build();

    assertThrows(IllegalArgumentException.class, () -> gcsFileSystem.mkdirs(invalidItemId));
    verifyNoInteractions(mockClient);
  }

  @Test
  void mkdirs_percentEncodedUri_createsDirectoryWithDecodedName() throws IOException {
    when(mockClient.getGcsItemInfo(any())).thenThrow(new FileNotFoundException("Not found"));
    when(mockClient.getBucketProperties(TEST_BUCKET))
        .thenReturn(BucketProperties.create(false, false));

    gcsFileSystem.mkdirs(URI.create("gs://" + TEST_BUCKET + "/tbl/ts=10%3A00/"));
    gcsFileSystem.mkdirs(URI.create("gs://" + TEST_BUCKET + "/tbl/ts=10%253A00/"));
    gcsFileSystem.mkdirs(URI.create("gs://" + TEST_BUCKET + "/dir%3Fx=1%23y"));

    verify(mockClient)
        .createEmptyObject(
            GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("tbl/ts=10:00/").build());
    verify(mockClient)
        .createEmptyObject(
            GcsItemId.builder()
                .setBucketName(TEST_BUCKET)
                .setObjectName("tbl/ts=10%3A00/")
                .build());
    verify(mockClient)
        .createEmptyObject(
            GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName("dir?x=1#y/").build());
  }

  @Test
  void mkdirs_uriWithQueryAndFragment_throwsIllegalArgumentException() {
    URI uri = URI.create("gs://" + TEST_BUCKET + "/dir?x=1#y");

    assertThrows(IllegalArgumentException.class, () -> gcsFileSystem.mkdirs(uri));

    verifyNoInteractions(mockClient);
  }

  @Test
  void mkdirs_withCreateItemsConflictCheckDisabled_skipsConflictCheck() throws IOException {
    GcsFileSystemOptions options =
        GcsFileSystemOptions.builder()
            .setGcsClientOptions(TEST_GCS_CLIENT_OPTIONS)
            .setCreateItemsConflictCheckEnabled(false)
            .setHnsApiEnabled(false)
            .build();
    URI dirUri = URI.create("gs://test-bucket/dir/subdir");

    try (GcsFileSystemImpl customFs = spy(new GcsFileSystemImpl(mockClient, options))) {
      customFs.mkdirs(dirUri);

      verify(customFs, never()).checkNoFilesConflictingWithDirs(any());
      verify(mockClient, never()).getGcsItemInfo(any());
      GcsItemId expectedItemId =
          GcsItemId.builder().setBucketName("test-bucket").setObjectName("dir/subdir/").build();
      verify(mockClient).createEmptyObject(expectedItemId);
    }
  }

  @Test
  void constructor_withUnauthenticatedAuthOption_createsClientWithNoCredentials() {
    GcsAuthOptions authOptions =
        GcsAuthOptions.builder().setAuthType(AuthType.UNAUTHENTICATED).build();
    GcsFileSystemOptions options =
        GcsFileSystemOptions.builder()
            .setGcsClientOptions(TEST_GCS_CLIENT_OPTIONS)
            .setGcsAuthOptions(authOptions)
            .build();

    try (GcsFileSystemImpl gcsFileSystem = new GcsFileSystemImpl(options)) {
      GcsClientImpl gcsClientImpl = (GcsClientImpl) gcsFileSystem.getGcsClient();

      assertThat(gcsClientImpl.storage.getOptions().getCredentials())
          .isEqualTo(NoCredentials.getInstance());
      assertThat(gcsFileSystem.getFileSystemOptions().getGcsAuthOptions().getAuthType())
          .hasValue(AuthType.UNAUTHENTICATED);
    }
  }

  @Test
  void constructor_withDefaultAuthOptionsAndAdcUnavailable_fallsBackToNoCredentials() {
    GcsFileSystemOptions options =
        GcsFileSystemOptions.builder().setGcsClientOptions(TEST_GCS_CLIENT_OPTIONS).build();

    try (MockedStatic<GoogleCredentials> mockedGoogleCredentials =
        mockStatic(GoogleCredentials.class, withSettings().defaultAnswer(CALLS_REAL_METHODS))) {
      mockedGoogleCredentials
          .when(() -> GoogleCredentials.getApplicationDefault(any()))
          .thenThrow(new IOException("ADC not available"));

      try (GcsFileSystemImpl gcsFileSystem = new GcsFileSystemImpl(options)) {
        GcsClientImpl gcsClientImpl = (GcsClientImpl) gcsFileSystem.getGcsClient();

        assertThat(gcsFileSystem.getFileSystemOptions().getGcsAuthOptions().getAuthType())
            .isEmpty();
        assertThat(gcsClientImpl.storage.getOptions().getCredentials())
            .isEqualTo(NoCredentials.getInstance());
      }
    }
  }

  @Test
  void createFromOptions_parsesAuthOptionsAndResolvesCredentials() {
    Map<String, String> properties =
        ImmutableMap.of(
            "gcs.analytics-core.auth.type", "USER_CREDENTIALS",
            "gcs.analytics-core.auth.client-id", "test-client-id",
            "gcs.analytics-core.auth.client-secret", "test-client-secret",
            "gcs.analytics-core.auth.refresh-token", "test-refresh-token",
            "gcs.project-id", "test-project");

    GcsFileSystemOptions options = GcsFileSystemOptions.createFromOptions(properties, "gcs.");

    try (GcsFileSystemImpl gcsFileSystem = new GcsFileSystemImpl(options)) {
      GcsClientImpl gcsClientImpl = (GcsClientImpl) gcsFileSystem.getGcsClient();

      assertThat(options.getGcsAuthOptions().getAuthType()).hasValue(AuthType.USER_CREDENTIALS);
      assertThat(gcsClientImpl.storage.getOptions().getCredentials())
          .isInstanceOf(UserCredentials.class);
    }
  }

  @Test
  void mkdirs_invalidScheme_throwsIllegalArgumentException() {
    URI invalidUri = URI.create("http://test-bucket/dir");
    assertThrows(IllegalArgumentException.class, () -> gcsFileSystem.mkdirs(invalidUri));
  }

  @Test
  void mkdirs_nullUri_throwsNullPointerException() {
    assertThrows(NullPointerException.class, () -> gcsFileSystem.mkdirs((URI) null));
  }

  @Test
  void mkdirs_nullItemId_throwsNullPointerException() {
    assertThrows(NullPointerException.class, () -> gcsFileSystem.mkdirs((GcsItemId) null));
  }

  @Test
  void constructor_withFileSystemOptions_appliesHttpTimeoutsToStorageClient() {
    GcsFileSystemOptions options =
        GcsFileSystemOptions.builder()
            .setGcsClientOptions(TEST_GCS_CLIENT_OPTIONS)
            .setGcsAuthOptions(timeoutAuthOptions().setAuthType(AuthType.UNAUTHENTICATED).build())
            .build();

    try (GcsFileSystemImpl gcsFileSystem = new GcsFileSystemImpl(options)) {
      assertThat(storageTimeouts(gcsFileSystem)).containsExactly(12_000, 34_000).inOrder();
    }
  }

  @Test
  void constructor_withCredentials_appliesHttpTimeoutsToStorageClient() {
    GcsFileSystemOptions options =
        GcsFileSystemOptions.builder()
            .setGcsClientOptions(TEST_GCS_CLIENT_OPTIONS)
            .setGcsAuthOptions(timeoutAuthOptions().build())
            .build();

    try (GcsFileSystemImpl gcsFileSystem =
        new GcsFileSystemImpl(NoCredentials.getInstance(), options)) {
      assertThat(storageTimeouts(gcsFileSystem)).containsExactly(12_000, 34_000).inOrder();
    }
  }

  @ParameterizedTest
  @EnumSource(GcsClientOptions.Protocol.class)
  void constructor_withCredentialsAndProxyCredentials_enablesBasicTunnelingBeforeCreatingTelemetry(
      GcsClientOptions.Protocol protocol) {
    System.setProperty(TUNNELING_DISABLED_SCHEMES_PROPERTY, "Basic");
    AtomicReference<String> tunnelingSchemesWhenTelemetryStarts = new AtomicReference<>();
    GcsFileSystemOptions options =
        proxyCredentialsOptionsWithTelemetry(
            protocol,
            openTelemetryThatRuns(
                () ->
                    tunnelingSchemesWhenTelemetryStarts.set(
                        System.getProperty(TUNNELING_DISABLED_SCHEMES_PROPERTY))));

    new GcsFileSystemImpl(NoCredentials.getInstance(), options).close();

    assertThat(tunnelingSchemesWhenTelemetryStarts.get()).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(GcsClientOptions.Protocol.class)
  void constructor_withOptionsAndProxyCredentials_enablesBasicTunnelingBeforeCreatingTelemetry(
      GcsClientOptions.Protocol protocol) {
    System.setProperty(TUNNELING_DISABLED_SCHEMES_PROPERTY, "Basic");
    AtomicReference<String> tunnelingSchemesWhenTelemetryStarts = new AtomicReference<>();
    GcsFileSystemOptions options =
        proxyCredentialsOptionsWithTelemetry(
            protocol,
            openTelemetryThatRuns(
                () ->
                    tunnelingSchemesWhenTelemetryStarts.set(
                        System.getProperty(TUNNELING_DISABLED_SCHEMES_PROPERTY))));

    new GcsFileSystemImpl(options).close();

    assertThat(tunnelingSchemesWhenTelemetryStarts.get()).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(GcsClientOptions.Protocol.class)
  void constructor_withOptionsAndProxyCredentials_enablesBasicTunnelingBeforeResolvingCredentials(
      GcsClientOptions.Protocol protocol) {
    System.setProperty(TUNNELING_DISABLED_SCHEMES_PROPERTY, "Basic");
    AtomicReference<String> tunnelingSchemesWhenResolvingCredentials = new AtomicReference<>();
    GcsFileSystemOptions options = proxyCredentialsAdcOptions(protocol);

    try (MockedStatic<GoogleCredentials> mockedGoogleCredentials =
        mockStatic(GoogleCredentials.class, withSettings().defaultAnswer(CALLS_REAL_METHODS))) {
      mockedGoogleCredentials
          .when(() -> GoogleCredentials.getApplicationDefault(any(HttpTransportFactory.class)))
          .thenAnswer(
              invocation -> {
                tunnelingSchemesWhenResolvingCredentials.set(
                    System.getProperty(TUNNELING_DISABLED_SCHEMES_PROPERTY));
                return GoogleCredentials.newBuilder().build();
              });

      new GcsFileSystemImpl(options).close();
    }

    assertThat(tunnelingSchemesWhenResolvingCredentials.get()).isEmpty();
  }

  @Test
  void constructor_withOptionsAndProxyCredentials_leavesDefaultAuthenticatorUnchanged() {
    Authenticator sentinelAuthenticator = new Authenticator() {};
    Authenticator.setDefault(sentinelAuthenticator);
    AtomicReference<Authenticator> authenticatorWhenResolvingCredentials = new AtomicReference<>();
    GcsFileSystemOptions options = proxyCredentialsAdcOptions(GcsClientOptions.Protocol.HTTP);

    try (MockedStatic<GoogleCredentials> mockedGoogleCredentials =
        mockStatic(GoogleCredentials.class, withSettings().defaultAnswer(CALLS_REAL_METHODS))) {
      mockedGoogleCredentials
          .when(() -> GoogleCredentials.getApplicationDefault(any(HttpTransportFactory.class)))
          .thenAnswer(
              invocation -> {
                authenticatorWhenResolvingCredentials.set(Authenticator.getDefault());
                return GoogleCredentials.newBuilder().build();
              });

      new GcsFileSystemImpl(options).close();
    }

    assertThat(authenticatorWhenResolvingCredentials.get()).isSameInstanceAs(sentinelAuthenticator);
    assertThat(Authenticator.getDefault()).isSameInstanceAs(sentinelAuthenticator);
  }

  @Test
  void constructor_withoutProxyCredentials_leavesDefaultAuthenticatorUnchanged() {
    Authenticator sentinelAuthenticator = new Authenticator() {};
    Authenticator.setDefault(sentinelAuthenticator);

    new GcsFileSystemImpl(TEST_GCS_FILESYSTEM_OPTIONS).close();

    assertThat(Authenticator.getDefault()).isSameInstanceAs(sentinelAuthenticator);
  }

  /**
   * Returns an OpenTelemetry instance that runs {@code onStart} when its meter is requested, which
   * {@code OpenTelemetryReporter} does in its constructor.
   */
  private static OpenTelemetry openTelemetryThatRuns(Runnable onStart) {
    OpenTelemetry openTelemetry = mock(OpenTelemetry.class);
    when(openTelemetry.getMeter(anyString()))
        .thenAnswer(
            invocation -> {
              onStart.run();
              return OpenTelemetry.noop().getMeter(invocation.getArgument(0));
            });
    return openTelemetry;
  }

  private static GcsFileSystemOptions proxyCredentialsAdcOptions(
      GcsClientOptions.Protocol protocol) {
    return GcsFileSystemOptions.builder()
        .setGcsClientOptions(
            GcsClientOptions.builder().setProjectId(TEST_PROJECT).setProtocol(protocol).build())
        .setGcsAuthOptions(
            GcsAuthOptions.builder()
                .setAuthType(AuthType.APPLICATION_DEFAULT)
                .setProxyAddress("proxy.example.com:8080")
                .setProxyUsername(RedactedString.create("user"))
                .setProxyPassword(RedactedString.create("pass"))
                .build())
        .build();
  }

  private static GcsFileSystemOptions proxyCredentialsOptionsWithTelemetry(
      GcsClientOptions.Protocol protocol, OpenTelemetry openTelemetry) {
    return testOptionsBuilder()
        .setGcsClientOptions(
            GcsClientOptions.builder().setProjectId(TEST_PROJECT).setProtocol(protocol).build())
        .setGcsAuthOptions(
            GcsAuthOptions.builder()
                .setAuthType(AuthType.UNAUTHENTICATED)
                .setProxyAddress("proxy.example.com:8080")
                .setProxyUsername(RedactedString.create("user"))
                .setProxyPassword(RedactedString.create("pass"))
                .build())
        .setAnalyticsCoreTelemetryOptions(
            TelemetryOptions.builder()
                .setOpenTelemetryOptions(
                    OpenTelemetryOptions.builder()
                        .setEnabled(true)
                        .setProviderType(OpenTelemetryOptions.ProviderType.PRE_CONFIGURED)
                        .setPreconfiguredOpenTelemetryInstance(openTelemetry)
                        .build())
                .build())
        .build();
  }

  private static GcsAuthOptions.Builder timeoutAuthOptions() {
    return GcsAuthOptions.builder()
        .setHttpConnectTimeout(Duration.ofSeconds(12))
        .setHttpReadTimeout(Duration.ofSeconds(34));
  }

  /** Returns the connect and read timeouts of the file system's storage client. */
  private static List<Integer> storageTimeouts(GcsFileSystemImpl gcsFileSystem) {
    GcsClientImpl gcsClientImpl = (GcsClientImpl) gcsFileSystem.getGcsClient();
    HttpTransportOptions transportOptions =
        (HttpTransportOptions) gcsClientImpl.storage.getOptions().getTransportOptions();
    return ImmutableList.of(
        transportOptions.getConnectTimeout(), transportOptions.getReadTimeout());
  }

  @Test
  void constructor_withInvalidAuthOptions_throwsUncheckedIOException() {
    GcsAuthOptions authOptions =
        GcsAuthOptions.builder()
            .setAuthType(AuthType.SERVICE_ACCOUNT_JSON_KEYFILE)
            .setServiceAccountJsonKeyfile("/non/existent/key.json")
            .build();
    GcsFileSystemOptions options = testOptionsBuilder().setGcsAuthOptions(authOptions).build();

    UncheckedIOException exception =
        assertThrows(UncheckedIOException.class, () -> new GcsFileSystemImpl(options));

    assertThat(exception).hasCauseThat().isInstanceOf(IOException.class);
  }

  @Test
  void delete_invalidInputsAndUris_throwExpectedExceptions() {
    GcsItemId emptyBucket = GcsItemId.builder().setBucketName("").setObjectName("dir/file").build();

    assertThrows(NullPointerException.class, () -> gcsFileSystem.delete((GcsItemId) null, false));
    assertThat(
            assertThrows(
                IllegalArgumentException.class, () -> gcsFileSystem.delete(GcsItemId.ROOT, true)))
        .hasMessageThat()
        .contains("Cannot delete root path");
    assertThrows(
        IllegalArgumentException.class, () -> gcsFileSystem.delete(URI.create("gs:/"), false));
    assertThrows(IllegalArgumentException.class, () -> gcsFileSystem.delete(emptyBucket, false));
    assertThrows(
        IllegalArgumentException.class,
        () -> gcsFileSystem.delete(URI.create("gs://test-bucket/a?b"), false));
    assertThrows(
        IllegalArgumentException.class,
        () -> gcsFileSystem.delete(URI.create("gs://test-bucket/a#b"), false));
    verifyNoInteractions(mockClient);
  }

  @Test
  void delete_singleObjectAndMissingPath_stripsInputGenerationAndUsesLiveGeneration()
      throws IOException {
    GcsItemId missingWithGen = deleteItemIdWithGen(TEST_BUCKET, "missing.txt", 111L);
    GcsItemId missingStripped = deleteItemId(TEST_BUCKET, "missing.txt");
    when(mockClient.getGcsItemInfo(missingStripped))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(missingStripped));
    when(mockClient.listFirstObjectWithPrefix(missingStripped.toDirectoryId()))
        .thenReturn(Optional.empty());

    GcsItemId fileWithGen = deleteItemIdWithGen(TEST_BUCKET, "file.txt", 111L);
    GcsItemId fileStripped = deleteItemId(TEST_BUCKET, "file.txt");
    GcsItemId fileResolved = deleteItemIdWithGen(TEST_BUCKET, "file.txt", 222L);
    when(mockClient.getGcsItemInfo(fileStripped)).thenReturn(deleteObjectInfo(fileResolved));

    try (GcsFileSystemImpl fs = new GcsFileSystemImpl(mockClient, syncDeleteOptions().build())) {
      FileNotFoundException e =
          assertThrows(FileNotFoundException.class, () -> fs.delete(missingWithGen, false));
      assertThat(e).hasMessageThat().doesNotContain("#111");
      assertThat(e).hasMessageThat().contains("gs://" + TEST_BUCKET + "/missing.txt");

      fs.delete(fileWithGen, false);
    }
    verify(mockClient).deleteObject(fileResolved);
    verify(mockClient, never()).createEmptyObject(any());
  }

  @Test
  void delete_specialCharsAndEncodedUri_deletesObjects() throws IOException {
    GcsItemId rawLookup = deleteItemId(TEST_BUCKET, "my dir/file %100#?[v1].txt");
    GcsItemId rawResolved = deleteItemIdWithGen(TEST_BUCKET, "my dir/file %100#?[v1].txt", 31L);
    GcsItemId decodedLookup = deleteItemId(TEST_BUCKET, "my dir/a%b?c#d.txt");
    GcsItemId decodedResolved = deleteItemIdWithGen(TEST_BUCKET, "my dir/a%b?c#d.txt", 44L);
    GcsItemId parentDir = deleteItemId(TEST_BUCKET, "my dir/");
    when(mockClient.getGcsItemInfo(rawLookup)).thenReturn(deleteObjectInfo(rawResolved));
    when(mockClient.getGcsItemInfo(decodedLookup)).thenReturn(deleteObjectInfo(decodedResolved));
    when(mockClient.getGcsItemInfo(parentDir)).thenReturn(deletePlaceholderInfo(parentDir));

    try (GcsFileSystemImpl fs = new GcsFileSystemImpl(mockClient, syncDeleteOptions().build())) {
      fs.delete(rawLookup, false);
      fs.delete(URI.create("gs://" + TEST_BUCKET + "/my%20dir/a%25b%3Fc%23d.txt"), false);
    }
    verify(mockClient).deleteObject(rawResolved);
    verify(mockClient).deleteObject(decodedResolved);
  }

  @Test
  void delete_flatDirectory_rejectsNonEmptyAndRepairsImplicitParentWhenEmpty() throws IOException {
    GcsItemId childDir = deleteItemId(TEST_BUCKET, "parent/child/");
    GcsItemId childResolved = deleteItemIdWithGen(TEST_BUCKET, "parent/child/", 11L);
    GcsItemId parentDir = deleteItemId(TEST_BUCKET, "parent/");
    GcsItemInfo childInfo = deletePlaceholderInfo(childResolved);
    when(mockClient.listFirstObjectWithPrefix(childDir)).thenReturn(Optional.of(childInfo));
    when(mockClient.listObjectsPage(childDir, GcsListOptions.EMPTINESS_CHECK_FLAT))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder()
                .setItems(
                    List.of(
                        deleteObjectInfo(deleteItemIdWithGen(TEST_BUCKET, "parent/child/a", 6L))))
                .build(),
            GcsListPage.<GcsItemInfo>builder().setPrefixObject(childInfo).build());
    when(mockClient.getGcsItemInfo(parentDir))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(parentDir));

    try (GcsFileSystemImpl fs = new GcsFileSystemImpl(mockClient, syncDeleteOptions().build())) {
      assertThrows(DirectoryNotEmptyException.class, () -> fs.delete(childDir, false));
      verify(mockClient, never()).createEmptyObject(any());

      fs.delete(childDir, false);
    }

    InOrder order = inOrder(mockClient);
    order.verify(mockClient).deleteObject(childResolved);
    order.verify(mockClient).createEmptyObject(parentDir);
  }

  @Test
  void delete_sameNameFileAndDir_trailingSlashDisambiguatesOnFlat() throws IOException {
    GcsItemId flatFile = deleteItemId(TEST_BUCKET, "foo");
    GcsItemId flatFileResolved = deleteItemIdWithGen(TEST_BUCKET, "foo", 61L);
    GcsItemId flatDirResolved = stubEmptyFlatDir(TEST_BUCKET, "foo/", 62L);
    when(mockClient.getGcsItemInfo(flatFile)).thenReturn(deleteObjectInfo(flatFileResolved));

    try (GcsFileSystemImpl fs = new GcsFileSystemImpl(mockClient, syncDeleteOptions().build())) {
      fs.delete(flatFile, true);
      fs.delete(deleteItemId(TEST_BUCKET, "foo/"), false);
    }

    verify(mockClient).deleteObject(flatFileResolved);
    verify(mockClient).deleteObject(flatDirResolved);
  }

  @Test
  void delete_hns_resolvesNoTrailingSlashAndSkipsParentRepair() throws IOException {
    String hnsBucket = stubHnsBucket();
    GcsItemId hnsFile = deleteItemId(hnsBucket, "a/foo");
    GcsItemId hnsFileResolved = deleteItemIdWithGen(hnsBucket, "a/foo", 71L);
    GcsItemId hnsNoSlash = deleteItemId(hnsBucket, " space dir ");
    GcsItemId hnsSpaceDir = stubEmptyHnsFolder(hnsBucket, " space dir /");
    GcsItemId hnsRecFolder = deleteItemId(hnsBucket, "parent/child/");
    when(mockClient.getGcsItemInfo(hnsFile)).thenReturn(deleteObjectInfo(hnsFileResolved));
    when(mockClient.getGcsItemInfo(hnsNoSlash))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(hnsNoSlash));
    when(mockClient.getFolderInfo(hnsNoSlash))
        .thenReturn(GcsItemInfo.createFolder(hnsSpaceDir, 0L, 0L, 1L));
    when(mockClient.getFolderInfo(hnsRecFolder))
        .thenReturn(GcsItemInfo.createFolder(hnsRecFolder, 0L, 0L, 1L));

    try (GcsFileSystemImpl fs = new GcsFileSystemImpl(mockClient, syncDeleteOptions().build())) {
      fs.delete(hnsFile, true);
      fs.delete(hnsNoSlash, false);
      fs.delete(hnsRecFolder, true);
    }

    verify(mockClient).deleteObject(hnsFileResolved);
    verify(mockClient).deleteFolder(hnsSpaceDir);
    verify(mockClient).deleteFolderRecursive(hnsRecFolder);
    verify(mockClient, never()).createEmptyObject(any());
  }

  @Test
  void delete_bucketDeleteDisabled_clearsContentsWithoutDeletingBucket() throws IOException {
    GcsItemId flatBucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    when(mockClient.getBucketInfo(flatBucketId)).thenReturn(GcsItemInfo.createBucket(flatBucketId));
    when(mockClient.listObjectsPage(flatBucketId, GcsListOptions.EMPTINESS_CHECK_FLAT))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().build());

    String hnsBucket = stubHnsBucket();
    GcsItemId hnsBucketId = GcsItemId.builder().setBucketName(hnsBucket).build();
    GcsItemId fileId = deleteItemIdWithGen(hnsBucket, "a/file.txt", 3L);
    GcsItemId folderA = deleteItemId(hnsBucket, "a/");
    when(mockClient.getBucketInfo(hnsBucketId)).thenReturn(GcsItemInfo.createBucket(hnsBucketId));
    when(mockClient.listObjectsPage(hnsBucketId, DeleteUtil.DELETE_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder().setItems(List.of(deleteObjectInfo(fileId))).build());
    when(mockClient.listFolders(hnsBucketId))
        .thenReturn(List.of(GcsItemInfo.createFolder(folderA, 0L, 0L, 1L)));

    try (GcsFileSystemImpl fs = new GcsFileSystemImpl(mockClient, syncDeleteOptions().build())) {
      fs.delete(flatBucketId, false);
      fs.delete(hnsBucketId, true);
    }

    verify(mockClient).deleteObject(fileId);
    verify(mockClient).deleteFolder(folderA);
    verify(mockClient, never()).deleteBucket(any());
  }

  @Test
  void delete_bucketDeleteEnabled_deletesEmptyFlatAndRecursiveHnsBuckets() throws IOException {
    GcsItemId flatBucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    when(mockClient.getBucketInfo(flatBucketId)).thenReturn(GcsItemInfo.createBucket(flatBucketId));
    when(mockClient.listObjectsPage(flatBucketId, GcsListOptions.EMPTINESS_CHECK_FLAT))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder().build(),
            GcsListPage.<GcsItemInfo>builder()
                .setItems(List.of(deleteObjectInfo(deleteItemIdWithGen(TEST_BUCKET, "f.txt", 1L))))
                .build());

    String hnsBucket = stubHnsBucket();
    GcsItemId hnsBucketId = GcsItemId.builder().setBucketName(hnsBucket).build();
    GcsItemId fileId = deleteItemIdWithGen(hnsBucket, "a/file.txt", 3L);
    GcsItemId folderA = deleteItemId(hnsBucket, "a/");
    when(mockClient.getBucketInfo(hnsBucketId)).thenReturn(GcsItemInfo.createBucket(hnsBucketId));
    when(mockClient.listObjectsPage(hnsBucketId, DeleteUtil.DELETE_LIST_OPTIONS))
        .thenReturn(
            GcsListPage.<GcsItemInfo>builder().setItems(List.of(deleteObjectInfo(fileId))).build());
    when(mockClient.listFolders(hnsBucketId))
        .thenReturn(List.of(GcsItemInfo.createFolder(folderA, 0L, 0L, 1L)));

    try (GcsFileSystemImpl fs =
        new GcsFileSystemImpl(
            mockClient, syncDeleteOptions().setBucketDeleteEnabled(true).build())) {
      fs.delete(flatBucketId, false);
      assertThrows(DirectoryNotEmptyException.class, () -> fs.delete(flatBucketId, false));
      fs.delete(hnsBucketId, true);
    }

    verify(mockClient, never()).deleteFolderRecursive(any());
    verify(mockClient).deleteBucket(flatBucketId);
    InOrder order = inOrder(mockClient);
    order.verify(mockClient).deleteObject(fileId);
    order.verify(mockClient).deleteFolder(folderA);
    order.verify(mockClient).deleteBucket(hnsBucketId);
  }

  @Test
  void delete_flatParentRepair_respectsImplicitExplicitDisabledAndParallelModes()
      throws IOException {
    GcsItemId fileLookup = deleteItemId(TEST_BUCKET, "a/b/file.txt");
    GcsItemId fileResolved = deleteItemIdWithGen(TEST_BUCKET, "a/b/file.txt", 7L);
    GcsItemId parentDir = deleteItemId(TEST_BUCKET, "a/b/");
    when(mockClient.getGcsItemInfo(fileLookup)).thenReturn(deleteObjectInfo(fileResolved));
    when(mockClient.getGcsItemInfo(parentDir))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(parentDir))
        .thenReturn(deletePlaceholderInfo(parentDir))
        .thenThrow(GcsExceptionUtil.createFileNotFoundException(parentDir));

    try (GcsFileSystemImpl syncFs = new GcsFileSystemImpl(mockClient, syncDeleteOptions().build());
        GcsFileSystemImpl noRepairFs =
            new GcsFileSystemImpl(
                mockClient,
                syncDeleteOptions().setAutoRepairImplicitDirectoriesEnabled(false).build());
        GcsFileSystemImpl parallelFs =
            new GcsFileSystemImpl(
                mockClient,
                testOptionsBuilder()
                    .setMetadataLookupParallelEnabled(true)
                    .setGcsClientOptions(GcsClientOptions.builder().setBatchThreads(2).build())
                    .build())) {
      syncFs.delete(fileLookup, false);
      syncFs.delete(fileLookup, false);
      noRepairFs.delete(fileLookup, false);
      parallelFs.delete(fileLookup, false);
    }

    verify(mockClient, times(2)).createEmptyObject(parentDir);
  }

  @ParameterizedTest
  @ValueSource(strings = {"a/../b", "a/./b", "./b", "../b", "/a/b", "a//b"})
  void delete_flatParentRepair_skipsMalformedAndDotSegmentParents(String objectName)
      throws IOException {
    GcsItemId lookup = deleteItemId(TEST_BUCKET, objectName);
    GcsItemId resolved = deleteItemIdWithGen(TEST_BUCKET, objectName, 55L);
    when(mockClient.getGcsItemInfo(lookup)).thenReturn(deleteObjectInfo(resolved));

    try (GcsFileSystemImpl fs = new GcsFileSystemImpl(mockClient, syncDeleteOptions().build())) {
      fs.delete(lookup, false);
    }

    verify(mockClient).deleteObject(resolved);
    verify(mockClient, never()).createEmptyObject(any());
  }

  @Test
  void delete_flatParentRepair_executorShutDown_completesDeleteAndSkipsRepair() throws IOException {
    GcsFileSystemImpl closedFs =
        new GcsFileSystemImpl(
            mockClient,
            testOptionsBuilder()
                .setMetadataLookupParallelEnabled(true)
                .setGcsClientOptions(GcsClientOptions.builder().setBatchThreads(0).build())
                .build());
    closedFs.close();
    GcsItemId dirResolved = stubEmptyFlatDir(TEST_BUCKET, "parent/child/", 91L);

    closedFs.delete(deleteItemId(TEST_BUCKET, "parent/child/"), false);

    verify(mockClient).deleteObject(dirResolved);
    verify(mockClient, never()).createEmptyObject(any());
  }

  @Test
  void delete_flatParentRepair_swallowsIoAndTimeoutExceptionsWithoutSettingInterruptFlag()
      throws IOException {
    GcsItemId fileLookup = deleteItemId(TEST_BUCKET, "a/file.txt");
    GcsItemId fileResolved = deleteItemIdWithGen(TEST_BUCKET, "a/file.txt", 7L);
    GcsItemId parentDir = deleteItemId(TEST_BUCKET, "a/");
    when(mockClient.getGcsItemInfo(fileLookup)).thenReturn(deleteObjectInfo(fileResolved));

    try (GcsFileSystemImpl fs = new GcsFileSystemImpl(mockClient, syncDeleteOptions().build())) {
      for (IOException probeFailure :
          List.of(
              new AccessDeniedException("gs://" + TEST_BUCKET + "/a/"),
              new SocketTimeoutException("read timed out"),
              new InterruptedIOException("background probe interrupted"))) {
        doThrow(probeFailure).when(mockClient).getGcsItemInfo(parentDir);
        fs.delete(fileLookup, false);
        assertThat(Thread.currentThread().isInterrupted()).isFalse();
      }
      doThrow(GcsExceptionUtil.createFileNotFoundException(parentDir))
          .when(mockClient)
          .getGcsItemInfo(parentDir);
      doThrow(new IOException("repair failed")).when(mockClient).createEmptyObject(parentDir);
      fs.delete(fileLookup, false);
    }
  }

  @Test
  void delete_flatParentRepair_rethrowsFatalErrors() throws IOException {
    GcsItemId fileLookup = deleteItemId(TEST_BUCKET, "a/file.txt");
    GcsItemId fileResolved = deleteItemIdWithGen(TEST_BUCKET, "a/file.txt", 7L);
    GcsItemId parentDir = deleteItemId(TEST_BUCKET, "a/");
    when(mockClient.getGcsItemInfo(fileLookup)).thenReturn(deleteObjectInfo(fileResolved));

    try (GcsFileSystemImpl fs = new GcsFileSystemImpl(mockClient, syncDeleteOptions().build())) {
      AssertionError probeError = new AssertionError("fatal probe error");
      doThrow(probeError).when(mockClient).getGcsItemInfo(parentDir);
      assertThat(assertThrows(AssertionError.class, () -> fs.delete(fileLookup, false)))
          .isSameInstanceAs(probeError);

      OutOfMemoryError createError = new OutOfMemoryError("fatal repair error");
      doThrow(GcsExceptionUtil.createFileNotFoundException(parentDir))
          .when(mockClient)
          .getGcsItemInfo(parentDir);
      doThrow(createError).when(mockClient).createEmptyObject(parentDir);
      assertThat(assertThrows(OutOfMemoryError.class, () -> fs.delete(fileLookup, false)))
          .isSameInstanceAs(createError);
    }
  }

  @Test
  void delete_flatParentRepair_preservesGenuineCallerInterrupt() throws IOException {
    GcsItemId fileLookup = deleteItemId(TEST_BUCKET, "a/file.txt");
    GcsItemId fileResolved = deleteItemIdWithGen(TEST_BUCKET, "a/file.txt", 7L);
    GcsItemId parentDir = deleteItemId(TEST_BUCKET, "a/");
    when(mockClient.getGcsItemInfo(fileLookup)).thenReturn(deleteObjectInfo(fileResolved));
    CountDownLatch probeStarted = new CountDownLatch(1);
    CountDownLatch releaseProbe = new CountDownLatch(1);
    doAnswer(
            inv -> {
              probeStarted.countDown();
              assertThat(releaseProbe.await(5, TimeUnit.SECONDS)).isTrue();
              return deletePlaceholderInfo(parentDir);
            })
        .when(mockClient)
        .getGcsItemInfo(parentDir);
    doAnswer(
            inv -> {
              assertThat(probeStarted.await(5, TimeUnit.SECONDS)).isTrue();
              Thread.currentThread().interrupt();
              return null;
            })
        .when(mockClient)
        .deleteObject(fileResolved);

    boolean stillInterrupted;
    try (GcsFileSystemImpl parallelFs =
        new GcsFileSystemImpl(
            mockClient,
            testOptionsBuilder()
                .setMetadataLookupParallelEnabled(true)
                .setGcsClientOptions(GcsClientOptions.builder().setBatchThreads(2).build())
                .build())) {
      try {
        parallelFs.delete(fileLookup, false);
      } finally {
        stillInterrupted = Thread.interrupted();
        releaseProbe.countDown();
      }
    }
    assertThat(stillInterrupted).isTrue();
  }

  @Test
  void delete_interruptedBeforeLookup_throwsWithoutCallingClient() throws IOException {
    GcsItemId fileLookup = deleteItemId(TEST_BUCKET, "file.txt");

    try (GcsFileSystemImpl fs = new GcsFileSystemImpl(mockClient, syncDeleteOptions().build())) {
      Thread.currentThread().interrupt();
      assertDeleteInterrupted(() -> fs.delete(fileLookup, false));
      verifyNoInteractions(mockClient);
    }
  }

  @Test
  void delete_interruptedBeforeObjectOrBucketDelete_throwsWithoutDeleting() throws IOException {
    GcsItemId fileLookup = deleteItemId(TEST_BUCKET, "file.txt");
    GcsItemId fileResolved = deleteItemIdWithGen(TEST_BUCKET, "file.txt", 12L);
    GcsItemId bucketId = GcsItemId.builder().setBucketName(TEST_BUCKET).build();
    when(mockClient.getGcsItemInfo(fileLookup))
        .thenAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              return deleteObjectInfo(fileResolved);
            });
    when(mockClient.getBucketInfo(bucketId)).thenReturn(GcsItemInfo.createBucket(bucketId));
    when(mockClient.listObjectsPage(bucketId, GcsListOptions.EMPTINESS_CHECK_FLAT))
        .thenAnswer(
            inv -> {
              Thread.currentThread().interrupt();
              return GcsListPage.<GcsItemInfo>builder().build();
            });

    try (GcsFileSystemImpl fs =
        new GcsFileSystemImpl(
            mockClient, syncDeleteOptions().setBucketDeleteEnabled(true).build())) {
      assertDeleteInterrupted(() -> fs.delete(fileLookup, false));
      assertDeleteInterrupted(() -> fs.delete(bucketId, false));
    }
    verify(mockClient, never()).deleteObject(any());
    verify(mockClient, never()).deleteBucket(any());
  }

  private GcsFileSystemOptions.Builder syncDeleteOptions() {
    return testOptionsBuilder()
        .setMetadataLookupParallelEnabled(false)
        .setGcsClientOptions(GcsClientOptions.builder().setBatchThreads(0).build());
  }

  private GcsItemId stubEmptyFlatDir(String bucket, String dirName, long gen) throws IOException {
    GcsItemId dir = deleteItemId(bucket, dirName);
    GcsItemId resolved = deleteItemIdWithGen(bucket, dirName, gen);
    GcsItemInfo info = deletePlaceholderInfo(resolved);
    when(mockClient.listFirstObjectWithPrefix(dir)).thenReturn(Optional.of(info));
    when(mockClient.listObjectsPage(dir, GcsListOptions.EMPTINESS_CHECK_FLAT))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().setPrefixObject(info).build());
    return resolved;
  }

  private GcsItemId stubEmptyHnsFolder(String bucket, String folderName) throws IOException {
    GcsItemId folder = deleteItemId(bucket, folderName);
    when(mockClient.listObjectsPage(eq(folder), any(GcsListOptions.class)))
        .thenReturn(GcsListPage.<GcsItemInfo>builder().build());
    return folder;
  }

  private String stubHnsBucket() throws IOException {
    String hnsBucket = "hns-bucket";
    when(mockClient.getBucketProperties(hnsBucket))
        .thenReturn(BucketProperties.create(/* hnsEnabled= */ true, /* isRapid= */ false));
    return hnsBucket;
  }

  private static GcsItemId deleteItemId(String bucket, String objectName) {
    return GcsItemId.builder().setBucketName(bucket).setObjectName(objectName).build();
  }

  private static GcsItemId deleteItemIdWithGen(String bucket, String objectName, long gen) {
    return GcsItemId.builder()
        .setBucketName(bucket)
        .setObjectName(objectName)
        .setContentGeneration(gen)
        .build();
  }

  private static GcsItemInfo deleteObjectInfo(GcsItemId itemId) {
    return GcsItemInfo.builder()
        .setItemId(itemId)
        .setSize(10L)
        .setContentGeneration(itemId.getContentGeneration().orElse(1L))
        .setItemType(GcsItemInfo.ItemType.OBJECT)
        .build();
  }

  private static GcsItemInfo deletePlaceholderInfo(GcsItemId itemId) {
    return GcsItemInfo.builder()
        .setItemId(itemId)
        .setSize(0L)
        .setContentGeneration(itemId.getContentGeneration().orElse(1L))
        .setItemType(GcsItemInfo.ItemType.PLACEHOLDER_DIRECTORY)
        .build();
  }

  private static void assertDeleteInterrupted(org.junit.jupiter.api.function.Executable action) {
    boolean stillInterrupted;
    try {
      assertThrows(InterruptedIOException.class, action);
    } finally {
      stillInterrupted = Thread.interrupted();
    }
    assertThat(stillInterrupted).isTrue();
  }

  @SuppressWarnings("unchecked")
  private List<OperationListener> getRegisteredTelemetryListeners(Telemetry telemetry) {
    try {
      java.lang.reflect.Field field = Telemetry.class.getDeclaredField("listeners");
      field.setAccessible(true);
      return (List<OperationListener>) field.get(telemetry);
    } catch (Exception e) {
      throw new RuntimeException("Failed to get Telemetry listeners", e);
    }
  }
}
