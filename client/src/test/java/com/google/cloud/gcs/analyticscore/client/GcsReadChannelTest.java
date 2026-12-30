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
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.api.services.storage.model.StorageObject;
import com.google.cloud.ReadChannel;
import com.google.cloud.gcs.analyticscore.common.GcsAnalyticsCoreTelemetryConstants;
import com.google.cloud.gcs.analyticscore.common.GcsAnalyticsCoreTelemetryConstants.Metric;
import com.google.cloud.gcs.analyticscore.common.telemetry.MetricKey;
import com.google.cloud.gcs.analyticscore.common.telemetry.Operation;
import com.google.cloud.gcs.analyticscore.common.telemetry.OperationListener;
import com.google.cloud.gcs.analyticscore.common.telemetry.OperationSupplier;
import com.google.cloud.gcs.analyticscore.common.telemetry.RecordingOperationListener;
import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobSourceOption;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.contrib.nio.testing.LocalStorageHelper;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.util.concurrent.MoreExecutors;
import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;
import javax.annotation.Nullable;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

class GcsReadChannelTest {

  private static final String TEST_PROJECT_ID = "test-project-id";
  private static final String TEST_BUCKET = "test-bucket";
  private static final String TEST_OBJECT = "test-object";
  private static final String TEST_DECRYPTION_KEY = "MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=";
  private static final int KB = 1024;
  private static final int READ_BUFFER_SIZE = 16;
  private static GcsReadOptions TEST_GCS_READ_OPTIONS =
      GcsReadOptions.builder().setUserProjectId(TEST_PROJECT_ID).build();

  private static final Supplier<ExecutorService> executorServiceSupplier =
      Suppliers.memoize(() -> Executors.newFixedThreadPool(30));
  private final Storage storage = Mockito.spy(LocalStorageHelper.getOptions().getService());
  private final Telemetry telemetry = new Telemetry(ImmutableList.of());

  @Test
  void constructor_nullStorage_throwsNullPointerException() {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();

    NullPointerException e =
        assertThrows(
            NullPointerException.class,
            () ->
                new GcsReadChannel(
                    null, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry));

    assertThat(e).hasMessageThat().isEqualTo("Storage instance cannot be null");
  }

  @Test
  void constructor_itemInfoDoesNotPointToObject_throws() {
    GcsItemId itemId = GcsItemId.builder().setBucketName("test-bucket").build();
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setContentGeneration(0L).build();

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new GcsReadChannel(
                    storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry));

    assertThat(e).hasMessageThat().isEqualTo("Expected Gcs Object but got " + itemInfo.getItemId());
  }

  @Test
  void constructor_itemId_nullStorage_throwsNullPointerException() {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();

    NullPointerException e =
        assertThrows(
            NullPointerException.class,
            () ->
                new GcsReadChannel(
                    null, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry));

    assertThat(e).hasMessageThat().isEqualTo("Storage instance cannot be null");
  }

  @Test
  void constructor_itemId_itemInfoDoesNotPointToObject_throws() {
    GcsItemId itemId = GcsItemId.builder().setBucketName("test-bucket").build();

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new GcsReadChannel(
                    storage, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry));

    assertThat(e).hasMessageThat().isEqualTo("Expected Gcs Object but got " + itemId);
  }

  @Test
  void constructor_nullItemId_throwsNullPointerException() {
    NullPointerException e =
        assertThrows(
            NullPointerException.class,
            () ->
                new GcsReadChannel(
                    storage,
                    (GcsItemId) null,
                    TEST_GCS_READ_OPTIONS,
                    executorServiceSupplier,
                    telemetry));

    assertThat(e).hasMessageThat().isEqualTo("Item id cannot be null");
  }

  @Test
  void constructor_nullItemInfo_throwsNullPointerException() {
    NullPointerException e =
        assertThrows(
            NullPointerException.class,
            () ->
                new GcsReadChannel(
                    storage,
                    (GcsItemInfo) null,
                    TEST_GCS_READ_OPTIONS,
                    executorServiceSupplier,
                    telemetry));

    assertThat(e).hasMessageThat().isEqualTo("Item info cannot be null");
  }

  @Test
  void constructor_withChunkSize_setsChunkSizeOnReadChannel() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(100).setContentGeneration(0L).build();
    GcsReadOptions readOptions =
        GcsReadOptions.builder().setUserProjectId(TEST_PROJECT_ID).setChunkSize(1024).build();
    Storage mockStorage = Mockito.mock(Storage.class);
    ReadChannel mockReadChannel = Mockito.mock(ReadChannel.class);
    Mockito.when(
            mockStorage.reader(Mockito.any(BlobId.class), Mockito.any(BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);

    new GcsReadChannel(mockStorage, itemInfo, readOptions, executorServiceSupplier, telemetry);

    Mockito.verify(mockReadChannel).setChunkSize(1024);
  }

  @Test
  void read_inChunks_fillsBuffersAndAdvancesPosition() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L), objectData);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    ByteBuffer buffer1 = ByteBuffer.allocate(5);
    ByteBuffer buffer2 = ByteBuffer.allocate(6);

    int bytesRead1 = gcsReadChannel.read(buffer1);
    int bytesRead2 = gcsReadChannel.read(buffer2);

    assertThat(bytesRead1).isEqualTo(5);
    assertThat(new String(buffer1.array(), StandardCharsets.UTF_8)).isEqualTo("hello");
    assertThat(bytesRead2).isEqualTo(6);
    assertThat(new String(buffer2.array(), StandardCharsets.UTF_8)).isEqualTo(" world");
    assertThat(gcsReadChannel.position()).isEqualTo(11);
  }

  @Test
  void read_fullObject_fillEntireObjectIntoBuffer() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L), objectData);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    ByteBuffer buffer = ByteBuffer.allocate(objectData.length());

    int bytesRead = gcsReadChannel.read(buffer);

    assertThat(bytesRead).isEqualTo(objectData.length());
    assertThat(new String(buffer.array(), StandardCharsets.UTF_8)).isEqualTo(objectData);
    assertThat(gcsReadChannel.position()).isEqualTo(objectData.length());
  }

  @Test
  void read_withSeek_advancesPositionAndReadsIntoBuffer() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L), objectData);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    gcsReadChannel.position(6);
    ByteBuffer buffer = ByteBuffer.allocate(5);

    int bytesRead = gcsReadChannel.read(buffer);

    assertThat(bytesRead).isEqualTo(5);
    assertThat(new String(buffer.array(), StandardCharsets.UTF_8)).isEqualTo("world");
    assertThat(gcsReadChannel.position()).isEqualTo(11L);
  }

  @Test
  void read_emptyBuffer_returnsZero() throws IOException {
    GcsItemInfo itemInfo = createItemInfoWith(100);
    try (GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry)) {

      ByteBuffer emptyBuffer = ByteBuffer.allocate(0);
      int bytesRead = gcsReadChannel.read(emptyBuffer);

      assertThat(bytesRead).isEqualTo(0);
    }
  }

  @Test
  void read_eof_doesNotAdvancePosition() throws IOException {
    GcsItemInfo itemInfo = createItemInfoWith(100);
    StorageTestUtils.createBlobInStorage(
        storage,
        BlobId.of(
            itemInfo.getItemId().getBucketName(), itemInfo.getItemId().getObjectName().get(), 0L),
        "a".repeat(100));

    try (GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry)) {
      gcsReadChannel.position(100);
      ByteBuffer buffer = ByteBuffer.allocate(10);

      int bytesRead = gcsReadChannel.read(buffer);

      assertThat(bytesRead).isEqualTo(-1);
      assertThat(gcsReadChannel.position()).isEqualTo(100L);
    }
  }

  @Test
  void position_negative_throwsEOFException() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L), objectData);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);

    EOFException e = assertThrows(EOFException.class, () -> gcsReadChannel.position(-1L));

    assertThat(e)
        .hasMessageThat()
        .contains("Invalid seek offset: position value (-1) must be >= 0");
  }

  @Test
  void position_greaterThanSize_throwsEOFException() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L), objectData);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    long size = objectData.length();

    gcsReadChannel.position(size + 1);

    assertThat(gcsReadChannel.position()).isEqualTo(size + 1);
  }

  @Test
  void write_throwsUnsupportedOperationException() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L), objectData);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    ByteBuffer src = ByteBuffer.allocate(10);

    assertThrows(UnsupportedOperationException.class, () -> gcsReadChannel.write(src));
  }

  @Test
  void truncate_throwsUnsupportedOperationException() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L), objectData);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);

    assertThrows(UnsupportedOperationException.class, () -> gcsReadChannel.truncate(5L));
  }

  @Test
  void isOpen_forUnClosedChannel_returnsTrue() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L), objectData);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);

    assertThat(gcsReadChannel.isOpen()).isTrue();
  }

  @Test
  void isOpen_forClosedChannel_returnsFalse() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L), objectData);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    gcsReadChannel.close();

    assertThat(gcsReadChannel.isOpen()).isFalse();
  }

  @Test
  void size_returnsBlobContentLength() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L), objectData);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);

    assertThat(gcsReadChannel.size()).isEqualTo(objectData.length());
  }

  @Test
  void size_whenMetadataNotLoaded_throwsIOException() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    // Do not create the blob in storage to ensure metadata is not loaded
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);

    IOException e = assertThrows(IOException.class, () -> gcsReadChannel.size());
    assertThat(e)
        .hasMessageThat()
        .isEqualTo("ItemInfo is not initialized and no ItemInfoProvider was provided.");
  }

  @Test
  void size_withItemInfoProvider_lazyLoadsMetadata() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(4242).setContentGeneration(123L).build();

    AtomicInteger providerCallCount = new AtomicInteger(0);
    GcsReadChannel.ItemInfoProvider provider =
        (id) -> {
          providerCallCount.incrementAndGet();
          return itemInfo;
        };

    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry, provider);

    // Call size() multiple times, it should load once and return correct size
    assertThat(gcsReadChannel.size()).isEqualTo(4242);
    assertThat(gcsReadChannel.size()).isEqualTo(4242);
    assertThat(providerCallCount.get()).isEqualTo(1);
  }

  @Test
  void size_withItemInfoProvider_notFound_throwsFileNotFoundException() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    AtomicBoolean providerCalled = new AtomicBoolean(false);
    GcsReadChannel.ItemInfoProvider provider =
        (id) -> {
          providerCalled.set(true);
          throw GcsExceptionUtil.createFileNotFoundException(itemId);
        };
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry, provider);

    FileNotFoundException e =
        assertThrows(FileNotFoundException.class, () -> gcsReadChannel.size());
    assertThat(providerCalled.get()).isTrue();
    assertThat(e.getCause()).isInstanceOf(StorageException.class);
    assertThat(((StorageException) e.getCause()).getCode()).isEqualTo(404);
  }

  @Test
  void readVectored_nullThreadPool_throwsNullPointerException() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(100).setContentGeneration(0L).build();
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, Suppliers.memoize(() -> null), telemetry);

    NullPointerException e =
        assertThrows(
            NullPointerException.class,
            () -> gcsReadChannel.readVectored(null, ByteBuffer::allocate));

    assertThat(e).hasMessageThat().isEqualTo("Thread pool must not be null");
  }

  @Test
  void readVectored_rangesNotEligibleForMerging_readsRanges() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world,this is a test string for vectored read.";
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(objectData.length()).build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get()), objectData);
    GcsVectoredReadOptions vectoredReadOptions =
        GcsVectoredReadOptions.builder().setMaxMergeGap(1).setMaxMergeSize(1).build();
    GcsReadOptions readOptions =
        TEST_GCS_READ_OPTIONS.toBuilder().setGcsVectoredReadOptions(vectoredReadOptions).build();
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);
    List<BlobSourceOption> sourceOptions = Lists.newArrayList();
    BlobId blobId = BlobId.of(itemId.getBucketName(), itemId.getObjectName().get());
    // "hello", "this", "test string"
    ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5, 12L, 4, 22L, 11));

    gcsReadChannel.readVectored(ranges, ByteBuffer::allocate);

    assertThat(getGcsObjectRangeData(ranges.get(0))).isEqualTo("hello");
    assertThat(getGcsObjectRangeData(ranges.get(1))).isEqualTo("this");
    assertThat(getGcsObjectRangeData(ranges.get(2))).isEqualTo("test string");
    sourceOptions.add(BlobSourceOption.userProject(TEST_PROJECT_ID));
    Mockito.verify(storage, Mockito.times(4))
        .reader(blobId, sourceOptions.toArray(new BlobSourceOption[0]));
  }

  @Test
  void readVectored_rangesCanBeMerged_readsRanges()
      throws IOException, ExecutionException, InterruptedException {

    AtomicLong totalBytesReadFromMetrics = new AtomicLong(0L);
    GcsVectoredReadOptions vectoredReadOptions =
        GcsVectoredReadOptions.builder().setMaxMergeGap(10).build();
    List<BlobSourceOption> sourceOptions = Lists.newArrayList();
    sourceOptions.add(BlobSourceOption.userProject(TEST_PROJECT_ID));
    GcsReadOptions readOptions =
        TEST_GCS_READ_OPTIONS.toBuilder().setGcsVectoredReadOptions(vectoredReadOptions).build();
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName("test-bucket")
            .setObjectName("test-object")
            .setContentGeneration(0L)
            .build();
    String objectData = "hello world,this is a test string for vectored read."; // length 55
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();
    BlobId blobId = BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L);
    StorageTestUtils.createBlobInStorage(storage, blobId, objectData);
    CountDownLatch latch = new CountDownLatch(2);
    OperationListener listener =
        new OperationListener() {
          @Override
          public void onOperationStart(Operation operation) {}

          @Override
          public void onOperationEnd(Operation operation, Map<MetricKey, Long> metrics) {
            if (operation.getName().equals("VECTORED_READ")) {
              totalBytesReadFromMetrics.addAndGet(
                  metrics.getOrDefault(
                      MetricKey.builder().setMetric(Metric.READ_BYTES).build(), 0L));
              latch.countDown();
            }
          }
        };
    Telemetry telemetry = new Telemetry(Collections.singletonList(listener));
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);
    // "hello", "world", "this", "string", "vectored"
    ImmutableList<GcsObjectRange> ranges =
        createRanges(ImmutableMap.of(0L, 5, 6L, 5, 12L, 4, 27L, 6, 38L, 8));

    gcsReadChannel.readVectored(ranges, ByteBuffer::allocate);

    assertThat(getGcsObjectRangeData(ranges.get(0))).isEqualTo("hello");
    assertThat(getGcsObjectRangeData(ranges.get(1))).isEqualTo("world");
    assertThat(getGcsObjectRangeData(ranges.get(2))).isEqualTo("this");
    assertThat(getGcsObjectRangeData(ranges.get(3))).isEqualTo("string");
    assertThat(getGcsObjectRangeData(ranges.get(4))).isEqualTo("vectored");

    assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
    Mockito.verify(storage, Mockito.times(3))
        .reader(
            BlobId.of(itemId.getBucketName(), itemId.getObjectName().get()),
            sourceOptions.toArray(new BlobSourceOption[0]));
    assertThat(totalBytesReadFromMetrics.get()).isEqualTo(35L);

    // Clean up.

    gcsReadChannel.close();
  }

  @Test
  void prefetchVectored_overlappingRanges_doesNotMergeOrShareBackingBuffer() throws Exception {
    try (GcsReadChannel gcsReadChannel =
        createDirectExecutorChannel("hello world", new RecordingOperationListener())) {
      ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5, 3L, 8));

      gcsReadChannel.prefetchVectored(ranges, ByteBuffer::allocate);

      ByteBuffer first = ranges.get(0).getByteBufferFuture().get();
      ByteBuffer second = ranges.get(1).getByteBufferFuture().get();
      assertThat(first.capacity()).isEqualTo(5);
      assertThat(second.capacity()).isEqualTo(8);
      assertThat(StandardCharsets.UTF_8.decode(first.duplicate()).toString()).isEqualTo("hello");
      assertThat(StandardCharsets.UTF_8.decode(second.duplicate()).toString())
          .isEqualTo("lo world");
    }
  }

  @Test
  void prefetchVectored_recordsPrefetchVectoredReadOperation() throws IOException {
    List<String> operations = Lists.newCopyOnWriteArrayList();
    OperationListener operationNameRecorder =
        new OperationListener() {
          @Override
          public void onOperationStart(Operation operation) {
            operations.add(operation.getName());
          }

          @Override
          public void onOperationEnd(Operation operation, Map<MetricKey, Long> metrics) {}
        };
    try (GcsReadChannel gcsReadChannel =
        createDirectExecutorChannel("hello world", operationNameRecorder)) {

      gcsReadChannel.prefetchVectored(createRanges(ImmutableMap.of(0L, 3)), ByteBuffer::allocate);

      assertThat(operations)
          .containsExactly(
              GcsAnalyticsCoreTelemetryConstants.Operation.PREFETCH_VECTORED_READ.name());
    }
  }

  @Test
  void prefetchVectored_channelClosed_throwsClosedChannelExceptionAndFailsRanges()
      throws Exception {
    GcsReadChannel gcsReadChannel =
        createDirectExecutorChannel("hello world", new RecordingOperationListener());
    ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5));
    gcsReadChannel.close();
    Mockito.clearInvocations(storage);

    assertThrows(
        ClosedChannelException.class,
        () -> gcsReadChannel.prefetchVectored(ranges, ByteBuffer::allocate));

    ExecutionException failure =
        assertThrows(ExecutionException.class, () -> ranges.get(0).getByteBufferFuture().get());
    assertThat(failure).hasCauseThat().isInstanceOf(ClosedChannelException.class);
    Mockito.verify(storage, Mockito.never())
        .reader(Mockito.any(BlobId.class), Mockito.any(BlobSourceOption[].class));
  }

  @Test
  void prefetchVectored_closedWhileTaskQueued_abortsWithoutOpeningReadChannel() throws Exception {
    GcsItemInfo itemInfo = createItemInfoWith(11);
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(TEST_BUCKET, TEST_OBJECT), "hello world");
    List<Runnable> queuedTasks = new ArrayList<>();
    ExecutorService queueingExecutor =
        new AbstractExecutorService() {
          @Override
          public void execute(Runnable command) {
            queuedTasks.add(command);
          }

          @Override
          public void shutdown() {}

          @Override
          public List<Runnable> shutdownNow() {
            return Collections.emptyList();
          }

          @Override
          public boolean isShutdown() {
            return false;
          }

          @Override
          public boolean isTerminated() {
            return false;
          }

          @Override
          public boolean awaitTermination(long timeout, TimeUnit unit) {
            return true;
          }
        };
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, () -> queueingExecutor, telemetry);
    ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5));
    Mockito.clearInvocations(storage);

    gcsReadChannel.prefetchVectored(ranges, ByteBuffer::allocate);
    gcsReadChannel.close();
    queuedTasks.forEach(Runnable::run);

    ExecutionException failure =
        assertThrows(ExecutionException.class, () -> ranges.get(0).getByteBufferFuture().get());
    assertThat(failure).hasCauseThat().isInstanceOf(IOException.class);
    assertThat(failure.getCause()).hasCauseThat().isInstanceOf(ClosedChannelException.class);
    Mockito.verify(storage, Mockito.never())
        .reader(Mockito.any(BlobId.class), Mockito.any(BlobSourceOption[].class));
  }

  @Test
  void prefetchVectored_concurrentClose_completesOrFailsEveryRangeCleanly() throws Exception {
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      for (int i = 0; i < 20; i++) {
        GcsReadChannel gcsReadChannel =
            createDirectExecutorChannel("hello world", new RecordingOperationListener());
        ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5));
        CountDownLatch start = new CountDownLatch(1);
        Future<?> prefetch =
            pool.submit(
                () -> {
                  assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                  try {
                    gcsReadChannel.prefetchVectored(ranges, ByteBuffer::allocate);
                  } catch (ClosedChannelException expected) {
                    assertThat(ranges.get(0).getByteBufferFuture().isCompletedExceptionally())
                        .isTrue();
                  }
                  return null;
                });
        Future<?> close =
            pool.submit(
                () -> {
                  assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                  gcsReadChannel.close();
                  return null;
                });

        start.countDown();
        prefetch.get(5, TimeUnit.SECONDS);
        close.get(5, TimeUnit.SECONDS);

        CompletableFuture<ByteBuffer> future = ranges.get(0).getByteBufferFuture();
        assertThat(future.isDone()).isTrue();
        assertThat(gcsReadChannel.isOpen()).isFalse();
      }
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void prefetchVectored_allRangesCanceled_sendsNoRequest() throws IOException {
    try (GcsReadChannel gcsReadChannel =
        createDirectExecutorChannel("hello world", new RecordingOperationListener())) {
      ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5));
      ranges.get(0).getByteBufferFuture().cancel(/* mayInterruptIfRunning= */ false);
      Mockito.clearInvocations(storage);

      gcsReadChannel.prefetchVectored(ranges, ByteBuffer::allocate);

      Mockito.verify(storage, Mockito.never())
          .reader(Mockito.any(BlobId.class), Mockito.any(BlobSourceOption[].class));
    }
  }

  @Test
  void prefetchVectored_allocatorThrowsError_failsTheRange() throws IOException {
    try (GcsReadChannel gcsReadChannel =
        createDirectExecutorChannel("hello world", new RecordingOperationListener())) {
      ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5));
      IntFunction<ByteBuffer> failingAllocator =
          length -> {
            throw new OutOfMemoryError("simulated");
          };

      assertThrows(
          OutOfMemoryError.class, () -> gcsReadChannel.prefetchVectored(ranges, failingAllocator));

      assertThat(ranges.get(0).getByteBufferFuture().isCompletedExceptionally()).isTrue();
    }
  }

  @Test
  void prefetchVectored_withPrioritizedExecutor_submitsAtLowPriorityAndPromotesOnDemand()
      throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(11).setContentGeneration(0L).build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(TEST_BUCKET, TEST_OBJECT), "hello world");
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(2, 1);
    CountDownLatch lowSlotHeld = new CountDownLatch(1);
    CountDownLatch releaseLowSlot = new CountDownLatch(1);
    CompletableFuture<Void> blockerFuture = new CompletableFuture<>();
    ImmutableList<GcsObjectRange> prefetchRanges = createRanges(ImmutableMap.of(0L, 5));
    ImmutableList<GcsObjectRange> foregroundRanges = createRanges(ImmutableMap.of(6L, 5));

    try (GcsReadChannel gcsReadChannel =
        new GcsReadChannel(storage, itemInfo, TEST_GCS_READ_OPTIONS, () -> executor, telemetry)) {
      executor.submitLowPriority(
          new AbortableTask() {
            @Override
            public void run() {
              lowSlotHeld.countDown();
              try {
                releaseLowSlot.await();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              blockerFuture.complete(null);
            }

            @Override
            public void abort(Throwable cause) {
              blockerFuture.completeExceptionally(cause);
            }
          },
          blockerFuture);
      assertThat(lowSlotHeld.await(5, TimeUnit.SECONDS)).isTrue();

      gcsReadChannel.prefetchVectored(prefetchRanges, ByteBuffer::allocate);
      // Foreground read runs immediately on the free thread while the prefetch waits for a slot.
      gcsReadChannel.readVectored(foregroundRanges, ByteBuffer::allocate);
      ByteBuffer fgBuffer = foregroundRanges.get(0).getByteBufferFuture().get(5, TimeUnit.SECONDS);
      assertThat(StandardCharsets.UTF_8.decode(fgBuffer.duplicate()).toString()).isEqualTo("world");
      assertThat(prefetchRanges.get(0).getByteBufferFuture().isDone()).isFalse();

      // Promoting moves the queued prefetch onto the foreground thread even while low slot is held.
      gcsReadChannel.promotePrefetch(prefetchRanges.get(0));
      ByteBuffer promotedBuffer =
          prefetchRanges.get(0).getByteBufferFuture().get(5, TimeUnit.SECONDS);
      assertThat(StandardCharsets.UTF_8.decode(promotedBuffer.duplicate()).toString())
          .isEqualTo("hello");
    } finally {
      releaseLowSlot.countDown();
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  void promotePrefetch_nullRange_throwsNullPointerException() throws IOException {
    try (GcsReadChannel gcsReadChannel =
        createDirectExecutorChannel("hello world", new RecordingOperationListener())) {
      assertThrows(NullPointerException.class, () -> gcsReadChannel.promotePrefetch(null));
    }
  }

  @Test
  void promotePrefetch_withNonPrioritizedExecutor_isNoOp() throws IOException {
    try (GcsReadChannel gcsReadChannel =
        createDirectExecutorChannel("hello world", new RecordingOperationListener())) {
      GcsObjectRange range = createRanges(ImmutableMap.of(0L, 5)).get(0);

      gcsReadChannel.promotePrefetch(range);

      assertThat(range.getByteBufferFuture().isDone()).isFalse();
    }
  }

  @Test
  void prefetchVectored_withShutdownPrioritizedExecutor_failsRangeFuture() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(11).setContentGeneration(0L).build();
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(2, 1);
    executor.shutdown();
    ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5));

    try (GcsReadChannel gcsReadChannel =
        new GcsReadChannel(storage, itemInfo, TEST_GCS_READ_OPTIONS, () -> executor, telemetry)) {
      gcsReadChannel.prefetchVectored(ranges, ByteBuffer::allocate);

      ExecutionException exception =
          assertThrows(
              ExecutionException.class,
              () -> ranges.get(0).getByteBufferFuture().get(5, TimeUnit.SECONDS));
      assertThat(exception).hasCauseThat().isInstanceOf(IOException.class);
      assertThat(exception.getCause())
          .hasCauseThat()
          .isInstanceOf(RejectedExecutionException.class);
    }
  }

  @Test
  void readVectored_abortCalledTwiceOnQueuedTask_isIdempotent() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(11).setContentGeneration(0L).build();
    List<Runnable> capturedTasks = new ArrayList<>();
    ExecutorService capturingExecutor =
        new AbstractExecutorService() {
          @Override
          public void execute(Runnable command) {
            capturedTasks.add(command);
          }

          @Override
          public void shutdown() {}

          @Override
          public List<Runnable> shutdownNow() {
            return Collections.emptyList();
          }

          @Override
          public boolean isShutdown() {
            return false;
          }

          @Override
          public boolean isTerminated() {
            return false;
          }

          @Override
          public boolean awaitTermination(long timeout, TimeUnit unit) {
            return true;
          }
        };
    ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5));
    IOException firstCause = new IOException("first");
    IOException secondCause = new IOException("second");

    try (GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, () -> capturingExecutor, telemetry)) {
      gcsReadChannel.readVectored(ranges, ByteBuffer::allocate);
      assertThat(capturedTasks).hasSize(1);
      AbortableTask abortable = (AbortableTask) capturedTasks.get(0);

      abortable.abort(firstCause);
      abortable.abort(secondCause);

      ExecutionException exception =
          assertThrows(
              ExecutionException.class,
              () -> ranges.get(0).getByteBufferFuture().get(5, TimeUnit.SECONDS));
      assertThat(exception.getCause()).hasCauseThat().isSameInstanceAs(firstCause);
    }
  }

  private GcsReadChannel createDirectExecutorChannel(String objectData, OperationListener listener)
      throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(objectData.length()).build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get()), objectData);
    return new GcsReadChannel(
        storage,
        itemInfo,
        TEST_GCS_READ_OPTIONS,
        Suppliers.ofInstance(MoreExecutors.newDirectExecutorService()),
        new Telemetry(ImmutableList.of(listener)));
  }

  @Test
  void readVectored_allocationError_completesFuturesExceptionally() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L), objectData);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5));
    IntFunction<ByteBuffer> badAllocator =
        size -> {
          throw new RuntimeException("Allocation failed");
        };

    gcsReadChannel.readVectored(ranges, badAllocator);

    ExecutionException e =
        assertThrows(ExecutionException.class, () -> ranges.get(0).getByteBufferFuture().get());
    assertThat(e).hasCauseThat().isInstanceOf(IOException.class);
    assertThat(e).hasCauseThat().hasMessageThat().contains("Error while populating childRange");
    assertThat(e.getCause().getCause()).isInstanceOf(RuntimeException.class);
    assertThat(e.getCause().getCause()).hasMessageThat().isEqualTo("Allocation failed");
  }

  @Test
  void readVectored_combinedRange_partialFirstRead_readsFully() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "abcdefghijklmnopqrstuvwxyz";
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L), objectData);

    Storage mockStorage = Mockito.mock(Storage.class);
    ReadChannel mockReadChannel = Mockito.mock(ReadChannel.class);
    Mockito.when(
            mockStorage.reader(Mockito.any(BlobId.class), Mockito.any(BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);

    byte[] dataBytes = objectData.getBytes(StandardCharsets.UTF_8);
    var ref =
        new Object() {
          int callCount = 0;
        };

    Mockito.when(mockReadChannel.read(Mockito.any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              ByteBuffer buffer = invocation.getArgument(0);
              if (ref.callCount == 0) {
                // Return 1 byte on the first call
                buffer.put(dataBytes, 0, 1);
                ref.callCount++;
                return 1;
              } else {
                // Return the rest on the second call
                int remaining = buffer.remaining();
                buffer.put(dataBytes, 1, remaining);
                return remaining;
              }
            });

    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    GcsObjectRange range1 = createRange(0, 10);
    ImmutableList<GcsObjectRange> ranges = ImmutableList.of(range1);
    gcsReadChannel.readVectored(ranges, ByteBuffer::allocate);

    assertThat(getGcsObjectRangeData(range1)).isEqualTo("abcdefghij");
  }

  @Test
  void readVectored_eofReachedBeforeFullyRead_completesExceptionally() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "abcde";
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L), objectData);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReadChannel mockReadChannel = Mockito.mock(ReadChannel.class);
    Mockito.when(
            mockStorage.reader(Mockito.any(BlobId.class), Mockito.any(BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    byte[] dataBytes = objectData.getBytes(StandardCharsets.UTF_8);
    AtomicInteger callCount = new AtomicInteger(0);
    Mockito.when(mockReadChannel.read(Mockito.any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              ByteBuffer buffer = invocation.getArgument(0);
              if (callCount.get() == 0) {
                // Return 5 bytes on the first call
                buffer.put(dataBytes, 0, 5);
                callCount.incrementAndGet();
                return 5;
              } else {
                // Return EOF on the second call
                return -1;
              }
            });
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    // Request 10 bytes, but only 5 are returned before EOF
    GcsObjectRange range1 = createRange(0, 10);
    ImmutableList<GcsObjectRange> ranges = ImmutableList.of(range1);

    gcsReadChannel.readVectored(ranges, ByteBuffer::allocate);
    gcsReadChannel.close();

    ExecutionException e =
        assertThrows(ExecutionException.class, () -> range1.getByteBufferFuture().get());
    assertThat(e).hasCauseThat().isInstanceOf(IOException.class);
    assertThat(e).hasCauseThat().hasMessageThat().contains("Error while populating childRange");
    assertThat(e.getCause().getCause()).isInstanceOf(EOFException.class);
    assertThat(e.getCause().getCause())
        .hasMessageThat()
        .contains("EOF reached while reading combinedObjectRange");
  }

  @Test
  void position_doesNotSeekImmediately() throws IOException {
    GcsItemInfo itemInfo = createItemInfoWith(100);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReadChannel mockSdkReadChannel = Mockito.mock(ReadChannel.class);
    Mockito.when(
            mockStorage.reader(Mockito.any(BlobId.class), Mockito.any(BlobSourceOption[].class)))
        .thenReturn(mockSdkReadChannel);
    Mockito.when(mockSdkReadChannel.isOpen()).thenReturn(true);

    try (GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry)) {
      gcsReadChannel.position(10);

      Mockito.verify(mockSdkReadChannel, Mockito.never()).seek(Mockito.anyLong());
    }
  }

  @Test
  void close_calledTwice_closesOnlyOnce() throws IOException {
    GcsItemInfo itemInfo = createItemInfoWith(100);
    StorageTestUtils.createBlobInStorage(
        storage,
        BlobId.of(
            itemInfo.getItemId().getBucketName(), itemInfo.getItemId().getObjectName().get(), 0L),
        "a".repeat(100));
    FakeGcsReadChannel gcsReadChannel =
        new FakeGcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    TrackingReadStrategy strategy = gcsReadChannel.getTrackingReadStrategy();

    gcsReadChannel.close();
    gcsReadChannel.close();

    assertThat(strategy.getCloseCalls()).isEqualTo(1);
  }

  @Test
  void position_onClosedChannel_throwsClosedChannelException() throws IOException {
    GcsItemInfo itemInfo = createItemInfoWith(100);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    gcsReadChannel.close();

    assertThrows(ClosedChannelException.class, () -> gcsReadChannel.position());
  }

  @Test
  void positionLong_onClosedChannel_throwsClosedChannelException() throws IOException {
    GcsItemInfo itemInfo = createItemInfoWith(100);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    gcsReadChannel.close();

    assertThrows(ClosedChannelException.class, () -> gcsReadChannel.position(10));
  }

  @Test
  void read_onClosedChannel_throwsClosedChannelException() throws IOException {
    GcsItemInfo itemInfo = createItemInfoWith(100);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    gcsReadChannel.close();
    ByteBuffer buffer = ByteBuffer.allocate(10);

    ClosedChannelException e =
        assertThrows(ClosedChannelException.class, () -> gcsReadChannel.read(buffer));

    assertThat(e).isInstanceOf(ClosedChannelException.class);
  }

  @Test
  void read_unexpectedEof_throwsIOException() throws IOException {
    GcsItemInfo itemInfo = createItemInfoWith(100);
    GcsReadOptions readOptions =
        GcsReadOptions.builder()
            .setUserProjectId(TEST_PROJECT_ID)
            .setFileAccessPattern(FileAccessPattern.RANDOM)
            .build();
    try (FakeGcsReadChannel gcsReadChannel =
        new FakeGcsReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry) {
          @Override
          protected ReadStrategy createReadStrategy(
              Storage storage, GcsItemId itemId, GcsReadOptions readOptions, GcsItemInfo itemInfo)
              throws IOException {
            ReadStrategy strategy =
                super.createReadStrategy(storage, itemId, readOptions, itemInfo);
            ((TrackingReadStrategy) strategy).setEofAtCall(1);
            return strategy;
          }
        }) {
      ByteBuffer buffer = ByteBuffer.allocate(50);

      IOException e = assertThrows(IOException.class, () -> gcsReadChannel.read(buffer));

      assertThat(e)
          .hasMessageThat()
          .contains("Received end of stream signal before all requestedBytes were received");
    }
  }

  @Test
  void constructor_createReadStrategyThrowsIOException_propagatesException() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(100).setContentGeneration(0L).build();

    RuntimeException e =
        assertThrows(
            RuntimeException.class,
            () ->
                new GcsReadChannel(
                    storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry) {
                  @Override
                  protected ReadStrategy createReadStrategy(
                      Storage storage,
                      GcsItemId itemId,
                      GcsReadOptions readOptions,
                      GcsItemInfo itemInfo) {
                    throw new RuntimeException("Simulated IO error");
                  }
                });

    assertThat(e).hasMessageThat().isEqualTo("Simulated IO error");
  }

  @Test
  void createReadStrategy_randomAccessPattern_returnsRandomReadStrategy() throws IOException {
    GcsItemInfo itemInfo = createItemInfoWith(100);
    GcsReadOptions readOptions =
        GcsReadOptions.builder()
            .setUserProjectId(TEST_PROJECT_ID)
            .setFileAccessPattern(FileAccessPattern.RANDOM)
            .build();

    try (FakeGcsReadChannel gcsReadChannel =
        new FakeGcsReadChannel(
            storage, itemInfo, readOptions, executorServiceSupplier, telemetry)) {
      ReadStrategy strategy = gcsReadChannel.getTrackingReadStrategy().getDelegate();

      assertThat(strategy).isInstanceOf(AdaptiveReadStrategy.class);
      assertThat(((AdaptiveReadStrategy) strategy).getDelegateStrategy())
          .isInstanceOf(RandomReadStrategy.class);
    }
  }

  @Test
  void createReadStrategy_sequentialAccessPattern_returnsSequentialReadStrategy()
      throws IOException {
    GcsItemInfo itemInfo = createItemInfoWith(100);
    GcsReadOptions readOptions =
        GcsReadOptions.builder()
            .setUserProjectId(TEST_PROJECT_ID)
            .setFileAccessPattern(FileAccessPattern.SEQUENTIAL)
            .build();

    try (FakeGcsReadChannel gcsReadChannel =
        new FakeGcsReadChannel(
            storage, itemInfo, readOptions, executorServiceSupplier, telemetry)) {
      ReadStrategy strategy = gcsReadChannel.getTrackingReadStrategy().getDelegate();

      assertThat(strategy).isInstanceOf(AdaptiveReadStrategy.class);
      assertThat(((AdaptiveReadStrategy) strategy).getDelegateStrategy())
          .isInstanceOf(SequentialReadStrategy.class);
    }
  }

  @Test
  void read_unexpectedEof_withItemInfo_verifiesSizeInMessage() throws IOException {
    GcsItemInfo itemInfo = createItemInfoWith(100);
    GcsReadOptions readOptions =
        GcsReadOptions.builder()
            .setUserProjectId(TEST_PROJECT_ID)
            .setFileAccessPattern(FileAccessPattern.RANDOM)
            .build();
    ByteBuffer buffer = ByteBuffer.allocate(50);

    try (FakeGcsReadChannel gcsReadChannel =
        new FakeGcsReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry) {
          @Override
          protected ReadStrategy createReadStrategy(
              Storage storage, GcsItemId itemId, GcsReadOptions readOptions, GcsItemInfo itemInfo)
              throws IOException {
            ReadStrategy strategy =
                super.createReadStrategy(storage, itemId, readOptions, itemInfo);
            ((TrackingReadStrategy) strategy).setEofAtCall(1);
            return strategy;
          }
        }) {

      IOException e = assertThrows(IOException.class, () -> gcsReadChannel.read(buffer));

      assertThat(e).hasMessageThat().contains("size: 100");
    }
  }

  @Test
  void read_withoutItemInfo_extractsMetadataViaReflection() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    StorageObject storageObject =
        new StorageObject().setSize(BigInteger.valueOf(objectData.length())).setGeneration(123L);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    Mockito.when(mockReadChannel.read(Mockito.any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              ByteBuffer buf = invocation.getArgument(0);
              if (!buf.hasRemaining()) {
                return -1;
              }
              int bytesToRead = Math.min(buf.remaining(), 5);
              buf.position(buf.position() + bytesToRead);
              return bytesToRead;
            });
    Mockito.when(mockReadChannel.getStorageObject()).thenReturn(storageObject);

    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    ByteBuffer buffer = ByteBuffer.allocate(5);
    gcsReadChannel.read(buffer);

    assertThat(gcsReadChannel.size()).isEqualTo(objectData.length());
  }

  @Test
  void size_withoutItemInfo_extractsMetadataViaReflection() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    StorageObject storageObject =
        new StorageObject().setSize(BigInteger.valueOf(objectData.length())).setGeneration(123L);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    Mockito.when(mockReadChannel.getStorageObject()).thenReturn(storageObject);

    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);

    assertThat(gcsReadChannel.size()).isEqualTo(objectData.length());
    assertThat(gcsReadChannel.getItemInfo().getContentGeneration()).isEqualTo(Optional.of(123L));
  }

  @Test
  void size_withoutItemInfo_generationZero_extractsMetadataViaReflection() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    StorageObject storageObject =
        new StorageObject().setSize(BigInteger.valueOf(objectData.length())).setGeneration(0L);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    Mockito.when(mockReadChannel.getStorageObject()).thenReturn(storageObject);

    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);

    assertThat(gcsReadChannel.size()).isEqualTo(objectData.length());
    assertThat(gcsReadChannel.getItemInfo().getContentGeneration()).isEqualTo(Optional.of(0L));
  }

  @Test
  void readVectored_withoutItemInfo_extractsMetadataViaReflection() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    StorageObject storageObject =
        new StorageObject().setSize(BigInteger.valueOf(objectData.length())).setGeneration(123L);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    Mockito.when(mockReadChannel.read(Mockito.any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              ByteBuffer buf = invocation.getArgument(0);
              if (!buf.hasRemaining()) {
                return -1;
              }
              int bytesToRead = Math.min(buf.remaining(), objectData.length());
              buf.put(objectData.substring(0, bytesToRead).getBytes(StandardCharsets.UTF_8));
              return bytesToRead;
            });
    Mockito.when(mockReadChannel.getStorageObject()).thenReturn(storageObject);

    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5));

    gcsReadChannel.readVectored(ranges, ByteBuffer::allocate);

    assertThat(getGcsObjectRangeData(ranges.get(0))).isEqualTo("hello");
    assertThat(gcsReadChannel.getItemInfo()).isNotNull();
    assertThat(gcsReadChannel.getItemInfo().getSize()).isEqualTo(objectData.length());
  }

  @Test
  void readVectored_allocationReturnsNull_completesFuturesExceptionally() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L), objectData);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5));

    gcsReadChannel.readVectored(ranges, size -> null);

    ExecutionException e =
        assertThrows(ExecutionException.class, () -> ranges.get(0).getByteBufferFuture().get());
    assertThat(e).hasCauseThat().isInstanceOf(IOException.class);
    assertThat(e).hasCauseThat().hasMessageThat().contains("Error while populating childRange");
    assertThat(e.getCause().getCause()).isInstanceOf(IllegalArgumentException.class);
    assertThat(e.getCause().getCause())
        .hasMessageThat()
        .contains("Buffer allocation returned null for combinedObjectRange");
  }

  @Test
  void readVectored_zeroLengthRange_completesEmptyWithoutOpeningReader() throws Exception {
    GcsItemInfo itemInfo = createItemInfoWith(11);
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(TEST_BUCKET, TEST_OBJECT, 0L), "hello world");
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    GcsObjectRange tailRange = createRange(/* offset= */ 11, /* length= */ 0);
    // The constructor eagerly opens one (lazy) SDK reader; only count readers opened from here on.
    Mockito.clearInvocations(storage);

    gcsReadChannel.readVectored(ImmutableList.of(tailRange), ByteBuffer::allocate);

    assertThat(tailRange.getByteBufferFuture().get().remaining()).isEqualTo(0);
    Mockito.verify(storage, Mockito.never())
        .reader(Mockito.any(BlobId.class), Mockito.any(BlobSourceOption[].class));
  }

  @Test
  void readVectored_zeroLengthRangeBetweenMergeableRanges_doesNotDisturbMerge() throws Exception {
    GcsItemInfo itemInfo = createItemInfoWith(11);
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(TEST_BUCKET, TEST_OBJECT, 0L), "hello world");
    GcsReadOptions readOptions =
        TEST_GCS_READ_OPTIONS.toBuilder()
            .setGcsVectoredReadOptions(GcsVectoredReadOptions.builder().setMaxMergeGap(10).build())
            .build();
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);
    GcsObjectRange hello = createRange(0, 5);
    GcsObjectRange empty = createRange(5, 0);
    GcsObjectRange world = createRange(6, 5);
    Mockito.clearInvocations(storage);

    gcsReadChannel.readVectored(ImmutableList.of(hello, empty, world), ByteBuffer::allocate);

    assertThat(getGcsObjectRangeData(hello)).isEqualTo("hello");
    assertThat(getGcsObjectRangeData(empty)).isEmpty();
    assertThat(getGcsObjectRangeData(world)).isEqualTo("world");
    Mockito.verify(storage, Mockito.times(1))
        .reader(Mockito.any(BlobId.class), Mockito.any(BlobSourceOption[].class));
  }

  @Test
  void readVectored_negativeOffsetRange_failsRangeWithEofException() throws Exception {
    GcsItemInfo itemInfo = createItemInfoWith(11);
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(TEST_BUCKET, TEST_OBJECT, 0L), "hello world");
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    GcsObjectRange negative = createRange(/* offset= */ -5, /* length= */ 5);
    Mockito.clearInvocations(storage);

    gcsReadChannel.readVectored(ImmutableList.of(negative), ByteBuffer::allocate);

    ExecutionException e =
        assertThrows(ExecutionException.class, () -> negative.getByteBufferFuture().get());
    assertThat(e).hasCauseThat().isInstanceOf(EOFException.class);
    assertThat(e)
        .hasCauseThat()
        .hasMessageThat()
        .contains("Invalid seek offset: position value (-5) must be >= 0");
    Mockito.verify(storage, Mockito.never())
        .reader(Mockito.any(BlobId.class), Mockito.any(BlobSourceOption[].class));
  }

  private GcsItemInfo createItemInfoWith(long size) {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    return GcsItemInfo.builder().setItemId(itemId).setSize(size).setContentGeneration(0L).build();
  }

  private GcsObjectRange createRange(long offset, int length) {
    return GcsObjectRange.builder()
        .setOffset(offset)
        .setLength(length)
        .setByteBufferFuture(new CompletableFuture<>())
        .build();
  }

  private ImmutableList<GcsObjectRange> createRanges(
      ImmutableMap<Long, Integer> offsetToLengthMap) {
    return offsetToLengthMap.entrySet().stream()
        .map(entry -> createRange(entry.getKey(), entry.getValue()))
        .collect(ImmutableList.toImmutableList());
  }

  @Test
  void size_concurrentCalls_extractsMetadataOnce() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    StorageObject storageObject =
        new StorageObject().setSize(BigInteger.valueOf(objectData.length())).setGeneration(123L);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);

    // Controlled latency to ensure concurrent queueing
    AtomicInteger reflectionCount = new AtomicInteger(0);
    Mockito.when(mockReadChannel.getStorageObject())
        .thenAnswer(
            invocation -> {
              reflectionCount.incrementAndGet();
              Thread.sleep(100);
              return storageObject;
            });

    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);

    // Call size() concurrently from two threads
    CompletableFuture<Long> sizeFuture1 =
        CompletableFuture.supplyAsync(
            () -> {
              try {
                return gcsReadChannel.size();
              } catch (IOException e) {
                throw new RuntimeException(e);
              }
            },
            executorServiceSupplier.get());

    CompletableFuture<Long> sizeFuture2 =
        CompletableFuture.supplyAsync(
            () -> {
              try {
                return gcsReadChannel.size();
              } catch (IOException e) {
                throw new RuntimeException(e);
              }
            },
            executorServiceSupplier.get());

    long size1 = sizeFuture1.get();
    long size2 = sizeFuture2.get();

    assertThat(size1).isEqualTo(objectData.length());
    assertThat(size2).isEqualTo(objectData.length());
    assertThat(reflectionCount.get()).isEqualTo(1);
  }

  @Test
  void size_withoutItemInfo_generationNull_extractsMetadataWithoutGeneration() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    StorageObject storageObject =
        new StorageObject().setSize(BigInteger.valueOf(objectData.length())); // generation is null
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    Mockito.when(mockReadChannel.getStorageObject()).thenReturn(storageObject);

    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);

    assertThat(gcsReadChannel.size()).isEqualTo(objectData.length());
    assertThat(gcsReadChannel.getItemInfo().getContentGeneration()).isEqualTo(Optional.empty());
  }

  @Test
  void size_withoutItemInfo_generationNull_itemIdHasGeneration_retainsItemIdGeneration()
      throws IOException {
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName("test-bucket")
            .setObjectName("test-object")
            .setContentGeneration(123L)
            .build();
    String objectData = "hello world";
    StorageObject storageObject =
        new StorageObject().setSize(BigInteger.valueOf(objectData.length())); // generation is null
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    Mockito.when(mockReadChannel.getStorageObject()).thenReturn(storageObject);

    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);

    assertThat(gcsReadChannel.size()).isEqualTo(objectData.length());
    assertThat(gcsReadChannel.getItemInfo().getContentGeneration()).isEqualTo(Optional.of(123L));
  }

  @Test
  void size_pinnedItemId_providerReturnsMismatchedGeneration_throwsIOExceptionAndPreservesPin()
      throws IOException {
    GcsItemId mismatchedItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(2L)
            .build();
    GcsItemInfo mismatchedInfo =
        GcsItemInfo.builder()
            .setItemId(mismatchedItemId)
            .setSize(11L)
            .setContentGeneration(2L)
            .build();

    assertPinnedProviderRejectionPreservesPin(mismatchedInfo);
  }

  @Test
  void size_pinnedItemId_providerReturnsEmptyGeneration_throwsIOExceptionAndPreservesPin()
      throws IOException {
    GcsItemId unversionedItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    GcsItemInfo unversionedInfo =
        GcsItemInfo.builder().setItemId(unversionedItemId).setSize(11L).build();

    assertPinnedProviderRejectionPreservesPin(unversionedInfo);
  }

  @Test
  void
      size_pinnedItemId_providerReturnsMismatchedItemIdGeneration_throwsIOExceptionAndPreservesPin()
          throws IOException {
    GcsItemId mismatchedItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(2L)
            .build();
    GcsItemInfo inconsistentInfo =
        GcsItemInfo.builder()
            .setItemId(mismatchedItemId)
            .setSize(11L)
            .setContentGeneration(1L)
            .build();

    assertPinnedProviderRejectionPreservesPin(inconsistentInfo);
  }

  @Test
  void constructor_negativeContentGeneration_throwsIllegalArgumentException() {
    GcsItemId negativeGenItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(-1L)
            .build();
    GcsItemInfo negativeGenItemInfo =
        GcsItemInfo.builder().setItemId(negativeGenItemId).setSize(11L).build();
    Storage mockStorage = Mockito.mock(Storage.class);
    GcsReadOptions randomOptions =
        TEST_GCS_READ_OPTIONS.toBuilder().setFileAccessPattern(FileAccessPattern.RANDOM).build();

    IllegalArgumentException itemIdSequentialException =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new GcsReadChannel(
                    mockStorage,
                    negativeGenItemId,
                    TEST_GCS_READ_OPTIONS,
                    executorServiceSupplier,
                    telemetry));
    IllegalArgumentException itemIdRandomException =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new GcsReadChannel(
                    mockStorage,
                    negativeGenItemId,
                    randomOptions,
                    executorServiceSupplier,
                    telemetry));
    IllegalArgumentException itemInfoException =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new GcsReadChannel(
                    mockStorage,
                    negativeGenItemInfo,
                    TEST_GCS_READ_OPTIONS,
                    executorServiceSupplier,
                    telemetry));
    assertThat(itemIdSequentialException).hasMessageThat().contains("contentGeneration");
    assertThat(itemIdRandomException).hasMessageThat().contains("contentGeneration");
    assertThat(itemInfoException).hasMessageThat().contains("contentGeneration");
    Mockito.verifyNoInteractions(mockStorage);
  }

  @Test
  void read_zeroContentGeneration_autoSequentialSizeThenReadReopensWithResolvedGeneration()
      throws IOException {
    assertZeroGenAutoSequentialReopen(/* closeThrows= */ false);
  }

  @Test
  void
      read_pinnedItemId_autoSequentialSizeResolvesSameGeneration_reusesEagerChannelWithoutReopening()
          throws IOException {
    GcsItemId pinnedItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(1L)
            .build();
    byte[] payload = "pinned-data".getBytes(StandardCharsets.UTF_8);
    GcsItemInfo pinnedInfo =
        GcsItemInfo.builder()
            .setItemId(pinnedItemId)
            .setSize(payload.length)
            .setContentGeneration(1L)
            .build();
    Storage mockStorage = Mockito.mock(Storage.class);
    ReadChannel mockReadChannel = mockReadChannel(payload);
    Mockito.when(
            mockStorage.reader(
                Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)),
                Mockito.any(BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);

    try (GcsReadChannel channel =
        new GcsReadChannel(
            mockStorage,
            pinnedItemId,
            TEST_GCS_READ_OPTIONS,
            executorServiceSupplier,
            telemetry,
            id -> pinnedInfo)) {
      assertThat(channel.size()).isEqualTo(payload.length);

      ByteBuffer dst = ByteBuffer.allocate(payload.length);
      assertThat(channel.read(dst)).isEqualTo(payload.length);
      assertThat(new String(dst.array(), StandardCharsets.UTF_8)).isEqualTo("pinned-data");
      Mockito.verify(mockReadChannel, Mockito.never()).close();
    }

    Mockito.verify(mockStorage, Mockito.times(1))
        .reader(
            Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)),
            Mockito.any(BlobSourceOption[].class));
    Mockito.verify(mockReadChannel, Mockito.times(1)).close();
  }

  @Test
  void
      read_zeroContentGeneration_autoSequentialSizeResolvesZeroGeneration_reusesEagerChannelWithoutReopening()
          throws IOException {
    GcsItemId zeroGenItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(0L)
            .build();
    byte[] payload = "unpinned-data".getBytes(StandardCharsets.UTF_8);
    GcsItemInfo zeroGenInfo =
        GcsItemInfo.builder()
            .setItemId(zeroGenItemId)
            .setSize(payload.length)
            .setContentGeneration(0L)
            .build();
    Storage mockStorage = Mockito.mock(Storage.class);
    ReadChannel mockReadChannel = mockReadChannel(payload);
    Mockito.when(
            mockStorage.reader(
                Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)),
                Mockito.any(BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);

    try (GcsReadChannel channel =
        new GcsReadChannel(
            mockStorage,
            zeroGenItemId,
            TEST_GCS_READ_OPTIONS,
            executorServiceSupplier,
            telemetry,
            id -> zeroGenInfo)) {
      assertThat(channel.size()).isEqualTo(payload.length);

      ByteBuffer dst = ByteBuffer.allocate(payload.length);
      assertThat(channel.read(dst)).isEqualTo(payload.length);
      assertThat(new String(dst.array(), StandardCharsets.UTF_8)).isEqualTo("unpinned-data");
      Mockito.verify(mockReadChannel, Mockito.never()).close();
    }

    Mockito.verify(mockStorage, Mockito.times(1))
        .reader(
            Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), Mockito.any(BlobSourceOption[].class));
    Mockito.verify(mockStorage, Mockito.never())
        .reader(
            Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 0L)),
            Mockito.any(BlobSourceOption[].class));
    Mockito.verify(mockReadChannel, Mockito.times(1)).close();
  }

  @Test
  void read_unpinned_extractedMetadataResolvesGeneration_doesNotReopenAlreadyReadChannel()
      throws IOException {
    GcsItemId unpinnedItemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    byte[] firstChunk = "hello".getBytes(StandardCharsets.UTF_8);
    byte[] secondChunk = "-world".getBytes(StandardCharsets.UTF_8);
    StorageObject storageObject =
        new StorageObject()
            .setSize(BigInteger.valueOf(firstChunk.length + secondChunk.length))
            .setGeneration(2L);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = mockReflectiveReadChannel(storageObject, null);
    Mockito.when(
            mockStorage.reader(
                Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)),
                Mockito.any(BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    AtomicInteger readCallCount = new AtomicInteger();
    Mockito.when(mockReadChannel.read(Mockito.any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              ByteBuffer dst = invocation.getArgument(0);
              byte[] chunk = readCallCount.getAndIncrement() == 0 ? firstChunk : secondChunk;
              int bytesToCopy = Math.min(dst.remaining(), chunk.length);
              dst.put(chunk, 0, bytesToCopy);
              return bytesToCopy;
            });

    try (GcsReadChannel channel =
        new GcsReadChannel(
            mockStorage,
            unpinnedItemId,
            TEST_GCS_READ_OPTIONS,
            executorServiceSupplier,
            telemetry)) {
      ByteBuffer firstDst = ByteBuffer.allocate(firstChunk.length);
      assertThat(channel.read(firstDst)).isEqualTo(firstChunk.length);
      assertThat(new String(firstDst.array(), StandardCharsets.UTF_8)).isEqualTo("hello");

      ByteBuffer secondDst = ByteBuffer.allocate(secondChunk.length);
      assertThat(channel.read(secondDst)).isEqualTo(secondChunk.length);
      assertThat(new String(secondDst.array(), StandardCharsets.UTF_8)).isEqualTo("-world");
      Mockito.verify(mockReadChannel, Mockito.never()).close();
    }

    Mockito.verify(mockStorage, Mockito.times(1))
        .reader(Mockito.any(BlobId.class), Mockito.any(BlobSourceOption[].class));
  }

  @Test
  void size_pinnedItemId_extractedMetadataHasMismatchedGeneration_throwsIOException()
      throws IOException {
    GcsItemId pinnedItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(1L)
            .build();
    StorageObject storageObject =
        new StorageObject().setSize(BigInteger.valueOf(11L)).setGeneration(2L);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = mockReflectiveReadChannel(storageObject, null);
    Mockito.when(
            mockStorage.reader(
                Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)),
                Mockito.any(BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);

    try (GcsReadChannel channel =
        new GcsReadChannel(
            mockStorage, pinnedItemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry)) {
      IOException e = assertThrows(IOException.class, channel::size);

      assertThat(e).hasMessageThat().contains("generation mismatch");
      assertThat(channel.getItemInfo()).isNull();
    }
  }

  @Test
  void size_zeroContentGeneration_providerReturnsPositiveGeneration_succeedsAndAdoptsGeneration()
      throws IOException {
    GcsItemId zeroGenItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(0L)
            .build();
    GcsItemId liveItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(2L)
            .build();
    byte[] liveBytes = "live-object".getBytes(StandardCharsets.UTF_8);
    GcsItemInfo liveInfo =
        GcsItemInfo.builder()
            .setItemId(liveItemId)
            .setSize(liveBytes.length)
            .setContentGeneration(2L)
            .build();
    Storage mockStorage = Mockito.mock(Storage.class);
    ReadChannel mockReadChannel = mockReadChannel(liveBytes);
    Mockito.when(
            mockStorage.reader(
                Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 2L)),
                Mockito.any(BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    GcsReadOptions randomOptions =
        TEST_GCS_READ_OPTIONS.toBuilder().setFileAccessPattern(FileAccessPattern.RANDOM).build();
    AtomicReference<GcsItemId> requestedId = new AtomicReference<>();

    try (GcsReadChannel channel =
        new GcsReadChannel(
            mockStorage,
            zeroGenItemId,
            randomOptions,
            executorServiceSupplier,
            telemetry,
            id -> {
              requestedId.set(id);
              return liveInfo;
            })) {
      assertThat(channel.size()).isEqualTo(liveBytes.length);
      assertThat(requestedId.get()).isEqualTo(zeroGenItemId);
      assertThat(channel.getItemInfo()).isEqualTo(liveInfo);

      ByteBuffer dst = ByteBuffer.allocate(liveBytes.length);
      int bytesRead = channel.read(dst);
      assertThat(bytesRead).isEqualTo(liveBytes.length);
      assertThat(new String(dst.array(), StandardCharsets.UTF_8)).isEqualTo("live-object");
    }

    Mockito.verify(mockStorage)
        .reader(
            Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 2L)),
            Mockito.any(BlobSourceOption[].class));
  }

  @Test
  void size_pinnedItemId_extractedMetadataHasZeroGeneration_preservesPinnedGeneration()
      throws IOException {
    GcsItemId pinnedItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(123L)
            .build();
    StorageObject storageObject =
        new StorageObject().setSize(BigInteger.valueOf(11L)).setGeneration(0L);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = mockReflectiveReadChannel(storageObject, null);
    Mockito.when(
            mockStorage.reader(
                Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 123L)),
                Mockito.any(BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);

    try (GcsReadChannel channel =
        new GcsReadChannel(
            mockStorage, pinnedItemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry)) {
      assertThat(channel.size()).isEqualTo(11L);
      assertThat(channel.getItemInfo().getContentGeneration()).hasValue(123L);
      assertThat(channel.getItemInfo().getItemId().getContentGeneration()).hasValue(123L);
    }
  }

  @Test
  void read_pinnedItemId_extractedMetadataHasMismatchedGeneration_resetsBufferAndChannelPosition()
      throws IOException {
    assertPinnedGenerationMismatchRetry(/* closeThrows= */ false);
  }

  @Test
  void
      read_zeroContentGeneration_closeThrowsDuringUpdateItemInfo_clearsStaleChannelAndReopensOnRetry()
          throws IOException {
    assertZeroGenAutoSequentialReopen(/* closeThrows= */ true);
  }

  @Test
  void
      read_pinnedItemId_generationMismatchAndCloseThrowsRuntimeException_attachesSuppressedAndReopensOnRetry()
          throws IOException {
    assertPinnedGenerationMismatchRetry(/* closeThrows= */ true);
  }

  @Test
  void readVectored_pinnedItemId_extractedMetadataHasMismatchedGeneration_failsRangeFutures()
      throws Exception {
    GcsItemId pinnedItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(1L)
            .build();
    byte[] payload = "version-two".getBytes(StandardCharsets.UTF_8);
    StorageObject storageObject =
        new StorageObject().setSize(BigInteger.valueOf(payload.length)).setGeneration(2L);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = mockReflectiveReadChannel(storageObject, payload);
    Mockito.when(
            mockStorage.reader(
                Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)),
                Mockito.any(BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);

    try (GcsReadChannel channel =
        new GcsReadChannel(
            mockStorage, pinnedItemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry)) {
      ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5));

      channel.readVectored(ranges, ByteBuffer::allocate);

      ExecutionException e =
          assertThrows(ExecutionException.class, () -> ranges.get(0).getByteBufferFuture().get());
      assertThat(e).hasCauseThat().isInstanceOf(IOException.class);
      assertThat(e.getCause().getCause()).isInstanceOf(IOException.class);
      assertThat(e.getCause().getCause()).hasMessageThat().contains("generation mismatch");
      assertThat(channel.getItemInfo()).isNull();
    }
  }

  private void assertZeroGenAutoSequentialReopen(boolean closeThrows) throws IOException {
    GcsItemId zeroGenItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(0L)
            .build();
    GcsItemId liveItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(2L)
            .build();
    byte[] liveBytes = "live-object".getBytes(StandardCharsets.UTF_8);
    GcsItemInfo liveInfo =
        GcsItemInfo.builder()
            .setItemId(liveItemId)
            .setSize(liveBytes.length)
            .setContentGeneration(2L)
            .build();
    Storage mockStorage = Mockito.mock(Storage.class);
    ReadChannel unversionedChannel = mockReadChannel(null);
    if (closeThrows) {
      Mockito.doThrow(new StorageException(500, "close failed")).when(unversionedChannel).close();
    }
    ReadChannel versionedChannel = mockReadChannel(liveBytes);
    Mockito.when(
            mockStorage.reader(
                Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)),
                Mockito.any(BlobSourceOption[].class)))
        .thenReturn(unversionedChannel);
    Mockito.when(
            mockStorage.reader(
                Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 2L)),
                Mockito.any(BlobSourceOption[].class)))
        .thenReturn(versionedChannel);

    try (GcsReadChannel channel =
        new GcsReadChannel(
            mockStorage,
            zeroGenItemId,
            TEST_GCS_READ_OPTIONS,
            executorServiceSupplier,
            telemetry,
            id -> liveInfo)) {
      assertThat(channel.size()).isEqualTo(liveBytes.length);

      ByteBuffer dst = ByteBuffer.allocate(liveBytes.length);
      if (closeThrows) {
        StorageException e = assertThrows(StorageException.class, () -> channel.read(dst));
        assertThat(e).hasMessageThat().contains("close failed");
      }

      int bytesRead = channel.read(dst);
      assertThat(bytesRead).isEqualTo(liveBytes.length);
      assertThat(new String(dst.array(), StandardCharsets.UTF_8)).isEqualTo("live-object");
    }

    Mockito.verify(unversionedChannel, Mockito.times(1)).close();
    Mockito.verify(unversionedChannel, Mockito.never()).read(Mockito.any(ByteBuffer.class));
    Mockito.verify(mockStorage, Mockito.never())
        .reader(
            Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 0L)),
            Mockito.any(BlobSourceOption[].class));
    Mockito.verify(mockStorage)
        .reader(
            Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 2L)),
            Mockito.any(BlobSourceOption[].class));
  }

  private void assertPinnedGenerationMismatchRetry(boolean closeThrows) throws IOException {
    GcsItemId pinnedItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(1L)
            .build();
    byte[] payload = "version-two".getBytes(StandardCharsets.UTF_8);
    byte[] validPayload = "version-one".getBytes(StandardCharsets.UTF_8);
    StorageObject mismatchedStorageObject =
        new StorageObject().setSize(BigInteger.valueOf(payload.length)).setGeneration(2L);
    StorageObject validStorageObject =
        new StorageObject().setSize(BigInteger.valueOf(validPayload.length)).setGeneration(1L);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel =
        mockReflectiveReadChannel(mismatchedStorageObject, payload);
    if (closeThrows) {
      Mockito.doThrow(new StorageException(500, "close failed")).when(mockReadChannel).close();
    }
    ReflectiveReadChannel retryReadChannel =
        mockReflectiveReadChannel(validStorageObject, validPayload);
    Mockito.when(
            mockStorage.reader(
                Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)),
                Mockito.any(BlobSourceOption[].class)))
        .thenReturn(mockReadChannel, retryReadChannel);

    try (GcsReadChannel channel =
        new GcsReadChannel(
            mockStorage, pinnedItemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry)) {
      ByteBuffer dst = ByteBuffer.allocate(payload.length + 2);
      dst.position(2);

      IOException e = assertThrows(IOException.class, () -> channel.read(dst));

      assertThat(e).hasMessageThat().contains("generation mismatch");
      if (closeThrows) {
        assertThat(e.getSuppressed()).hasLength(1);
        assertThat(e.getSuppressed()[0]).isInstanceOf(StorageException.class);
        assertThat(e.getSuppressed()[0]).hasMessageThat().contains("close failed");
      }
      assertThat(dst.position()).isEqualTo(2);
      assertThat(channel.position()).isEqualTo(0L);
      assertThat(channel.getItemInfo()).isNull();

      int retryBytesRead = channel.read(dst);
      assertThat(retryBytesRead).isEqualTo(validPayload.length);
      assertThat(channel.position()).isEqualTo(validPayload.length);
      assertThat(new String(dst.array(), 2, validPayload.length, StandardCharsets.UTF_8))
          .isEqualTo("version-one");
    }

    Mockito.verify(mockStorage, Mockito.times(2))
        .reader(
            Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)),
            Mockito.any(BlobSourceOption[].class));
    Mockito.verify(mockReadChannel, Mockito.times(1)).read(Mockito.any(ByteBuffer.class));
    Mockito.verify(mockReadChannel, Mockito.times(1)).close();
    Mockito.verify(retryReadChannel, Mockito.times(1)).close();
  }

  private void assertPinnedProviderRejectionPreservesPin(GcsItemInfo resolvedInfo)
      throws IOException {
    GcsItemId pinnedItemId =
        GcsItemId.builder()
            .setBucketName(TEST_BUCKET)
            .setObjectName(TEST_OBJECT)
            .setContentGeneration(1L)
            .build();
    byte[] pinnedBytes = "pinned".getBytes(StandardCharsets.UTF_8);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReadChannel mockReadChannel = mockReadChannel(pinnedBytes);
    Mockito.when(
            mockStorage.reader(
                Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)),
                Mockito.any(BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    GcsReadOptions randomOptions =
        TEST_GCS_READ_OPTIONS.toBuilder().setFileAccessPattern(FileAccessPattern.RANDOM).build();
    AtomicReference<GcsItemId> requestedId = new AtomicReference<>();

    try (GcsReadChannel channel =
        new GcsReadChannel(
            mockStorage,
            pinnedItemId,
            randomOptions,
            executorServiceSupplier,
            telemetry,
            id -> {
              requestedId.set(id);
              return resolvedInfo;
            })) {
      IOException e = assertThrows(IOException.class, channel::size);

      assertThat(e).hasMessageThat().contains("generation mismatch");
      assertThat(requestedId.get()).isEqualTo(pinnedItemId);
      assertThat(channel.getItemInfo()).isNull();

      ByteBuffer dst = ByteBuffer.allocate(pinnedBytes.length);
      int bytesRead = channel.read(dst);

      assertThat(bytesRead).isEqualTo(pinnedBytes.length);
      assertThat(new String(dst.array(), StandardCharsets.UTF_8)).isEqualTo("pinned");
    }

    Mockito.verify(mockStorage)
        .reader(
            Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 1L)),
            Mockito.any(BlobSourceOption[].class));
    Mockito.verify(mockStorage, Mockito.never())
        .reader(
            Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT, 2L)),
            Mockito.any(BlobSourceOption[].class));
    Mockito.verify(mockStorage, Mockito.never())
        .reader(
            Mockito.eq(BlobId.of(TEST_BUCKET, TEST_OBJECT)), Mockito.any(BlobSourceOption[].class));
  }

  private static ReadChannel mockReadChannel(@Nullable byte[] payload) throws IOException {
    ReadChannel channel = Mockito.mock(ReadChannel.class);
    stubReadChannel(channel, payload);
    return channel;
  }

  private static ReflectiveReadChannel mockReflectiveReadChannel(
      @Nullable StorageObject storageObject, @Nullable byte[] payload) throws IOException {
    ReflectiveReadChannel channel = Mockito.mock(ReflectiveReadChannel.class);
    stubReadChannel(channel, payload);
    if (storageObject != null) {
      Mockito.when(channel.getStorageObject()).thenReturn(storageObject);
    }
    return channel;
  }

  private static void stubReadChannel(ReadChannel channel, @Nullable byte[] payload)
      throws IOException {
    Mockito.when(channel.isOpen()).thenReturn(true);
    if (payload != null) {
      Mockito.when(channel.read(Mockito.any(ByteBuffer.class)))
          .thenAnswer(
              invocation -> {
                ByteBuffer dst = invocation.getArgument(0);
                int bytesToCopy = Math.min(dst.remaining(), payload.length);
                dst.put(payload, 0, bytesToCopy);
                return bytesToCopy;
              });
    }
  }

  @Test
  void size_withoutItemInfo_beforeAnyRead_doesNotConsumeExtractionAttempt() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    Mockito.when(mockReadChannel.getStorageObject()).thenReturn(null);

    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);

    assertThrows(IOException.class, gcsReadChannel::size);
    assertThrows(IOException.class, gcsReadChannel::size);

    Mockito.verify(mockReadChannel, Mockito.times(2)).getStorageObject();
  }

  @Test
  void readVectored_withoutItemInfo_metadataExtractionFails_doesNotRetryExtraction()
      throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);

    AtomicLong channelPosition = new AtomicLong(0);
    Mockito.doAnswer(
            invocation -> {
              long pos = invocation.getArgument(0);
              channelPosition.set(pos);
              return null;
            })
        .when(mockReadChannel)
        .seek(Mockito.anyLong());

    Mockito.when(mockReadChannel.read(Mockito.any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              ByteBuffer buf = invocation.getArgument(0);
              if (!buf.hasRemaining()) {
                return -1;
              }
              long pos = channelPosition.get();
              if (pos >= objectData.length()) {
                return -1;
              }
              int bytesToRead = (int) Math.min(buf.remaining(), objectData.length() - pos);
              buf.put(
                  objectData
                      .substring((int) pos, (int) (pos + bytesToRead))
                      .getBytes(StandardCharsets.UTF_8));
              channelPosition.addAndGet(bytesToRead);
              return bytesToRead;
            });
    Mockito.when(mockReadChannel.getStorageObject()).thenReturn(null);

    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5, 6L, 5));

    gcsReadChannel.readVectored(ranges, ByteBuffer::allocate);

    assertThat(getGcsObjectRangeData(ranges.get(0))).isEqualTo("hello");
    assertThat(getGcsObjectRangeData(ranges.get(1))).isEqualTo("world");
    assertThat(gcsReadChannel.getItemInfo()).isNull();
    Mockito.verify(mockReadChannel, Mockito.times(1)).getStorageObject();
  }

  @Test
  void size_withoutPriorRead_doesNotIssueReadRequest_fallsBackToItemInfoProvider()
      throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    StorageObject storageObject =
        new StorageObject().setSize(BigInteger.valueOf(objectData.length())).setGeneration(123L);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    AtomicInteger readCount = new AtomicInteger(0);
    Mockito.when(mockReadChannel.read(Mockito.any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              readCount.incrementAndGet();
              ByteBuffer buf = invocation.getArgument(0);
              if (!buf.hasRemaining()) {
                return 0;
              }
              int bytesToRead = Math.min(buf.remaining(), objectData.length());
              buf.put(objectData.substring(0, bytesToRead).getBytes(StandardCharsets.UTF_8));
              return bytesToRead;
            });
    Mockito.when(mockReadChannel.getStorageObject())
        .thenAnswer(invocation -> readCount.get() > 0 ? storageObject : null);
    AtomicInteger providerCallCount = new AtomicInteger(0);
    GcsReadChannel.ItemInfoProvider provider =
        id -> {
          providerCallCount.incrementAndGet();
          return GcsItemInfo.builder().setItemId(id).setSize(4242).build();
        };

    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage,
            itemId,
            TEST_GCS_READ_OPTIONS,
            executorServiceSupplier,
            telemetry,
            provider);

    assertThat(gcsReadChannel.size()).isEqualTo(4242);
    assertThat(providerCallCount.get()).isEqualTo(1);
    Mockito.verify(mockReadChannel, Mockito.never()).read(Mockito.any(ByteBuffer.class));
    assertThat(gcsReadChannel.position()).isEqualTo(0);
  }

  @Test
  void size_afterRead_reusesMetadataExtractedDuringRead_doesNotCallItemInfoProvider()
      throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    StorageObject storageObject =
        new StorageObject().setSize(BigInteger.valueOf(objectData.length())).setGeneration(123L);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    Mockito.when(mockReadChannel.read(Mockito.any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              ByteBuffer buf = invocation.getArgument(0);
              if (!buf.hasRemaining()) {
                return 0;
              }
              int bytesToRead = Math.min(buf.remaining(), 5);
              buf.put(objectData.substring(0, bytesToRead).getBytes(StandardCharsets.UTF_8));
              return bytesToRead;
            });
    Mockito.when(mockReadChannel.getStorageObject()).thenReturn(storageObject);
    AtomicInteger providerCallCount = new AtomicInteger(0);
    GcsReadChannel.ItemInfoProvider provider =
        id -> {
          providerCallCount.incrementAndGet();
          return GcsItemInfo.builder().setItemId(id).setSize(4242).build();
        };

    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage,
            itemId,
            TEST_GCS_READ_OPTIONS,
            executorServiceSupplier,
            telemetry,
            provider);
    int bytesRead = gcsReadChannel.read(ByteBuffer.allocate(5));

    assertThat(bytesRead).isEqualTo(5);
    assertThat(gcsReadChannel.getItemInfo().getSize()).isEqualTo(objectData.length());
    assertThat(gcsReadChannel.size()).isEqualTo(objectData.length());
    assertThat(providerCallCount.get()).isEqualTo(0);
    Mockito.verify(mockReadChannel, Mockito.times(1)).getStorageObject();
  }

  @Test
  void size_metadataNotExposedByChannel_fallsBackToItemInfoProvider() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    Mockito.when(mockReadChannel.getStorageObject()).thenReturn(null);
    AtomicInteger providerCallCount = new AtomicInteger(0);
    GcsReadChannel.ItemInfoProvider provider =
        id -> {
          providerCallCount.incrementAndGet();
          return GcsItemInfo.builder().setItemId(id).setSize(4242).build();
        };

    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage,
            itemId,
            TEST_GCS_READ_OPTIONS,
            executorServiceSupplier,
            telemetry,
            provider);

    assertThat(gcsReadChannel.size()).isEqualTo(4242);
    assertThat(gcsReadChannel.size()).isEqualTo(4242);
    assertThat(providerCallCount.get()).isEqualTo(1);
  }

  @Test
  void read_metadataNeverExposedByChannel_stopsAttemptingExtraction() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    Mockito.when(mockReadChannel.getStorageObject()).thenReturn(null);
    Mockito.when(mockReadChannel.read(Mockito.any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              ByteBuffer buf = invocation.getArgument(0);
              int bytesToRead = buf.remaining();
              buf.position(buf.position() + bytesToRead);
              return bytesToRead;
            });
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);

    for (int i = 0; i < 20; i++) {
      int unused = gcsReadChannel.read(ByteBuffer.allocate(4));
    }

    Mockito.verify(mockReadChannel, Mockito.times(1)).getStorageObject();
  }

  @Test
  void size_beforeFirstReadWithoutProvider_doesNotConsumeExtractionAttempt() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    StorageObject storageObject =
        new StorageObject().setSize(BigInteger.valueOf(objectData.length())).setGeneration(123L);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    AtomicInteger readCount = new AtomicInteger(0);
    Mockito.when(mockReadChannel.read(Mockito.any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              readCount.incrementAndGet();
              ByteBuffer buf = invocation.getArgument(0);
              int bytesToRead = Math.min(buf.remaining(), 5);
              buf.put(objectData.substring(0, bytesToRead).getBytes(StandardCharsets.UTF_8));
              return bytesToRead;
            });
    Mockito.when(mockReadChannel.getStorageObject())
        .thenAnswer(invocation -> readCount.get() > 0 ? storageObject : null);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    assertThrows(IOException.class, gcsReadChannel::size);

    int unused = gcsReadChannel.read(ByteBuffer.allocate(5));

    assertThat(gcsReadChannel.size()).isEqualTo(objectData.length());
  }

  @Test
  void read_objectNotFound_throwsFileNotFoundException() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("missing").build();
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            notFoundStorage(), itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);

    assertThrows(FileNotFoundException.class, () -> gcsReadChannel.read(ByteBuffer.allocate(5)));
  }

  @Test
  void readVectored_objectNotFound_failsRangeWithFileNotFoundException() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("missing").build();
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            notFoundStorage(), itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);
    ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5));

    gcsReadChannel.readVectored(ranges, ByteBuffer::allocate);

    ExecutionException e =
        assertThrows(ExecutionException.class, () -> ranges.get(0).getByteBufferFuture().get());
    assertThat(e.getCause()).isInstanceOf(FileNotFoundException.class);
  }

  @Test
  void read_sdkReadFailsWithNonNotFoundError_propagatesOriginalException() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    StorageException failure = new StorageException(500, "Internal error");
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    Mockito.when(mockReadChannel.read(Mockito.any(ByteBuffer.class))).thenThrow(failure);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);

    StorageException thrown =
        assertThrows(StorageException.class, () -> gcsReadChannel.read(ByteBuffer.allocate(5)));

    assertThat(thrown).isSameInstanceAs(failure);
  }

  @Test
  void read_strategyThrowsFileNotFound_propagatesSameException() throws Exception {
    FileNotFoundException notFound = new FileNotFoundException("already translated");
    ReadStrategy failingStrategy = Mockito.mock(ReadStrategy.class);
    Mockito.when(failingStrategy.getReadChannel(Mockito.anyLong(), Mockito.anyInt()))
        .thenThrow(notFound);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage,
            createItemInfoWith(100),
            TEST_GCS_READ_OPTIONS,
            executorServiceSupplier,
            telemetry) {
          @Override
          protected ReadStrategy createReadStrategy(
              Storage storage, GcsItemId itemId, GcsReadOptions readOptions, GcsItemInfo itemInfo) {
            return failingStrategy;
          }
        };

    FileNotFoundException thrown =
        assertThrows(
            FileNotFoundException.class, () -> gcsReadChannel.read(ByteBuffer.allocate(5)));

    assertThat(thrown).isSameInstanceAs(notFound);
  }

  @Test
  void read_randomPattern_afterMetadataExtraction_reopensSdkChannelWithPinnedGeneration()
      throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    GcsReadOptions readOptions =
        TEST_GCS_READ_OPTIONS.toBuilder().setFileAccessPattern(FileAccessPattern.RANDOM).build();
    StorageObject storageObject =
        new StorageObject().setSize(BigInteger.valueOf(1024 * 1024)).setGeneration(123L);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    Mockito.when(mockReadChannel.read(Mockito.any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              ByteBuffer buf = invocation.getArgument(0);
              int bytesToRead = buf.remaining();
              buf.position(buf.limit());
              return bytesToRead;
            });
    Mockito.when(mockReadChannel.getStorageObject()).thenReturn(storageObject);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(mockStorage, itemId, readOptions, executorServiceSupplier, telemetry);
    gcsReadChannel.read(ByteBuffer.allocate(5));
    gcsReadChannel.position(512 * 1024);

    gcsReadChannel.read(ByteBuffer.allocate(5));

    ArgumentCaptor<BlobId> blobIdCaptor = ArgumentCaptor.forClass(BlobId.class);
    Mockito.verify(mockStorage, Mockito.times(2))
        .reader(blobIdCaptor.capture(), Mockito.any(Storage.BlobSourceOption[].class));
    assertThat(blobIdCaptor.getAllValues().get(0).getGeneration()).isNull();
    assertThat(blobIdCaptor.getAllValues().get(1).getGeneration()).isEqualTo(123L);
  }

  @Test
  void read_sdkStreamEndsBeforeExtractedSize_throwsIOException() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storageReturningBytesThenEof(/* bytesBeforeEof= */ 5, /* objectSize= */ 100),
            itemId,
            TEST_GCS_READ_OPTIONS,
            executorServiceSupplier,
            telemetry);

    IOException e =
        assertThrows(IOException.class, () -> gcsReadChannel.read(ByteBuffer.allocate(10)));

    assertThat(e).hasMessageThat().contains("Received end of stream signal before all");
  }

  @Test
  void read_sdkStreamEndsBeforeExtractedSizeOnFirstChunk_throwsIOException() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storageReturningBytesThenEof(/* bytesBeforeEof= */ 0, /* objectSize= */ 100),
            itemId,
            TEST_GCS_READ_OPTIONS,
            executorServiceSupplier,
            telemetry);

    IOException e =
        assertThrows(IOException.class, () -> gcsReadChannel.read(ByteBuffer.allocate(10)));

    assertThat(e).hasMessageThat().contains("Received end of stream signal before all");
  }

  @Test
  void read_sdkStreamEndsAtExtractedSize_returnsBytesReadSoFar() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storageReturningBytesThenEof(/* bytesBeforeEof= */ 5, /* objectSize= */ 5),
            itemId,
            TEST_GCS_READ_OPTIONS,
            executorServiceSupplier,
            telemetry);

    int bytesRead = gcsReadChannel.read(ByteBuffer.allocate(10));

    assertThat(bytesRead).isEqualTo(5);
  }

  @Test
  void read_emptyObject_returnsMinusOneAndResolvesItemInfo() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storageReturningBytesThenEof(/* bytesBeforeEof= */ 0, /* objectSize= */ 0),
            itemId,
            TEST_GCS_READ_OPTIONS,
            executorServiceSupplier,
            telemetry);

    int bytesRead = gcsReadChannel.read(ByteBuffer.allocate(10));

    assertThat(bytesRead).isEqualTo(-1);
    assertThat(gcsReadChannel.getItemInfo().getSize()).isEqualTo(0);
  }

  @Test
  void readVectored_childAlreadyCompleted_isNotOverwrittenWhenCombinedRangeFails()
      throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(0L)
            .build();
    StorageTestUtils.createBlobInStorage(
        storage, BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 0L), objectData);
    GcsReadOptions readOptions =
        TEST_GCS_READ_OPTIONS.toBuilder()
            .setGcsVectoredReadOptions(GcsVectoredReadOptions.builder().setMaxMergeGap(10).build())
            .build();
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(storage, itemInfo, readOptions, executorServiceSupplier, telemetry);
    ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5, 6L, 5));
    ByteBuffer alreadyCompleted = ByteBuffer.allocate(0);
    ranges.get(0).getByteBufferFuture().complete(alreadyCompleted);

    gcsReadChannel.readVectored(ranges, size -> null);

    assertThrows(ExecutionException.class, () -> ranges.get(1).getByteBufferFuture().get());
    assertThat(ranges.get(0).getByteBufferFuture().get()).isSameInstanceAs(alreadyCompleted);
  }

  @Test
  void readVectored_executorShutDown_failsAllRanges() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(100).setContentGeneration(0L).build();
    GcsVectoredReadOptions vectoredReadOptions =
        GcsVectoredReadOptions.builder().setMaxMergeGap(0).setMaxMergeSize(1).build();
    GcsReadOptions readOptions =
        TEST_GCS_READ_OPTIONS.toBuilder().setGcsVectoredReadOptions(vectoredReadOptions).build();
    ExecutorService shutDownExecutor = MoreExecutors.newDirectExecutorService();
    shutDownExecutor.shutdown();
    ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5, 12L, 4));

    try (GcsReadChannel gcsReadChannel =
        new GcsReadChannel(storage, itemInfo, readOptions, () -> shutDownExecutor, telemetry)) {
      gcsReadChannel.readVectored(ranges, ByteBuffer::allocate);
    }

    for (GcsObjectRange range : ranges) {
      ExecutionException exception =
          assertThrows(
              ExecutionException.class, () -> range.getByteBufferFuture().get(5, TimeUnit.SECONDS));
      assertThat(exception).hasCauseThat().isInstanceOf(IOException.class);
      assertThat(exception.getCause())
          .hasCauseThat()
          .isInstanceOf(RejectedExecutionException.class);
    }
  }

  @Test
  void readVectored_queuedTaskAborted_failsUnderlyingRanges() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(100).setContentGeneration(0L).build();
    GcsReadOptions readOptions =
        TEST_GCS_READ_OPTIONS.toBuilder()
            .setGcsVectoredReadOptions(GcsVectoredReadOptions.builder().setMaxMergeGap(10).build())
            .build();
    CountDownLatch workerEntered = new CountDownLatch(1);
    CountDownLatch releaseWorker = new CountDownLatch(1);
    ThreadPoolExecutor executor =
        new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
    ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5, 6L, 5));
    IOException abortCause = new IOException("closed");

    try (GcsReadChannel gcsReadChannel =
        new GcsReadChannel(storage, itemInfo, readOptions, () -> executor, telemetry)) {
      executor.execute(
          () -> {
            workerEntered.countDown();
            try {
              releaseWorker.await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          });
      assertThat(workerEntered.await(5, TimeUnit.SECONDS)).isTrue();
      gcsReadChannel.readVectored(ranges, ByteBuffer::allocate);
      List<Runnable> queuedTasks = executor.shutdownNow();
      assertThat(queuedTasks).hasSize(1);
      assertThat(queuedTasks.get(0)).isInstanceOf(AbortableTask.class);

      ((AbortableTask) queuedTasks.get(0)).abort(abortCause);
    } finally {
      releaseWorker.countDown();
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
    }

    for (GcsObjectRange range : ranges) {
      ExecutionException exception =
          assertThrows(
              ExecutionException.class, () -> range.getByteBufferFuture().get(5, TimeUnit.SECONDS));
      assertThat(exception).hasCauseThat().isInstanceOf(IOException.class);
      assertThat(exception.getCause()).hasCauseThat().isSameInstanceAs(abortCause);
    }
  }

  @Test
  void readVectored_taskThrowsOutsideReadLoop_failsUnderlyingRanges() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(100).setContentGeneration(0L).build();
    RuntimeException telemetryFailure = new RuntimeException("telemetry failure");
    Telemetry failingTelemetry =
        new Telemetry(ImmutableList.of()) {
          @Override
          public <T, E extends Throwable> T measure(
              Operation operation, OperationSupplier<T, E> operationSupplier) {
            throw telemetryFailure;
          }
        };
    ExecutorService directExecutor = MoreExecutors.newDirectExecutorService();
    ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(0L, 5));

    try (GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage, itemInfo, TEST_GCS_READ_OPTIONS, () -> directExecutor, failingTelemetry)) {
      gcsReadChannel.readVectored(ranges, ByteBuffer::allocate);
    }

    ExecutionException exception =
        assertThrows(
            ExecutionException.class,
            () -> ranges.get(0).getByteBufferFuture().get(5, TimeUnit.SECONDS));
    assertThat(exception).hasCauseThat().isInstanceOf(IOException.class);
    assertThat(exception.getCause()).hasCauseThat().isSameInstanceAs(telemetryFailure);
  }

  @Test
  void size_providerReturnsUnresolvedSize_throwsIOException() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    GcsItemInfo unresolvedItemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(-1L).build();
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            storage,
            itemId,
            TEST_GCS_READ_OPTIONS,
            executorServiceSupplier,
            telemetry,
            id -> unresolvedItemInfo);

    IOException e = assertThrows(IOException.class, gcsReadChannel::size);

    assertThat(e).hasMessageThat().contains("Unable to resolve object size");
  }

  @Test
  void read_afterProviderReturnsUnresolvedSize_resolvesItemInfoFromReadResponse() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    String objectData = "hello world";
    StorageObject storageObject =
        new StorageObject().setSize(BigInteger.valueOf(objectData.length())).setGeneration(123L);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    AtomicInteger readCount = new AtomicInteger(0);
    Mockito.when(mockReadChannel.read(Mockito.any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              readCount.incrementAndGet();
              ByteBuffer buf = invocation.getArgument(0);
              int bytesToRead = Math.min(buf.remaining(), objectData.length());
              buf.put(objectData.substring(0, bytesToRead).getBytes(StandardCharsets.UTF_8));
              return bytesToRead;
            });
    Mockito.when(mockReadChannel.getStorageObject())
        .thenAnswer(invocation -> readCount.get() > 0 ? storageObject : null);
    GcsItemInfo unresolvedItemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(-1L).build();
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage,
            itemId,
            TEST_GCS_READ_OPTIONS,
            executorServiceSupplier,
            telemetry,
            id -> unresolvedItemInfo);
    assertThrows(IOException.class, gcsReadChannel::size);

    int bytesRead = gcsReadChannel.read(ByteBuffer.allocate(5));

    assertThat(bytesRead).isEqualTo(5);
    assertThat(gcsReadChannel.getItemInfo().getSize()).isEqualTo(objectData.length());
  }

  @Test
  void read_sdkStreamEndsWithoutKnownSize_returnsMinusOne() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
    Storage mockStorage = Mockito.mock(Storage.class);
    ReadChannel mockReadChannel = Mockito.mock(ReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    Mockito.when(mockReadChannel.read(Mockito.any(ByteBuffer.class))).thenReturn(-1);
    GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage, itemId, TEST_GCS_READ_OPTIONS, executorServiceSupplier, telemetry);

    int bytesRead = gcsReadChannel.read(ByteBuffer.allocate(5));

    assertThat(bytesRead).isEqualTo(-1);
  }

  @Test
  void constructor_withDecryptionKey_passesDecryptionKeyToStorageReader() throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(KB).setContentGeneration(0L).build();
    GcsReadOptions readOptions =
        GcsReadOptions.builder()
            .setUserProjectId(TEST_PROJECT_ID)
            .setDecryptionKey(TEST_DECRYPTION_KEY)
            .build();
    Storage mockStorage = Mockito.mock(Storage.class);
    ReadChannel mockReadChannel = Mockito.mock(ReadChannel.class);
    Mockito.when(
            mockStorage.reader(Mockito.any(BlobId.class), Mockito.any(BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);

    try (GcsReadChannel channel =
        new GcsReadChannel(
            mockStorage, itemInfo, readOptions, executorServiceSupplier, telemetry)) {
      assertThat(channel.isOpen()).isTrue();
    }

    ArgumentCaptor<BlobSourceOption[]> optionsCaptor =
        ArgumentCaptor.forClass(BlobSourceOption[].class);
    Mockito.verify(mockStorage).reader(Mockito.any(BlobId.class), optionsCaptor.capture());
    assertThat(optionsCaptor.getValue())
        .asList()
        .contains(BlobSourceOption.decryptionKey(TEST_DECRYPTION_KEY));
  }

  @Test
  void read_inRandomAccessModeWithDecryptionKey_passesDecryptionKeyToBoundedChannel()
      throws IOException {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(KB).setContentGeneration(0L).build();
    GcsReadOptions readOptions =
        GcsReadOptions.builder()
            .setUserProjectId(TEST_PROJECT_ID)
            .setFileAccessPattern(FileAccessPattern.RANDOM)
            .setDecryptionKey(TEST_DECRYPTION_KEY)
            .build();
    Storage mockStorage = Mockito.mock(Storage.class);
    ReadChannel mockReadChannel = Mockito.mock(ReadChannel.class);
    Mockito.when(
            mockStorage.reader(Mockito.any(BlobId.class), Mockito.any(BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    Mockito.when(mockReadChannel.read(Mockito.any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              ByteBuffer buffer = invocation.getArgument(0);
              int remaining = buffer.remaining();
              buffer.position(buffer.limit());
              return remaining;
            });

    try (GcsReadChannel channel =
        new GcsReadChannel(
            mockStorage, itemInfo, readOptions, executorServiceSupplier, telemetry)) {
      int bytesRead = channel.read(ByteBuffer.allocate(READ_BUFFER_SIZE));
      assertThat(bytesRead).isEqualTo(READ_BUFFER_SIZE);
    }

    ArgumentCaptor<BlobSourceOption[]> optionsCaptor =
        ArgumentCaptor.forClass(BlobSourceOption[].class);
    Mockito.verify(mockStorage).reader(Mockito.any(BlobId.class), optionsCaptor.capture());
    assertThat(optionsCaptor.getValue())
        .asList()
        .contains(BlobSourceOption.decryptionKey(TEST_DECRYPTION_KEY));
  }

  @Test
  void constructor_withInvalidDecryptionKeyRejectedByStorage_throwsStorageException() {
    GcsItemId itemId =
        GcsItemId.builder().setBucketName(TEST_BUCKET).setObjectName(TEST_OBJECT).build();
    GcsItemInfo itemInfo =
        GcsItemInfo.builder().setItemId(itemId).setSize(KB).setContentGeneration(0L).build();
    GcsReadOptions readOptions =
        GcsReadOptions.builder()
            .setUserProjectId(TEST_PROJECT_ID)
            .setDecryptionKey(TEST_DECRYPTION_KEY)
            .build();
    Storage mockStorage = Mockito.mock(Storage.class);
    Mockito.when(
            mockStorage.reader(Mockito.any(BlobId.class), Mockito.any(BlobSourceOption[].class)))
        .thenThrow(new StorageException(400, "Invalid encryption key"));

    StorageException exception =
        assertThrows(
            StorageException.class,
            () ->
                new GcsReadChannel(
                    mockStorage, itemInfo, readOptions, executorServiceSupplier, telemetry));

    assertThat(exception.getCode()).isEqualTo(400);
    assertThat(exception).hasMessageThat().contains("Invalid encryption key");
  }

  private static Storage storageReturningBytesThenEof(int bytesBeforeEof, long objectSize)
      throws IOException {
    StorageObject storageObject =
        new StorageObject().setSize(BigInteger.valueOf(objectSize)).setGeneration(123L);
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    Mockito.when(mockReadChannel.getStorageObject()).thenReturn(storageObject);
    AtomicInteger readCount = new AtomicInteger(0);
    Mockito.when(mockReadChannel.read(Mockito.any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              if (bytesBeforeEof == 0 || readCount.getAndIncrement() > 0) {
                return -1;
              }
              ByteBuffer buf = invocation.getArgument(0);
              buf.position(buf.position() + bytesBeforeEof);
              return bytesBeforeEof;
            });
    return mockStorage;
  }

  private static Storage notFoundStorage() throws IOException {
    Storage mockStorage = Mockito.mock(Storage.class);
    ReflectiveReadChannel mockReadChannel = Mockito.mock(ReflectiveReadChannel.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenReturn(mockReadChannel);
    Mockito.when(mockReadChannel.isOpen()).thenReturn(true);
    Mockito.when(mockReadChannel.read(Mockito.any(ByteBuffer.class)))
        .thenThrow(new StorageException(404, "Not Found"));
    return mockStorage;
  }

  @Test
  void readVectored_smallRangeBelowMinRequestSize_requestsExactRangeLimit() throws Exception {
    String objectData = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    Storage realStorage = LocalStorageHelper.getOptions().getService();
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName("test-bucket")
            .setObjectName("exact-vectored-object")
            .setContentGeneration(1L)
            .build();
    StorageTestUtils.createBlobInStorage(realStorage, itemId, objectData);
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(1L)
            .build();
    List<TrackingReadChannel> createdChannels = new ArrayList<>();
    Storage mockStorage = Mockito.mock(Storage.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenAnswer(
            invocation -> {
              BlobId blobId = invocation.getArgument(0);
              TrackingReadChannel tracking = new TrackingReadChannel(realStorage.reader(blobId));
              createdChannels.add(tracking);
              return tracking;
            });
    GcsReadOptions readOptions =
        GcsReadOptions.builder()
            .setFileAccessPattern(FileAccessPattern.RANDOM)
            .setRandomReadMinRequestSize(2 * 1024 * 1024)
            .setGcsVectoredReadOptions(GcsVectoredReadOptions.builder().setMaxMergeGap(0).build())
            .build();
    try (GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage,
            itemInfo,
            readOptions,
            MoreExecutors::newDirectExecutorService,
            telemetry)) {
      ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(5L, 8, 30L, 12));

      gcsReadChannel.readVectored(ranges, ByteBuffer::allocate);

      assertThat(getGcsObjectRangeData(ranges.get(0))).isEqualTo("56789abc");
      assertThat(getGcsObjectRangeData(ranges.get(1))).isEqualTo("uvwxyzABCDEF");
      assertThat(createdChannels).hasSize(2);
      assertThat(createdChannels.get(0).getLastLimit()).isEqualTo(13L);
      assertThat(createdChannels.get(1).getLastLimit()).isEqualTo(42L);
    }
  }

  @Test
  void prefetchVectored_smallRangeBelowMinRequestSize_requestsExactRangeLimit() throws Exception {
    String objectData = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    Storage realStorage = LocalStorageHelper.getOptions().getService();
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName("test-bucket")
            .setObjectName("exact-prefetch-object")
            .setContentGeneration(1L)
            .build();
    StorageTestUtils.createBlobInStorage(realStorage, itemId, objectData);
    GcsItemInfo itemInfo =
        GcsItemInfo.builder()
            .setItemId(itemId)
            .setSize(objectData.length())
            .setContentGeneration(1L)
            .build();
    List<TrackingReadChannel> createdChannels = new ArrayList<>();
    Storage mockStorage = Mockito.mock(Storage.class);
    Mockito.when(
            mockStorage.reader(
                Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class)))
        .thenAnswer(
            invocation -> {
              BlobId blobId = invocation.getArgument(0);
              TrackingReadChannel tracking = new TrackingReadChannel(realStorage.reader(blobId));
              createdChannels.add(tracking);
              return tracking;
            });
    GcsReadOptions readOptions =
        GcsReadOptions.builder()
            .setFileAccessPattern(FileAccessPattern.RANDOM)
            .setRandomReadMinRequestSize(2 * 1024 * 1024)
            .build();
    try (GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage,
            itemInfo,
            readOptions,
            MoreExecutors::newDirectExecutorService,
            telemetry)) {
      ImmutableList<GcsObjectRange> ranges = createRanges(ImmutableMap.of(10L, 6));

      gcsReadChannel.prefetchVectored(ranges, ByteBuffer::allocate);

      assertThat(getGcsObjectRangeData(ranges.get(0))).isEqualTo("abcdef");
      assertThat(createdChannels).hasSize(1);
      assertThat(createdChannels.get(0).getLastLimit()).isEqualTo(16L);
    }
  }

  @Test
  void readCombinedRange_negativeOffset_failsWithoutOpeningReadChannel() throws Exception {
    GcsItemId itemId =
        GcsItemId.builder()
            .setBucketName("test-bucket")
            .setObjectName("negative-offset-object")
            .build();
    GcsItemInfo itemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(100L).build();
    Storage mockStorage = Mockito.mock(Storage.class);
    GcsReadOptions readOptions =
        GcsReadOptions.builder().setFileAccessPattern(FileAccessPattern.RANDOM).build();
    try (GcsReadChannel gcsReadChannel =
        new GcsReadChannel(
            mockStorage,
            itemInfo,
            readOptions,
            MoreExecutors::newDirectExecutorService,
            telemetry)) {
      GcsObjectRange child =
          GcsObjectRange.builder()
              .setOffset(-5L)
              .setLength(10)
              .setByteBufferFuture(new CompletableFuture<>())
              .build();
      GcsObjectCombinedRange combinedRange =
          GcsObjectCombinedRange.builder()
              .setOffset(-5L)
              .setLength(10)
              .setUnderlyingRanges(ImmutableList.of(child))
              .build();
      Operation op =
          Operation.builder()
              .setName("VECTORED_READ")
              .setDurationMetric(Metric.READ_DURATION)
              .build();

      gcsReadChannel.readCombinedRange(combinedRange, ByteBuffer::allocate, op);

      ExecutionException thrown =
          assertThrows(ExecutionException.class, () -> child.getByteBufferFuture().get());
      assertThat(thrown.getCause()).isInstanceOf(IOException.class);
      assertThat(thrown.getCause().getCause()).isInstanceOf(EOFException.class);
      Mockito.verify(mockStorage, Mockito.never())
          .reader(Mockito.any(BlobId.class), Mockito.any(Storage.BlobSourceOption[].class));
    }
  }

  private String getGcsObjectRangeData(GcsObjectRange range)
      throws ExecutionException, InterruptedException {
    return StandardCharsets.UTF_8.decode(range.getByteBufferFuture().get()).toString();
  }

  public interface ReflectiveReadChannel extends ReadChannel {
    StorageObject getStorageObject();
  }
}
