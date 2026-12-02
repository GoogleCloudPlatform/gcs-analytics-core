/*
 * Copyright 2026 Google LLC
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

package com.google.cloud.gcs.analyticscore.core.optimizer;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.gcs.analyticscore.client.AnalyticsCacheManager;
import com.google.cloud.gcs.analyticscore.client.FakeGcsClientImpl;
import com.google.cloud.gcs.analyticscore.client.FakeGcsFileSystemImpl;
import com.google.cloud.gcs.analyticscore.client.GcsCacheOptions;
import com.google.cloud.gcs.analyticscore.client.GcsClientOptions;
import com.google.cloud.gcs.analyticscore.client.GcsFileInfo;
import com.google.cloud.gcs.analyticscore.client.GcsFileSystemOptions;
import com.google.cloud.gcs.analyticscore.client.GcsItemId;
import com.google.cloud.gcs.analyticscore.client.GcsItemInfo;
import com.google.cloud.gcs.analyticscore.client.GcsObjectRange;
import com.google.cloud.gcs.analyticscore.client.GcsReadOptions;
import com.google.cloud.gcs.analyticscore.client.VectoredSeekableByteChannel;
import com.google.cloud.gcs.analyticscore.common.GcsAnalyticsCoreTelemetryConstants;
import com.google.cloud.gcs.analyticscore.common.telemetry.Metric;
import com.google.cloud.gcs.analyticscore.common.telemetry.MetricKey;
import com.google.cloud.gcs.analyticscore.common.telemetry.Operation;
import com.google.cloud.gcs.analyticscore.common.telemetry.OperationListener;
import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import com.google.cloud.gcs.analyticscore.core.GoogleCloudStorageInputStream;
import com.google.cloud.storage.BlobInfo;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class SmallObjectOptimizerTest {

  private static final GcsItemId ITEM_ID =
      GcsItemId.builder()
          .setBucketName("b")
          .setObjectName("test.parquet")
          .setContentGeneration(1L)
          .build();
  private static final GcsItemInfo ITEM_INFO =
      GcsItemInfo.builder().setItemId(ITEM_ID).setSize(100).build();
  private static final GcsFileInfo FILE_INFO =
      GcsFileInfo.builder()
          .setItemInfo(ITEM_INFO)
          .setUri(URI.create("gs://b/test.parquet"))
          .setAttributes(ImmutableMap.of())
          .build();

  private GcsCacheOptions cacheOptions;
  private GcsReadOptions readOptions;
  private Telemetry telemetry;
  private FakeGcsFileSystemImpl fakeFileSystem;
  private VectoredSeekableByteChannel realSource;
  private SmallObjectOptimizer optimizer;
  private AnalyticsCacheManager cacheManager;

  @BeforeEach
  void initializeOptimizerAndFakeStorage() throws IOException {
    cacheOptions =
        GcsCacheOptions.builder()
            .setSmallObjectCacheEnabled(true)
            .setSmallObjectCacheMaxSizeBytes(200)
            .build();
    cacheManager = new AnalyticsCacheManager(cacheOptions);
    telemetry = new Telemetry(ImmutableList.of());

    readOptions = GcsReadOptions.builder().setSmallObjectCacheThresholdBytes(200).build();
    optimizer = new SmallObjectOptimizer(cacheOptions, readOptions, telemetry);

    GcsClientOptions clientOptions =
        GcsClientOptions.builder().setGcsReadOptions(readOptions).build();
    GcsFileSystemOptions fileSystemOptions =
        GcsFileSystemOptions.builder()
            .setGcsClientOptions(clientOptions)
            .setGcsCacheOptions(cacheOptions)
            .build();
    fakeFileSystem = new FakeGcsFileSystemImpl(fileSystemOptions);

    byte[] testData = new byte[100];
    for (int i = 0; i < 100; i++) {
      testData[i] = (byte) i;
    }
    FakeGcsClientImpl.storage.create(
        BlobInfo.newBuilder(ITEM_ID.getBucketName(), ITEM_ID.getObjectName().get(), 1L).build(),
        testData);

    realSource = fakeFileSystem.open(FILE_INFO, GcsReadOptions.builder().build());
  }

  @Test
  void isApplicable_fileInfo_smallFile_returnsTrue() {
    assertThat(optimizer.isApplicable(FILE_INFO)).isTrue();
  }

  @Test
  void isApplicable_itemId_returnsFalse() {
    assertThat(optimizer.isApplicable(ITEM_ID)).isFalse();
  }

  @Test
  void isApplicable_fileInfo_orcFile_returnsTrue() {
    GcsItemId orcItemId =
        GcsItemId.builder()
            .setBucketName("b")
            .setObjectName("test.orc")
            .setContentGeneration(1L)
            .build();
    GcsItemInfo orcInfo = GcsItemInfo.builder().setItemId(orcItemId).setSize(100).build();
    GcsFileInfo orcFile = FILE_INFO.toBuilder().setItemInfo(orcInfo).build();
    assertThat(optimizer.isApplicable(orcFile)).isTrue();
  }

  @Test
  void isApplicable_fileInfo_nonDataFile_returnsFalse() {
    GcsItemId csvItemId =
        GcsItemId.builder()
            .setBucketName("b")
            .setObjectName("test.csv")
            .setContentGeneration(1L)
            .build();
    GcsItemInfo csvInfo = GcsItemInfo.builder().setItemId(csvItemId).setSize(100).build();
    GcsFileInfo csvFile = FILE_INFO.toBuilder().setItemInfo(csvInfo).build();
    assertThat(optimizer.isApplicable(csvFile)).isFalse();
  }

  @Test
  void isApplicable_fileInfo_caseInsensitiveExtensions_returnTrue() {
    GcsFileInfo uppercaseParquet =
        FILE_INFO.toBuilder()
            .setItemInfo(
                ITEM_INFO.toBuilder()
                    .setItemId(
                        GcsItemId.builder()
                            .setBucketName("b")
                            .setObjectName("PART.PARQUET")
                            .setContentGeneration(1L)
                            .build())
                    .build())
            .build();
    GcsFileInfo mixedcaseOrc =
        FILE_INFO.toBuilder()
            .setItemInfo(
                ITEM_INFO.toBuilder()
                    .setItemId(
                        GcsItemId.builder()
                            .setBucketName("b")
                            .setObjectName("data.OrC")
                            .setContentGeneration(1L)
                            .build())
                    .build())
            .build();
    GcsFileInfo exactOrc =
        FILE_INFO.toBuilder()
            .setItemInfo(
                ITEM_INFO.toBuilder()
                    .setItemId(
                        GcsItemId.builder()
                            .setBucketName("b")
                            .setObjectName(".orc")
                            .setContentGeneration(1L)
                            .build())
                    .build())
            .build();

    assertThat(optimizer.isApplicable(uppercaseParquet)).isTrue();
    assertThat(optimizer.isApplicable(mixedcaseOrc)).isTrue();
    assertThat(optimizer.isApplicable(exactOrc)).isTrue();
  }

  @Test
  void isApplicable_fileInfo_shortNames_returnFalse() {
    GcsFileInfo shortOrc =
        FILE_INFO.toBuilder()
            .setItemInfo(
                ITEM_INFO.toBuilder()
                    .setItemId(
                        GcsItemId.builder()
                            .setBucketName("b")
                            .setObjectName("orc")
                            .setContentGeneration(1L)
                            .build())
                    .build())
            .build();
    GcsFileInfo singleChar =
        FILE_INFO.toBuilder()
            .setItemInfo(
                ITEM_INFO.toBuilder()
                    .setItemId(
                        GcsItemId.builder()
                            .setBucketName("b")
                            .setObjectName("a")
                            .setContentGeneration(1L)
                            .build())
                    .build())
            .build();

    assertThat(optimizer.isApplicable(shortOrc)).isFalse();
    assertThat(optimizer.isApplicable(singleChar)).isFalse();
  }

  @Test
  void isApplicable_fileInfo_missingObjectName_returnsFalse() {
    GcsFileInfo bucketOnly =
        FILE_INFO.toBuilder()
            .setItemInfo(
                ITEM_INFO.toBuilder()
                    .setItemId(
                        GcsItemId.builder().setBucketName("b").setContentGeneration(1L).build())
                    .build())
            .build();

    assertThat(optimizer.isApplicable(bucketOnly)).isFalse();
  }

  @Test
  void isApplicable_fileInfo_largeFile_returnsFalse() {
    GcsItemInfo largeInfo = GcsItemInfo.builder().setItemId(ITEM_ID).setSize(300).build();
    GcsFileInfo largeFile =
        GcsFileInfo.builder()
            .setItemInfo(largeInfo)
            .setUri(FILE_INFO.getUri())
            .setAttributes(FILE_INFO.getAttributes())
            .build();

    assertThat(optimizer.isApplicable(largeFile)).isFalse();
  }

  @Test
  void isApplicable_fileInfo_returnsFalseIfThresholdIsZero() {
    assertThat(optimizer.isApplicable(FILE_INFO)).isTrue();
    GcsCacheOptions cacheOptions =
        GcsCacheOptions.builder()
            .setSmallObjectCacheEnabled(true)
            .setSmallObjectCacheMaxSizeBytes(200)
            .build();
    GcsReadOptions readOptions0 =
        GcsReadOptions.builder().setSmallObjectCacheThresholdBytes(0).build();
    optimizer = new SmallObjectOptimizer(cacheOptions, readOptions0, telemetry);
    assertThat(optimizer.isApplicable(FILE_INFO)).isFalse();
  }

  @Test
  void isApplicable_fileInfo_returnsFalseIfCacheMaxIsZero() {
    GcsCacheOptions cacheOptions0 =
        GcsCacheOptions.builder()
            .setSmallObjectCacheEnabled(false)
            .setSmallObjectCacheMaxSizeBytes(0)
            .build();
    GcsReadOptions readOptions =
        GcsReadOptions.builder().setSmallObjectCacheThresholdBytes(200).build();
    optimizer = new SmallObjectOptimizer(cacheOptions0, readOptions, telemetry);
    assertThat(optimizer.isApplicable(FILE_INFO)).isFalse();
  }

  @Test
  void onOpen_itemIdOnly_isNoOp() {
    optimizer.onOpen(ITEM_ID, cacheManager);
  }

  @Test
  void read_smallFile_cachesAndServes() throws IOException {
    optimizer.onOpen(ITEM_ID, cacheManager);
    optimizer.onOpen(FILE_INFO, cacheManager);
    ByteBuffer dst = ByteBuffer.allocate(10);
    realSource.position(50L);

    int bytesRead = optimizer.read(10, dst, realSource);

    assertThat(bytesRead).isEqualTo(10);
    assertThat(dst.array()).isEqualTo(new byte[] {10, 11, 12, 13, 14, 15, 16, 17, 18, 19});
    assertThat(realSource.position()).isEqualTo(50L); // Position restored
    // Delete the file from storage to prove second read comes from cache
    FakeGcsClientImpl.storage.delete(ITEM_ID.getBucketName(), ITEM_ID.getObjectName().get());
    dst.clear();
    int secondBytesRead = optimizer.read(20, dst, realSource);
    assertThat(secondBytesRead).isEqualTo(10);
    assertThat(dst.array()).isEqualTo(new byte[] {20, 21, 22, 23, 24, 25, 26, 27, 28, 29});
  }

  @Test
  void read_largeFile_returnsZero() throws IOException {
    GcsCacheOptions cacheOptions50 =
        GcsCacheOptions.builder()
            .setSmallObjectCacheEnabled(true)
            .setSmallObjectCacheMaxSizeBytes(50)
            .build();
    cacheManager = new AnalyticsCacheManager(cacheOptions50);
    optimizer =
        new SmallObjectOptimizer(
            cacheOptions50,
            GcsReadOptions.builder().setSmallObjectCacheThresholdBytes(50).build(),
            telemetry);
    optimizer.onOpen(ITEM_ID, cacheManager);
    optimizer.onOpen(FILE_INFO, cacheManager);
    ByteBuffer dst = ByteBuffer.allocate(10);

    int bytesRead = optimizer.read(0, dst, realSource);

    assertThat(bytesRead).isEqualTo(0);
  }

  @Test
  void read_unexpectedEofDuringCaching_throwsIOException() throws IOException {
    VectoredSeekableByteChannel mockSource = mock(VectoredSeekableByteChannel.class);
    when(mockSource.position()).thenReturn(0L);
    when(mockSource.size()).thenReturn(100L);
    when(mockSource.read(any(ByteBuffer.class))).thenReturn(-1);

    optimizer.onOpen(ITEM_ID, cacheManager);
    optimizer.onOpen(FILE_INFO, cacheManager);
    ByteBuffer dst = ByteBuffer.allocate(10);

    IOException exception =
        assertThrows(IOException.class, () -> optimizer.read(0, dst, mockSource));

    assertThat(exception)
        .hasMessageThat()
        .contains("Unexpected EOF encountered while reading small object");
  }

  @Test
  void readVectored_uninitializedFileSize_returnsOriginalRanges() throws IOException {
    optimizer.onOpen(ITEM_ID, cacheManager);
    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    List<GcsObjectRange> ranges = List.of(range);
    List<GcsObjectRange> remaining =
        optimizer.readVectored(ranges, (size) -> ByteBuffer.allocate(size));

    assertThat(remaining).isSameInstanceAs(ranges);
  }

  @Test
  void read_pastEOF_returnsMinusOne() throws IOException {
    optimizer.onOpen(ITEM_ID, cacheManager);
    optimizer.onOpen(FILE_INFO, cacheManager);
    ByteBuffer dst = ByteBuffer.allocate(10);

    int bytesReadEof = optimizer.read(100, dst, realSource);

    assertThat(bytesReadEof).isEqualTo(-1);
    int bytesReadPastEof = optimizer.read(110, dst, realSource);
    assertThat(bytesReadPastEof).isEqualTo(-1);
  }

  @Test
  void read_lazyInitFileSize_whenOnOpenWithItemIdUsed() throws IOException {
    optimizer.onOpen(ITEM_ID, cacheManager);
    ByteBuffer dst = ByteBuffer.allocate(10);

    int bytesRead = optimizer.read(10, dst, realSource);

    assertThat(bytesRead).isEqualTo(0);
  }

  @Test
  void serveFromCache_pastEOF_returnsMinusOne() throws IOException {
    optimizer.onOpen(ITEM_ID, cacheManager);
    optimizer.onOpen(FILE_INFO, cacheManager);

    optimizer.read(0, ByteBuffer.allocate(10), realSource); // Trigger caching
    ByteBuffer dst = ByteBuffer.allocate(10);
    int bytesRead = optimizer.read(150, dst, realSource);

    assertThat(bytesRead).isEqualTo(-1);
  }

  @Test
  void readVectored_pastEOF_completesWithEOFException() throws IOException {
    optimizer.onOpen(ITEM_ID, cacheManager);
    optimizer.onOpen(FILE_INFO, cacheManager);

    optimizer.read(0, ByteBuffer.allocate(10), realSource); // Trigger caching
    GcsObjectRange pastEofRange =
        GcsObjectRange.builder()
            .setOffset(110)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    optimizer.readVectored(List.of(pastEofRange), (size) -> ByteBuffer.allocate(size));
    var exception =
        assertThrows(ExecutionException.class, () -> pastEofRange.getByteBufferFuture().get());

    assertThat(exception.getCause()).isInstanceOf(java.io.EOFException.class);
  }

  @Test
  void readVectored_notApplicable_returnsOriginalRanges() throws IOException {
    GcsCacheOptions cacheOptions50 =
        GcsCacheOptions.builder()
            .setSmallObjectCacheEnabled(true)
            .setSmallObjectCacheMaxSizeBytes(50)
            .build();
    cacheManager = new AnalyticsCacheManager(cacheOptions50);
    optimizer =
        new SmallObjectOptimizer(
            cacheOptions50,
            GcsReadOptions.builder().setSmallObjectCacheThresholdBytes(50).build(),
            telemetry);
    optimizer.onOpen(ITEM_ID, cacheManager);
    optimizer.onOpen(FILE_INFO, cacheManager);
    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    List<GcsObjectRange> ranges = List.of(range);
    List<GcsObjectRange> remaining =
        optimizer.readVectored(ranges, (size) -> ByteBuffer.allocate(size));

    assertThat(remaining).isSameInstanceAs(ranges);
  }

  @Test
  void readVectored_notYetCached_returnsOriginalRanges() throws IOException {
    optimizer.onOpen(ITEM_ID, cacheManager);
    optimizer.onOpen(FILE_INFO, cacheManager);
    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    List<GcsObjectRange> ranges = List.of(range);
    List<GcsObjectRange> remaining =
        optimizer.readVectored(ranges, (size) -> ByteBuffer.allocate(size));

    assertThat(remaining).isSameInstanceAs(ranges);
  }

  @Test
  void readVectored_partialRead_completesExceptionally() throws IOException {
    optimizer.onOpen(ITEM_ID, cacheManager);
    optimizer.onOpen(FILE_INFO, cacheManager);

    optimizer.read(0, ByteBuffer.allocate(10), realSource); // Trigger caching
    GcsObjectRange partialRange =
        GcsObjectRange.builder()
            .setOffset(90)
            .setLength(20) // Only 10 bytes available before EOF
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    optimizer.readVectored(List.of(partialRange), (size) -> ByteBuffer.allocate(size));
    var exception =
        assertThrows(ExecutionException.class, () -> partialRange.getByteBufferFuture().get());

    assertThat(exception.getCause()).isInstanceOf(java.io.EOFException.class);
  }

  @Test
  void readVectored_allocateReturnsNull_completesExceptionally() throws Exception {
    optimizer.onOpen(ITEM_ID, cacheManager);
    optimizer.onOpen(FILE_INFO, cacheManager);
    optimizer.read(0, ByteBuffer.allocate(10), realSource); // Trigger caching

    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();

    optimizer.readVectored(ImmutableList.of(range), size -> null);

    ExecutionException exception =
        assertThrows(ExecutionException.class, () -> range.getByteBufferFuture().get());
    assertThat(exception).hasCauseThat().isInstanceOf(IllegalArgumentException.class);
    assertThat(exception)
        .hasCauseThat()
        .hasMessageThat()
        .contains("Buffer allocation returned null");
  }

  @Test
  void readVectored_success_returnsEmptyList() throws Exception {
    optimizer.onOpen(ITEM_ID, cacheManager);
    optimizer.onOpen(FILE_INFO, cacheManager);

    optimizer.read(0, ByteBuffer.allocate(10), realSource); // Trigger caching
    GcsObjectRange validRange =
        GcsObjectRange.builder()
            .setOffset(10)
            .setLength(20)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    List<GcsObjectRange> remaining =
        optimizer.readVectored(List.of(validRange), ByteBuffer::allocate);

    assertThat(remaining).isEmpty();
    ByteBuffer result = validRange.getByteBufferFuture().get();
    assertThat(result.remaining()).isEqualTo(20);
    assertThat(result.get()).isEqualTo((byte) 10);
    assertThat(result.get(19)).isEqualTo((byte) 29);
  }

  @Test
  void read_warmSharedCache_servesFromCacheAndRecordsHit() throws IOException {
    optimizer.onOpen(FILE_INFO, cacheManager);
    optimizer.read(0, ByteBuffer.allocate(10), realSource);

    FakeGcsClientImpl.storage.delete(ITEM_ID.getBucketName(), ITEM_ID.getObjectName().get());

    List<Metric> recordedMetrics = new ArrayList<>();
    OperationListener listener =
        new OperationListener() {
          @Override
          public void onOperationStart(Operation operation) {}

          @Override
          public void onOperationEnd(Operation operation, Map<MetricKey, Long> metrics) {
            for (MetricKey key : metrics.keySet()) {
              recordedMetrics.add(key.getMetric());
            }
          }
        };

    try (Telemetry hitTelemetry = new Telemetry(ImmutableList.of(listener))) {
      SmallObjectOptimizer warmOptimizer =
          new SmallObjectOptimizer(cacheOptions, readOptions, hitTelemetry);
      warmOptimizer.onOpen(FILE_INFO, cacheManager);

      ByteBuffer dst = ByteBuffer.allocate(10);
      int bytesRead = warmOptimizer.read(15, dst, realSource);

      assertThat(bytesRead).isEqualTo(10);
      assertThat(dst.array()).isEqualTo(new byte[] {15, 16, 17, 18, 19, 20, 21, 22, 23, 24});
      assertThat(recordedMetrics)
          .contains(GcsAnalyticsCoreTelemetryConstants.Metric.SMALL_OBJECT_CACHE_HIT);
      assertThat(recordedMetrics)
          .doesNotContain(GcsAnalyticsCoreTelemetryConstants.Metric.SMALL_OBJECT_CACHE_MISS);
    }
  }

  @Test
  void isApplicable_fileInfo_missingOrNonPositiveContentGeneration_returnsFalse() {
    GcsFileInfo missingGenFile =
        FILE_INFO.toBuilder()
            .setItemInfo(
                ITEM_INFO.toBuilder()
                    .setItemId(
                        GcsItemId.builder()
                            .setBucketName("b")
                            .setObjectName("test.parquet")
                            .build())
                    .build())
            .build();
    GcsFileInfo zeroGenFile =
        FILE_INFO.toBuilder()
            .setItemInfo(
                ITEM_INFO.toBuilder()
                    .setItemId(
                        GcsItemId.builder()
                            .setBucketName("b")
                            .setObjectName("test.parquet")
                            .setContentGeneration(0L)
                            .build())
                    .build())
            .build();
    GcsFileInfo negativeGenFile =
        FILE_INFO.toBuilder()
            .setItemInfo(
                ITEM_INFO.toBuilder()
                    .setItemId(
                        GcsItemId.builder()
                            .setBucketName("b")
                            .setObjectName("test.parquet")
                            .setContentGeneration(-1L)
                            .build())
                    .build())
            .build();
    GcsFileInfo negativeSizeFile =
        FILE_INFO.toBuilder().setItemInfo(ITEM_INFO.toBuilder().setSize(-1L).build()).build();

    assertThat(optimizer.isApplicable(missingGenFile)).isFalse();
    assertThat(optimizer.isApplicable(zeroGenFile)).isFalse();
    assertThat(optimizer.isApplicable(negativeGenFile)).isFalse();
    assertThat(optimizer.isApplicable(negativeSizeFile)).isFalse();
  }

  @Test
  void read_missingOrNonPositiveContentGeneration_bypassesSharedCache() throws IOException {
    GcsItemId unpinnedId =
        GcsItemId.builder().setBucketName("b").setObjectName("test.parquet").build();
    GcsItemId zeroGenId =
        GcsItemId.builder()
            .setBucketName("b")
            .setObjectName("test.parquet")
            .setContentGeneration(0L)
            .build();
    byte[] staleData = new byte[100];
    Arrays.fill(staleData, (byte) 0x11);
    byte[] updatedData = new byte[100];
    for (int i = 0; i < updatedData.length; i++) {
      updatedData[i] = (byte) (i + 20);
    }

    cacheManager.getSmallObject(unpinnedId, id -> ByteBuffer.wrap(staleData.clone()));
    cacheManager.getSmallObject(zeroGenId, id -> ByteBuffer.wrap(staleData.clone()));
    fakeFileSystem
        .getCacheManager()
        .getSmallObject(unpinnedId, id -> ByteBuffer.wrap(staleData.clone()));
    fakeFileSystem
        .getCacheManager()
        .getSmallObject(zeroGenId, id -> ByteBuffer.wrap(staleData.clone()));

    FakeGcsClientImpl.storage.create(
        BlobInfo.newBuilder("b", "test.parquet", 2L).build(), updatedData);

    GcsFileInfo unpinnedFileInfo =
        FILE_INFO.toBuilder()
            .setItemInfo(GcsItemInfo.builder().setItemId(unpinnedId).setSize(100).build())
            .build();
    GcsFileInfo zeroGenFileInfo =
        FILE_INFO.toBuilder()
            .setItemInfo(GcsItemInfo.builder().setItemId(zeroGenId).setSize(100).build())
            .build();

    try (VectoredSeekableByteChannel updatedSource =
        fakeFileSystem.open(unpinnedFileInfo, readOptions)) {
      optimizer.onOpen(unpinnedFileInfo, cacheManager);
      ByteBuffer dst = ByteBuffer.allocate(10);
      assertThat(optimizer.read(0, dst, updatedSource)).isEqualTo(0);

      SmallObjectOptimizer zeroGenOptimizer =
          new SmallObjectOptimizer(cacheOptions, readOptions, telemetry);
      zeroGenOptimizer.onOpen(zeroGenFileInfo, cacheManager);
      dst.clear();
      assertThat(zeroGenOptimizer.read(0, dst, updatedSource)).isEqualTo(0);
    }

    try (GoogleCloudStorageInputStream stream =
        GoogleCloudStorageInputStream.create(fakeFileSystem, unpinnedFileInfo)) {
      byte[] actual = new byte[100];
      stream.readFully(0, actual, 0, actual.length);
      assertThat(actual).isEqualTo(updatedData);
    }

    try (GoogleCloudStorageInputStream stream =
        GoogleCloudStorageInputStream.create(fakeFileSystem, zeroGenFileInfo)) {
      byte[] actual = new byte[100];
      stream.readFully(0, actual, 0, actual.length);
      assertThat(actual).isEqualTo(updatedData);
    }

    byte[] largerData = new byte[150];
    for (int i = 0; i < largerData.length; i++) {
      largerData[i] = (byte) (i + 30);
    }
    FakeGcsClientImpl.storage.create(
        BlobInfo.newBuilder("b", "test.parquet", 3L).build(), largerData);
    GcsFileInfo largerUnpinnedFileInfo =
        FILE_INFO.toBuilder()
            .setItemInfo(GcsItemInfo.builder().setItemId(unpinnedId).setSize(150).build())
            .build();

    try (GoogleCloudStorageInputStream stream =
        GoogleCloudStorageInputStream.create(fakeFileSystem, largerUnpinnedFileInfo)) {
      byte[] tail = new byte[40];
      stream.seek(110);
      stream.readFully(110, tail, 0, tail.length);
      assertThat(tail).isEqualTo(Arrays.copyOfRange(largerData, 110, 150));
    }
  }

  @Test
  void readVectored_missingOrNonPositiveContentGeneration_bypassesSharedCache() throws IOException {
    GcsItemId unpinnedId =
        GcsItemId.builder().setBucketName("b").setObjectName("test.parquet").build();
    GcsItemId zeroGenId =
        GcsItemId.builder()
            .setBucketName("b")
            .setObjectName("test.parquet")
            .setContentGeneration(0L)
            .build();
    byte[] cachedData = new byte[100];
    Arrays.fill(cachedData, (byte) 0x33);
    cacheManager.getSmallObject(unpinnedId, id -> ByteBuffer.wrap(cachedData.clone()));
    cacheManager.getSmallObject(zeroGenId, id -> ByteBuffer.wrap(cachedData.clone()));

    GcsFileInfo unpinnedFileInfo =
        FILE_INFO.toBuilder()
            .setItemInfo(GcsItemInfo.builder().setItemId(unpinnedId).setSize(100).build())
            .build();
    GcsObjectRange unpinnedRange =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    List<GcsObjectRange> unpinnedRanges = List.of(unpinnedRange);
    optimizer.onOpen(unpinnedFileInfo, cacheManager);
    List<GcsObjectRange> unpinnedRemaining =
        optimizer.readVectored(unpinnedRanges, ByteBuffer::allocate);
    assertThat(unpinnedRemaining).isSameInstanceAs(unpinnedRanges);
    assertThat(unpinnedRange.getByteBufferFuture().isDone()).isFalse();

    GcsFileInfo zeroGenFileInfo =
        FILE_INFO.toBuilder()
            .setItemInfo(GcsItemInfo.builder().setItemId(zeroGenId).setSize(100).build())
            .build();
    GcsObjectRange zeroGenRange =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    List<GcsObjectRange> zeroGenRanges = List.of(zeroGenRange);
    SmallObjectOptimizer zeroGenOptimizer =
        new SmallObjectOptimizer(cacheOptions, readOptions, telemetry);
    zeroGenOptimizer.onOpen(zeroGenFileInfo, cacheManager);
    List<GcsObjectRange> zeroGenRemaining =
        zeroGenOptimizer.readVectored(zeroGenRanges, ByteBuffer::allocate);
    assertThat(zeroGenRemaining).isSameInstanceAs(zeroGenRanges);
    assertThat(zeroGenRange.getByteBufferFuture().isDone()).isFalse();
  }

  @Test
  void read_pinnedDifferentGenerations_cachesAndServesEachGenerationIndependently()
      throws IOException {
    GcsItemId gen1Id =
        GcsItemId.builder()
            .setBucketName("b")
            .setObjectName("versioned.parquet")
            .setContentGeneration(1L)
            .build();
    GcsItemId gen2Id =
        GcsItemId.builder()
            .setBucketName("b")
            .setObjectName("versioned.parquet")
            .setContentGeneration(2L)
            .build();
    GcsFileInfo gen1FileInfo =
        GcsFileInfo.builder()
            .setItemInfo(GcsItemInfo.builder().setItemId(gen1Id).setSize(100).build())
            .setUri(URI.create("gs://b/versioned.parquet"))
            .setAttributes(ImmutableMap.of())
            .build();
    GcsFileInfo gen2FileInfo =
        gen1FileInfo.toBuilder()
            .setItemInfo(GcsItemInfo.builder().setItemId(gen2Id).setSize(100).build())
            .build();

    byte[] gen1Data = new byte[100];
    Arrays.fill(gen1Data, (byte) 0x41);
    byte[] gen2Data = new byte[100];
    Arrays.fill(gen2Data, (byte) 0x42);

    FakeGcsClientImpl.storage.create(
        BlobInfo.newBuilder("b", "versioned.parquet", 1L).build(), gen1Data);
    try (VectoredSeekableByteChannel gen1Source = fakeFileSystem.open(gen1FileInfo, readOptions)) {
      SmallObjectOptimizer gen1Optimizer =
          new SmallObjectOptimizer(cacheOptions, readOptions, telemetry);
      gen1Optimizer.onOpen(gen1FileInfo, cacheManager);
      ByteBuffer dst1 = ByteBuffer.allocate(10);
      assertThat(gen1Optimizer.read(0, dst1, gen1Source)).isEqualTo(10);
      assertThat(dst1.array()).isEqualTo(Arrays.copyOf(gen1Data, 10));
    }

    FakeGcsClientImpl.storage.create(
        BlobInfo.newBuilder("b", "versioned.parquet", 2L).build(), gen2Data);
    try (VectoredSeekableByteChannel gen2Source = fakeFileSystem.open(gen2FileInfo, readOptions)) {
      SmallObjectOptimizer gen2Optimizer =
          new SmallObjectOptimizer(cacheOptions, readOptions, telemetry);
      gen2Optimizer.onOpen(gen2FileInfo, cacheManager);
      ByteBuffer dst2 = ByteBuffer.allocate(10);
      assertThat(gen2Optimizer.read(0, dst2, gen2Source)).isEqualTo(10);
      assertThat(dst2.array()).isEqualTo(Arrays.copyOf(gen2Data, 10));
    }

    FakeGcsClientImpl.storage.delete("b", "versioned.parquet");

    SmallObjectOptimizer warmGen1Optimizer =
        new SmallObjectOptimizer(cacheOptions, readOptions, telemetry);
    warmGen1Optimizer.onOpen(gen1FileInfo, cacheManager);
    ByteBuffer warmDst1 = ByteBuffer.allocate(10);
    assertThat(warmGen1Optimizer.read(10, warmDst1, realSource)).isEqualTo(10);
    assertThat(warmDst1.array()).isEqualTo(Arrays.copyOfRange(gen1Data, 10, 20));

    SmallObjectOptimizer warmGen2Optimizer =
        new SmallObjectOptimizer(cacheOptions, readOptions, telemetry);
    warmGen2Optimizer.onOpen(gen2FileInfo, cacheManager);
    ByteBuffer warmDst2 = ByteBuffer.allocate(10);
    assertThat(warmGen2Optimizer.read(10, warmDst2, realSource)).isEqualTo(10);
    assertThat(warmDst2.array()).isEqualTo(Arrays.copyOfRange(gen2Data, 10, 20));
  }

  @Test
  void read_and_readVectored_cachedBufferSizeMismatch_fallsBackToDelegate() throws IOException {
    for (int cachedLength : new int[] {50, 150}) {
      AnalyticsCacheManager mismatchedCacheManager = new AnalyticsCacheManager(cacheOptions);
      byte[] mismatchedBytes = new byte[cachedLength];
      Arrays.fill(mismatchedBytes, (byte) 0x55);
      mismatchedCacheManager.getSmallObject(ITEM_ID, id -> ByteBuffer.wrap(mismatchedBytes));

      List<Metric> recordedMetrics = new ArrayList<>();
      OperationListener listener =
          new OperationListener() {
            @Override
            public void onOperationStart(Operation operation) {}

            @Override
            public void onOperationEnd(Operation operation, Map<MetricKey, Long> metrics) {
              for (MetricKey key : metrics.keySet()) {
                recordedMetrics.add(key.getMetric());
              }
            }
          };

      try (Telemetry mismatchTelemetry = new Telemetry(ImmutableList.of(listener))) {
        SmallObjectOptimizer mismatchOptimizer =
            new SmallObjectOptimizer(cacheOptions, readOptions, mismatchTelemetry);
        mismatchOptimizer.onOpen(FILE_INFO, mismatchedCacheManager);

        ByteBuffer dst = ByteBuffer.allocate(10);
        int bytesRead = mismatchOptimizer.read(60, dst, realSource);
        assertThat(bytesRead).isEqualTo(0);

        GcsObjectRange range =
            GcsObjectRange.builder()
                .setOffset(60)
                .setLength(10)
                .setByteBufferFuture(new CompletableFuture<>())
                .build();
        List<GcsObjectRange> ranges = List.of(range);
        List<GcsObjectRange> remaining =
            mismatchOptimizer.readVectored(ranges, ByteBuffer::allocate);

        assertThat(remaining).isSameInstanceAs(ranges);
        assertThat(range.getByteBufferFuture().isDone()).isFalse();
        assertThat(recordedMetrics)
            .doesNotContain(GcsAnalyticsCoreTelemetryConstants.Metric.SMALL_OBJECT_CACHE_HIT);
      }
    }
  }
}
