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
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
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
import com.google.cloud.gcs.analyticscore.core.channel.SmartReadChannel;
import com.google.cloud.storage.BlobInfo;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.EOFException;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.AdditionalAnswers;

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
    when(mockSource.getItemInfo()).thenReturn(ITEM_INFO);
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

  @ParameterizedTest
  @NullSource
  @ValueSource(longs = {0L, -1L})
  void isApplicable_fileInfo_missingOrNonPositiveContentGeneration_returnsFalse(
      Long contentGeneration) {
    GcsFileInfo fileInfo = createTestFileInfo(contentGeneration, 100L);

    assertThat(optimizer.isApplicable(fileInfo)).isFalse();
  }

  @Test
  void isApplicable_fileInfo_negativeSize_returnsFalse() {
    GcsFileInfo negativeSizeFile = createTestFileInfo(1L, -1L);

    assertThat(optimizer.isApplicable(negativeSizeFile)).isFalse();
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(longs = {0L, -1L})
  void read_missingOrNonPositiveContentGeneration_bypassesSharedCache(Long contentGeneration)
      throws IOException {
    GcsItemId itemId = createTestItemId(contentGeneration);
    byte[] staleData = new byte[100];
    Arrays.fill(staleData, (byte) 0x11);
    byte[] updatedData = new byte[100];
    for (int i = 0; i < updatedData.length; i++) {
      updatedData[i] = (byte) (i + 20);
    }

    cacheManager.getSmallObject(itemId, id -> ByteBuffer.wrap(staleData.clone()));
    FakeGcsClientImpl.storage.create(
        BlobInfo.newBuilder("b", "test.parquet", 2L).build(), updatedData);

    GcsFileInfo fileInfo = createTestFileInfo(contentGeneration, 100L);
    try (VectoredSeekableByteChannel updatedSource = fakeFileSystem.open(fileInfo, readOptions)) {
      optimizer.onOpen(fileInfo, cacheManager);
      ByteBuffer dst = ByteBuffer.allocate(10);

      int bytesRead = optimizer.read(0, dst, updatedSource);

      assertThat(bytesRead).isEqualTo(0);
    }
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(longs = {0L, -1L})
  void read_missingOrNonPositiveContentGeneration_doesNotPopulateSharedCache(Long contentGeneration)
      throws IOException {
    GcsItemId itemId = createTestItemId(contentGeneration);
    GcsFileInfo fileInfo = createTestFileInfo(contentGeneration, 100L);
    optimizer.onOpen(fileInfo, cacheManager);

    assertThat(optimizer.read(0, ByteBuffer.allocate(10), realSource)).isEqualTo(0);
    IOException missException =
        assertThrows(
            IOException.class,
            () ->
                cacheManager.getSmallObject(
                    itemId,
                    id -> {
                      throw new IOException("cache miss");
                    }));
    assertThat(missException).hasMessageThat().contains("cache miss");
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(longs = {0L})
  void inputStream_missingOrNonPositiveContentGeneration_readsUpdatedSameSizeObject(
      Long contentGeneration) throws IOException {
    GcsItemId itemId = createTestItemId(contentGeneration);
    byte[] staleData = new byte[100];
    Arrays.fill(staleData, (byte) 0x11);
    byte[] updatedData = new byte[100];
    for (int i = 0; i < updatedData.length; i++) {
      updatedData[i] = (byte) (i + 20);
    }

    fakeFileSystem
        .getCacheManager()
        .getSmallObject(itemId, id -> ByteBuffer.wrap(staleData.clone()));
    FakeGcsClientImpl.storage.create(
        BlobInfo.newBuilder("b", "test.parquet", 2L).build(), updatedData);

    GcsFileInfo fileInfo = createTestFileInfo(contentGeneration, 100L);
    try (GoogleCloudStorageInputStream stream =
        GoogleCloudStorageInputStream.create(fakeFileSystem, fileInfo)) {
      byte[] actual = new byte[100];
      stream.readFully(0, actual, 0, actual.length);
      assertThat(actual).isEqualTo(updatedData);
    }
  }

  @Test
  void inputStream_missingContentGeneration_readsUpdatedLargerObject() throws IOException {
    GcsItemId unpinnedId = createTestItemId(null);
    byte[] staleData = new byte[100];
    Arrays.fill(staleData, (byte) 0x11);
    fakeFileSystem
        .getCacheManager()
        .getSmallObject(unpinnedId, id -> ByteBuffer.wrap(staleData.clone()));

    byte[] largerData = new byte[150];
    for (int i = 0; i < largerData.length; i++) {
      largerData[i] = (byte) (i + 30);
    }
    FakeGcsClientImpl.storage.create(
        BlobInfo.newBuilder("b", "test.parquet", 3L).build(), largerData);
    GcsFileInfo largerUnpinnedFileInfo = createTestFileInfo(null, 150L);

    try (GoogleCloudStorageInputStream stream =
        GoogleCloudStorageInputStream.create(fakeFileSystem, largerUnpinnedFileInfo)) {
      byte[] tail = new byte[40];
      stream.readFully(110, tail, 0, tail.length);
      assertThat(tail).isEqualTo(Arrays.copyOfRange(largerData, 110, 150));
    } finally {
      FakeGcsClientImpl.storage.delete("b", "test.parquet");
    }
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(longs = {0L})
  void inputStream_missingOrZeroContentGeneration_readTailReadsUpdatedObject(Long contentGeneration)
      throws IOException {
    GcsItemId itemId = createTestItemId(contentGeneration);
    byte[] staleData = new byte[100];
    Arrays.fill(staleData, (byte) 0x11);
    byte[] updatedData = new byte[100];
    for (int i = 0; i < updatedData.length; i++) {
      updatedData[i] = (byte) (i + 20);
    }

    fakeFileSystem
        .getCacheManager()
        .getSmallObject(itemId, id -> ByteBuffer.wrap(staleData.clone()));
    FakeGcsClientImpl.storage.create(
        BlobInfo.newBuilder("b", "test.parquet", 2L).build(), updatedData);

    GcsFileInfo fileInfo = createTestFileInfo(contentGeneration, 100L);
    try (GoogleCloudStorageInputStream stream =
        GoogleCloudStorageInputStream.create(fakeFileSystem, fileInfo)) {
      byte[] tail = new byte[40];
      int bytesRead = stream.readTail(tail, 0, tail.length);
      assertThat(bytesRead).isEqualTo(40);
      assertThat(tail).isEqualTo(Arrays.copyOfRange(updatedData, 60, 100));
    } finally {
      FakeGcsClientImpl.storage.delete("b", "test.parquet");
    }
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(longs = {0L})
  void inputStream_missingOrZeroContentGeneration_readVectoredReadsUpdatedObject(
      Long contentGeneration) throws Exception {
    GcsItemId itemId = createTestItemId(contentGeneration);
    byte[] staleData = new byte[100];
    Arrays.fill(staleData, (byte) 0x11);
    byte[] updatedData = new byte[100];
    for (int i = 0; i < updatedData.length; i++) {
      updatedData[i] = (byte) (i + 20);
    }

    fakeFileSystem
        .getCacheManager()
        .getSmallObject(itemId, id -> ByteBuffer.wrap(staleData.clone()));
    FakeGcsClientImpl.storage.create(
        BlobInfo.newBuilder("b", "test.parquet", 2L).build(), updatedData);

    GcsFileInfo fileInfo = createTestFileInfo(contentGeneration, 100L);
    try (GoogleCloudStorageInputStream stream =
        GoogleCloudStorageInputStream.create(fakeFileSystem, fileInfo)) {
      GcsObjectRange headRange =
          GcsObjectRange.builder()
              .setOffset(0)
              .setLength(25)
              .setByteBufferFuture(new CompletableFuture<>())
              .build();
      GcsObjectRange tailRange =
          GcsObjectRange.builder()
              .setOffset(60)
              .setLength(40)
              .setByteBufferFuture(new CompletableFuture<>())
              .build();

      stream.readVectored(List.of(headRange, tailRange), ByteBuffer::allocate);

      ByteBuffer headBuffer = headRange.getByteBufferFuture().get();
      byte[] headBytes = new byte[headBuffer.remaining()];
      headBuffer.get(headBytes);
      assertThat(headBytes).isEqualTo(Arrays.copyOfRange(updatedData, 0, 25));

      ByteBuffer tailBuffer = tailRange.getByteBufferFuture().get();
      byte[] tailBytes = new byte[tailBuffer.remaining()];
      tailBuffer.get(tailBytes);
      assertThat(tailBytes).isEqualTo(Arrays.copyOfRange(updatedData, 60, 100));
    } finally {
      FakeGcsClientImpl.storage.delete("b", "test.parquet");
    }
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(longs = {0L, -1L})
  void readVectored_missingOrNonPositiveContentGeneration_bypassesSharedCache(
      Long contentGeneration) throws IOException {
    GcsItemId itemId = createTestItemId(contentGeneration);
    byte[] cachedData = new byte[100];
    Arrays.fill(cachedData, (byte) 0x33);
    cacheManager.getSmallObject(itemId, id -> ByteBuffer.wrap(cachedData.clone()));

    GcsFileInfo fileInfo = createTestFileInfo(contentGeneration, 100L);
    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    List<GcsObjectRange> ranges = List.of(range);
    optimizer.onOpen(fileInfo, cacheManager);

    List<GcsObjectRange> remaining = optimizer.readVectored(ranges, ByteBuffer::allocate);

    assertThat(remaining).isSameInstanceAs(ranges);
    assertThat(range.getByteBufferFuture().isDone()).isFalse();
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

    try {
      FakeGcsClientImpl.storage.create(
          BlobInfo.newBuilder("b", "versioned.parquet", 1L).build(), gen1Data);
      try (VectoredSeekableByteChannel gen1Source =
          fakeFileSystem.open(gen1FileInfo, readOptions)) {
        SmallObjectOptimizer gen1Optimizer =
            new SmallObjectOptimizer(cacheOptions, readOptions, telemetry);
        gen1Optimizer.onOpen(gen1FileInfo, cacheManager);
        ByteBuffer dst1 = ByteBuffer.allocate(10);
        assertThat(gen1Optimizer.read(0, dst1, gen1Source)).isEqualTo(10);
        assertThat(dst1.array()).isEqualTo(Arrays.copyOf(gen1Data, 10));
      }

      FakeGcsClientImpl.storage.create(
          BlobInfo.newBuilder("b", "versioned.parquet", 2L).build(), gen2Data);
      try (VectoredSeekableByteChannel gen2Source =
          fakeFileSystem.open(gen2FileInfo, readOptions)) {
        SmallObjectOptimizer gen2Optimizer =
            new SmallObjectOptimizer(cacheOptions, readOptions, telemetry);
        gen2Optimizer.onOpen(gen2FileInfo, cacheManager);
        ByteBuffer dst2 = ByteBuffer.allocate(10);
        assertThat(gen2Optimizer.read(0, dst2, gen2Source)).isEqualTo(10);
        assertThat(dst2.array()).isEqualTo(Arrays.copyOf(gen2Data, 10));
      }
    } finally {
      FakeGcsClientImpl.storage.delete("b", "versioned.parquet");
    }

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
  void onOpen_withItemIdAfterPinnedFileInfo_resetsStreamLocalState() throws IOException {
    optimizer.onOpen(FILE_INFO, cacheManager);
    assertThat(optimizer.read(0, ByteBuffer.allocate(10), realSource)).isEqualTo(10);

    optimizer.onOpen(ITEM_ID, cacheManager);

    assertThat(optimizer.read(0, ByteBuffer.allocate(10), realSource)).isEqualTo(0);
  }

  @Test
  void onOpen_afterCacheBypassed_resetsCacheBypassedFlag() throws IOException {
    AnalyticsCacheManager mismatchedCacheManager = new AnalyticsCacheManager(cacheOptions);
    mismatchedCacheManager.getSmallObject(ITEM_ID, id -> ByteBuffer.wrap(new byte[50]));
    optimizer.onOpen(FILE_INFO, mismatchedCacheManager);
    assertThat(optimizer.read(0, ByteBuffer.allocate(10), realSource)).isEqualTo(0);

    optimizer.onOpen(FILE_INFO, cacheManager);
    ByteBuffer dst = ByteBuffer.allocate(10);

    assertThat(optimizer.read(0, dst, realSource)).isEqualTo(10);
    assertThat(dst.array()).isEqualTo(new byte[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9});
  }

  @ParameterizedTest
  @ValueSource(ints = {50, 150})
  void read_cachedBufferSizeMismatch_fallsBackAndSkipsSubsequentCacheLookups(int cachedLength)
      throws IOException {
    AnalyticsCacheManager spyCacheManager = spy(new AnalyticsCacheManager(cacheOptions));
    byte[] mismatchedBytes = new byte[cachedLength];
    Arrays.fill(mismatchedBytes, (byte) 0x55);
    spyCacheManager.getSmallObject(ITEM_ID, id -> ByteBuffer.wrap(mismatchedBytes));

    List<Metric> recordedMetrics = new ArrayList<>();
    try (Telemetry mismatchTelemetry = createMetricRecordingTelemetry(recordedMetrics)) {
      SmallObjectOptimizer mismatchOptimizer =
          new SmallObjectOptimizer(cacheOptions, readOptions, mismatchTelemetry);
      mismatchOptimizer.onOpen(FILE_INFO, spyCacheManager);

      ByteBuffer dst = ByteBuffer.allocate(10);
      assertThat(mismatchOptimizer.read(60, dst, realSource)).isEqualTo(0);
      dst.clear();
      assertThat(mismatchOptimizer.read(20, dst, realSource)).isEqualTo(0);

      GcsObjectRange range =
          GcsObjectRange.builder()
              .setOffset(60)
              .setLength(10)
              .setByteBufferFuture(new CompletableFuture<>())
              .build();
      List<GcsObjectRange> ranges = List.of(range);
      assertThat(mismatchOptimizer.readVectored(ranges, ByteBuffer::allocate))
          .isSameInstanceAs(ranges);
      assertThat(range.getByteBufferFuture().isDone()).isFalse();

      // 1 initial seed in this test + 1 lookup on the first read() = 2 total calls.
      verify(spyCacheManager, times(2)).getSmallObject(any(), any());
      verify(spyCacheManager, never()).invalidateSmallObject(any());
      assertThat(recordedMetrics)
          .doesNotContain(GcsAnalyticsCoreTelemetryConstants.Metric.SMALL_OBJECT_CACHE_HIT);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {50, 150})
  void readVectored_cachedBufferSizeMismatch_fallsBackAndSkipsSubsequentCacheLookups(
      int cachedLength) throws IOException {
    AnalyticsCacheManager spyCacheManager = spy(new AnalyticsCacheManager(cacheOptions));
    byte[] mismatchedBytes = new byte[cachedLength];
    Arrays.fill(mismatchedBytes, (byte) 0x55);
    spyCacheManager.getSmallObject(ITEM_ID, id -> ByteBuffer.wrap(mismatchedBytes));

    List<Metric> recordedMetrics = new ArrayList<>();
    try (Telemetry mismatchTelemetry = createMetricRecordingTelemetry(recordedMetrics)) {
      SmallObjectOptimizer mismatchOptimizer =
          new SmallObjectOptimizer(cacheOptions, readOptions, mismatchTelemetry);
      mismatchOptimizer.onOpen(FILE_INFO, spyCacheManager);

      GcsObjectRange firstRange =
          GcsObjectRange.builder()
              .setOffset(60)
              .setLength(10)
              .setByteBufferFuture(new CompletableFuture<>())
              .build();
      List<GcsObjectRange> firstRanges = List.of(firstRange);
      assertThat(mismatchOptimizer.readVectored(firstRanges, ByteBuffer::allocate))
          .isSameInstanceAs(firstRanges);
      assertThat(firstRange.getByteBufferFuture().isDone()).isFalse();

      GcsObjectRange secondRange =
          GcsObjectRange.builder()
              .setOffset(20)
              .setLength(10)
              .setByteBufferFuture(new CompletableFuture<>())
              .build();
      List<GcsObjectRange> secondRanges = List.of(secondRange);
      assertThat(mismatchOptimizer.readVectored(secondRanges, ByteBuffer::allocate))
          .isSameInstanceAs(secondRanges);
      assertThat(secondRange.getByteBufferFuture().isDone()).isFalse();
      assertThat(mismatchOptimizer.read(20, ByteBuffer.allocate(10), realSource)).isEqualTo(0);

      // 1 initial seed in this test + 1 lookup on the first readVectored() = 2 total calls.
      verify(spyCacheManager, times(2)).getSmallObject(any(), any());
      verify(spyCacheManager, never()).invalidateSmallObject(any());
      assertThat(recordedMetrics)
          .doesNotContain(GcsAnalyticsCoreTelemetryConstants.Metric.SMALL_OBJECT_CACHE_HIT);
    }
  }

  @Test
  void inputStream_cachedBufferSizeMismatch_readsDelegateBytes() throws IOException {
    byte[] expectedBytes = new byte[100];
    for (int i = 0; i < expectedBytes.length; i++) {
      expectedBytes[i] = (byte) i;
    }
    byte[] mismatchedBytes = new byte[50];
    Arrays.fill(mismatchedBytes, (byte) 0x55);
    fakeFileSystem
        .getCacheManager()
        .getSmallObject(ITEM_ID, id -> ByteBuffer.wrap(mismatchedBytes));

    try (GoogleCloudStorageInputStream stream =
        GoogleCloudStorageInputStream.create(fakeFileSystem, FILE_INFO)) {
      byte[] actual = new byte[100];
      stream.readFully(0, actual, 0, actual.length);
      assertThat(actual).isEqualTo(expectedBytes);
    }
  }

  @Test
  void readVectored_zeroByteCachedObject_zeroLengthRange_completesWithEmptyBuffer()
      throws Exception {
    GcsItemId emptyId =
        GcsItemId.builder()
            .setBucketName("b")
            .setObjectName("empty.parquet")
            .setContentGeneration(1L)
            .build();
    GcsFileInfo emptyFileInfo =
        GcsFileInfo.builder()
            .setItemInfo(GcsItemInfo.builder().setItemId(emptyId).setSize(0L).build())
            .setUri(URI.create("gs://b/empty.parquet"))
            .setAttributes(ImmutableMap.of())
            .build();
    cacheManager.getSmallObject(emptyId, id -> ByteBuffer.allocate(0));
    optimizer.onOpen(emptyFileInfo, cacheManager);

    GcsObjectRange zeroRange =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(0)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    AtomicBoolean allocateCalled = new AtomicBoolean(false);
    List<GcsObjectRange> remaining =
        optimizer.readVectored(
            List.of(zeroRange),
            size -> {
              allocateCalled.set(true);
              return ByteBuffer.allocate(size);
            });

    assertThat(remaining).isEmpty();
    assertThat(allocateCalled.get()).isFalse();
    assertThat(zeroRange.getByteBufferFuture().get().remaining()).isEqualTo(0);
  }

  @Test
  void readVectored_zeroLengthRangeAtEof_completesWithEmptyBuffer() throws Exception {
    optimizer.onOpen(FILE_INFO, cacheManager);
    optimizer.read(0, ByteBuffer.allocate(10), realSource);

    GcsObjectRange eofZeroRange =
        GcsObjectRange.builder()
            .setOffset(100)
            .setLength(0)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    AtomicBoolean allocateCalled = new AtomicBoolean(false);
    List<GcsObjectRange> remaining =
        optimizer.readVectored(
            List.of(eofZeroRange),
            size -> {
              allocateCalled.set(true);
              return ByteBuffer.allocate(size);
            });

    assertThat(remaining).isEmpty();
    assertThat(allocateCalled.get()).isFalse();
    assertThat(eofZeroRange.getByteBufferFuture().get().remaining()).isEqualTo(0);
  }

  @Test
  void readVectored_negativeOffsetWithValidSibling_failsInvalidRangeAndCompletesSibling()
      throws Exception {
    optimizer.onOpen(FILE_INFO, cacheManager);
    optimizer.read(0, ByteBuffer.allocate(10), realSource);

    GcsObjectRange negativeOffsetRange =
        GcsObjectRange.builder()
            .setOffset(-1)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    GcsObjectRange validSibling =
        GcsObjectRange.builder()
            .setOffset(10)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();

    List<GcsObjectRange> remaining =
        optimizer.readVectored(List.of(negativeOffsetRange, validSibling), ByteBuffer::allocate);

    assertThat(remaining).isEmpty();
    ExecutionException exception =
        assertThrows(
            ExecutionException.class, () -> negativeOffsetRange.getByteBufferFuture().get());
    assertThat(exception).hasCauseThat().isInstanceOf(EOFException.class);
    assertThat(exception).hasCauseThat().hasMessageThat().contains("Invalid seek offset");

    ByteBuffer siblingBuffer = validSibling.getByteBufferFuture().get();
    byte[] siblingBytes = new byte[siblingBuffer.remaining()];
    siblingBuffer.get(siblingBytes);
    assertThat(siblingBytes).isEqualTo(new byte[] {10, 11, 12, 13, 14, 15, 16, 17, 18, 19});
  }

  @Test
  void readVectored_negativeLengthWithValidSibling_failsInvalidRangeAndCompletesSibling()
      throws Exception {
    optimizer.onOpen(FILE_INFO, cacheManager);
    optimizer.read(0, ByteBuffer.allocate(10), realSource);

    GcsObjectRange negativeLengthRange =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(-5)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    GcsObjectRange validSibling =
        GcsObjectRange.builder()
            .setOffset(20)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();

    List<GcsObjectRange> remaining =
        optimizer.readVectored(List.of(negativeLengthRange, validSibling), ByteBuffer::allocate);

    assertThat(remaining).isEmpty();
    ExecutionException exception =
        assertThrows(
            ExecutionException.class, () -> negativeLengthRange.getByteBufferFuture().get());
    assertThat(exception).hasCauseThat().isInstanceOf(IllegalArgumentException.class);
    assertThat(exception).hasCauseThat().hasMessageThat().contains("Invalid range length");

    ByteBuffer siblingBuffer = validSibling.getByteBufferFuture().get();
    byte[] siblingBytes = new byte[siblingBuffer.remaining()];
    siblingBuffer.get(siblingBytes);
    assertThat(siblingBytes).isEqualTo(new byte[] {20, 21, 22, 23, 24, 25, 26, 27, 28, 29});
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("mismatchedDelegateItemInfos")
  void read_delegateItemInfoMismatchOnCacheMiss_bypassesAndLeavesCacheUnpopulated(
      String caseName, GcsItemInfo delegateItemInfo) throws IOException {
    AnalyticsCacheManager spyCacheManager = spy(new AnalyticsCacheManager(cacheOptions));
    List<Metric> recordedMetrics = new ArrayList<>();
    VectoredSeekableByteChannel mockSource = mock(VectoredSeekableByteChannel.class);
    when(mockSource.getItemInfo()).thenReturn(delegateItemInfo);

    try (Telemetry mismatchTelemetry = createMetricRecordingTelemetry(recordedMetrics)) {
      SmallObjectOptimizer mismatchOptimizer =
          new SmallObjectOptimizer(cacheOptions, readOptions, mismatchTelemetry);
      mismatchOptimizer.onOpen(FILE_INFO, spyCacheManager);

      assertThat(mismatchOptimizer.read(0, ByteBuffer.allocate(10), mockSource)).isEqualTo(0);
      assertThat(mismatchOptimizer.read(20, ByteBuffer.allocate(10), mockSource)).isEqualTo(0);

      GcsObjectRange range =
          GcsObjectRange.builder()
              .setOffset(10)
              .setLength(10)
              .setByteBufferFuture(new CompletableFuture<>())
              .build();
      List<GcsObjectRange> ranges = List.of(range);
      assertThat(mismatchOptimizer.readVectored(ranges, ByteBuffer::allocate))
          .isSameInstanceAs(ranges);
      assertThat(range.getByteBufferFuture().isDone()).isFalse();

      verify(mockSource, never()).read(any());
      verify(spyCacheManager, times(1)).getSmallObject(any(), any());
      assertThat(recordedMetrics)
          .doesNotContain(GcsAnalyticsCoreTelemetryConstants.Metric.SMALL_OBJECT_CACHE_HIT);
      assertThat(recordedMetrics)
          .doesNotContain(GcsAnalyticsCoreTelemetryConstants.Metric.SMALL_OBJECT_CACHE_MISS);

      IOException missException =
          assertThrows(
              IOException.class,
              () ->
                  spyCacheManager.getSmallObject(
                      ITEM_ID,
                      id -> {
                        throw new IOException("cache miss");
                      }));
      assertThat(missException).hasMessageThat().contains("cache miss");
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("mismatchedDelegateItemInfos")
  void smartReadChannel_delegateItemInfoMismatchOnCacheMiss_fallsBackToDelegateBytes(
      String caseName, GcsItemInfo delegateItemInfo) throws IOException {
    AnalyticsCacheManager spyCacheManager = spy(new AnalyticsCacheManager(cacheOptions));
    List<Metric> recordedMetrics = new ArrayList<>();
    VectoredSeekableByteChannel delegate =
        mock(VectoredSeekableByteChannel.class, AdditionalAnswers.delegatesTo(realSource));
    doReturn(delegateItemInfo).when(delegate).getItemInfo();

    try (Telemetry mismatchTelemetry = createMetricRecordingTelemetry(recordedMetrics);
        VectoredSeekableByteChannel channel =
            SmartReadChannel.builder()
                .setDelegate(delegate)
                .setFileInfo(FILE_INFO)
                .setCacheManager(spyCacheManager)
                .addOptimizer(
                    new SmallObjectOptimizer(cacheOptions, readOptions, mismatchTelemetry))
                .build()) {
      ByteBuffer firstRead = ByteBuffer.allocate(10);
      assertThat(channel.read(firstRead)).isEqualTo(10);
      assertThat(firstRead.array()).isEqualTo(new byte[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9});

      ByteBuffer secondRead = ByteBuffer.allocate(10);
      assertThat(channel.read(secondRead)).isEqualTo(10);
      assertThat(secondRead.array()).isEqualTo(new byte[] {10, 11, 12, 13, 14, 15, 16, 17, 18, 19});

      verify(spyCacheManager, times(1)).getSmallObject(any(), any());
      assertThat(recordedMetrics)
          .doesNotContain(GcsAnalyticsCoreTelemetryConstants.Metric.SMALL_OBJECT_CACHE_HIT);
      assertThat(recordedMetrics)
          .doesNotContain(GcsAnalyticsCoreTelemetryConstants.Metric.SMALL_OBJECT_CACHE_MISS);

      IOException missException =
          assertThrows(
              IOException.class,
              () ->
                  spyCacheManager.getSmallObject(
                      ITEM_ID,
                      id -> {
                        throw new IOException("cache miss");
                      }));
      assertThat(missException).hasMessageThat().contains("cache miss");
    }
  }

  @Test
  void read_warmSharedCacheWithMismatchedSourceMetadata_preservesWarmHit() throws IOException {
    optimizer.onOpen(FILE_INFO, cacheManager);
    optimizer.read(0, ByteBuffer.allocate(10), realSource);

    VectoredSeekableByteChannel mismatchedSource = mock(VectoredSeekableByteChannel.class);
    when(mismatchedSource.getItemInfo())
        .thenReturn(GcsItemInfo.builder().setItemId(createTestItemId(2L)).setSize(100L).build());

    List<Metric> recordedMetrics = new ArrayList<>();
    try (Telemetry hitTelemetry = createMetricRecordingTelemetry(recordedMetrics)) {
      SmallObjectOptimizer warmOptimizer =
          new SmallObjectOptimizer(cacheOptions, readOptions, hitTelemetry);
      warmOptimizer.onOpen(FILE_INFO, cacheManager);

      ByteBuffer dst = ByteBuffer.allocate(10);
      int bytesRead = warmOptimizer.read(15, dst, mismatchedSource);

      assertThat(bytesRead).isEqualTo(10);
      assertThat(dst.array()).isEqualTo(new byte[] {15, 16, 17, 18, 19, 20, 21, 22, 23, 24});
      verify(mismatchedSource, never()).getItemInfo();
      verify(mismatchedSource, never()).read(any());
      assertThat(recordedMetrics)
          .contains(GcsAnalyticsCoreTelemetryConstants.Metric.SMALL_OBJECT_CACHE_HIT);
      assertThat(recordedMetrics)
          .doesNotContain(GcsAnalyticsCoreTelemetryConstants.Metric.SMALL_OBJECT_CACHE_MISS);
    }
  }

  private static Stream<Arguments> mismatchedDelegateItemInfos() {
    return Stream.of(
        Arguments.of("null getItemInfo", null),
        Arguments.of(
            "absent generation in itemId",
            GcsItemInfo.builder().setItemId(createTestItemId(null)).setSize(100L).build()),
        Arguments.of(
            "zero generation in itemId",
            GcsItemInfo.builder().setItemId(createTestItemId(0L)).setSize(100L).build()),
        Arguments.of(
            "different positive generation in itemId",
            GcsItemInfo.builder().setItemId(createTestItemId(2L)).setSize(100L).build()),
        Arguments.of(
            "mismatched GcsItemInfo.contentGeneration",
            GcsItemInfo.builder()
                .setItemId(ITEM_ID)
                .setSize(100L)
                .setContentGeneration(2L)
                .build()),
        Arguments.of(
            "smaller size (50 vs 100)",
            GcsItemInfo.builder().setItemId(ITEM_ID).setSize(50L).build()),
        Arguments.of(
            "larger size (150 vs 100)",
            GcsItemInfo.builder().setItemId(ITEM_ID).setSize(150L).build()));
  }

  private static GcsItemId createTestItemId(Long contentGeneration) {
    GcsItemId.Builder builder =
        GcsItemId.builder().setBucketName("b").setObjectName("test.parquet");
    if (contentGeneration != null) {
      builder.setContentGeneration(contentGeneration);
    }
    return builder.build();
  }

  private static GcsFileInfo createTestFileInfo(Long contentGeneration, long size) {
    return FILE_INFO.toBuilder()
        .setItemInfo(
            GcsItemInfo.builder()
                .setItemId(createTestItemId(contentGeneration))
                .setSize(size)
                .build())
        .build();
  }

  private static Telemetry createMetricRecordingTelemetry(List<Metric> recordedMetrics) {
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
    return new Telemetry(ImmutableList.of(listener));
  }
}
