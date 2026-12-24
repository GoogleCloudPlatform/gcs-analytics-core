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
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class SmallObjectOptimizerTest {

  private static final GcsItemId ITEM_ID =
      GcsItemId.builder()
          .setBucketName("b")
          .setObjectName("test.parquet")
          .setContentGeneration(1L)
          .build();
  private static final GcsItemInfo ITEM_INFO =
      GcsItemInfo.builder().setItemId(ITEM_ID).setSize(100).setContentGeneration(1L).build();
  private static final GcsFileInfo FILE_INFO =
      GcsFileInfo.builder()
          .setItemInfo(ITEM_INFO)
          .setUri(URI.create("gs://b/test.parquet"))
          .setAttributes(ImmutableMap.of())
          .build();

  private GcsCacheOptions cacheOptions;
  private GcsReadOptions readOptions;
  private Telemetry telemetry;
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
    FakeGcsFileSystemImpl fakeFileSystem = new FakeGcsFileSystemImpl(fileSystemOptions);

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
    GcsItemId orcItemId = GcsItemId.builder().setBucketName("b").setObjectName("test.orc").build();
    GcsItemInfo orcInfo = GcsItemInfo.builder().setItemId(orcItemId).setSize(100).build();
    GcsFileInfo orcFile = FILE_INFO.toBuilder().setItemInfo(orcInfo).build();
    assertThat(optimizer.isApplicable(orcFile)).isTrue();
  }

  @Test
  void isApplicable_fileInfo_nonDataFile_returnsFalse() {
    GcsItemId csvItemId = GcsItemId.builder().setBucketName("b").setObjectName("test.csv").build();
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
                            .build())
                    .build())
            .build();
    GcsFileInfo mixedcaseOrc =
        FILE_INFO.toBuilder()
            .setItemInfo(
                ITEM_INFO.toBuilder()
                    .setItemId(
                        GcsItemId.builder().setBucketName("b").setObjectName("data.OrC").build())
                    .build())
            .build();
    GcsFileInfo exactOrc =
        FILE_INFO.toBuilder()
            .setItemInfo(
                ITEM_INFO.toBuilder()
                    .setItemId(GcsItemId.builder().setBucketName("b").setObjectName(".orc").build())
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
                    .setItemId(GcsItemId.builder().setBucketName("b").setObjectName("orc").build())
                    .build())
            .build();
    GcsFileInfo singleChar =
        FILE_INFO.toBuilder()
            .setItemInfo(
                ITEM_INFO.toBuilder()
                    .setItemId(GcsItemId.builder().setBucketName("b").setObjectName("a").build())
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
                    .setItemId(GcsItemId.builder().setBucketName("b").build())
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

    assertThat(optimizer.read(-1, dst, realSource)).isEqualTo(-1);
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
  void readVectored_warmSharedCache_servesWithoutPriorRead() throws Exception {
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

      GcsObjectRange range =
          GcsObjectRange.builder()
              .setOffset(15)
              .setLength(10)
              .setByteBufferFuture(new CompletableFuture<>())
              .build();
      assertThat(warmOptimizer.readVectored(List.of(range), ByteBuffer::allocate)).isEmpty();
      ByteBuffer result = range.getByteBufferFuture().get();
      byte[] actual = new byte[10];
      result.get(actual);
      assertThat(actual).isEqualTo(new byte[] {15, 16, 17, 18, 19, 20, 21, 22, 23, 24});
      assertThat(recordedMetrics)
          .contains(GcsAnalyticsCoreTelemetryConstants.Metric.SMALL_OBJECT_CACHE_HIT);
      assertThat(recordedMetrics)
          .doesNotContain(GcsAnalyticsCoreTelemetryConstants.Metric.SMALL_OBJECT_CACHE_MISS);
    }
  }

  @Test
  void isApplicable_negativeSize_returnsFalse() {
    GcsFileInfo negativeSizeFile =
        FILE_INFO.toBuilder().setItemInfo(ITEM_INFO.toBuilder().setSize(-1L).build()).build();

    assertThat(optimizer.isApplicable(negativeSizeFile)).isFalse();
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(longs = {0L, -1L})
  void readAndReadVectored_missingOrNonPositiveGeneration_buffersLocallyWithoutSharedCache(
      Long generation) throws Exception {
    GcsItemId.Builder idBuilder =
        GcsItemId.builder().setBucketName("b").setObjectName("test.parquet");
    if (generation != null) {
      idBuilder.setContentGeneration(generation);
    }
    GcsItemId unpinnedId = idBuilder.build();
    GcsItemInfo unpinnedItemInfo = GcsItemInfo.builder().setItemId(unpinnedId).setSize(100).build();
    GcsFileInfo unpinnedFileInfo = FILE_INFO.toBuilder().setItemInfo(unpinnedItemInfo).build();

    AnalyticsCacheManager spyCacheManager = spy(cacheManager);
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

    // Pre-populate stale bytes under the unpinned key to verify the shared cache is ignored.
    byte[] stalePayload = new byte[100];
    Arrays.fill(stalePayload, (byte) 0x55);
    spyCacheManager.getSmallObject(unpinnedId, ignored -> ByteBuffer.wrap(stalePayload));

    // Vectored read before local buffer load must NOT consult the pre-populated shared entry.
    SmallObjectOptimizer coldVectoredOptimizer =
        new SmallObjectOptimizer(cacheOptions, readOptions, telemetry);
    coldVectoredOptimizer.onOpen(unpinnedFileInfo, spyCacheManager);
    GcsObjectRange coldRange =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    List<GcsObjectRange> coldRanges = List.of(coldRange);
    assertThat(coldVectoredOptimizer.readVectored(coldRanges, ByteBuffer::allocate))
        .isSameInstanceAs(coldRanges);
    assertThat(coldRange.getByteBufferFuture().isDone()).isFalse();

    try (Telemetry localTelemetry = new Telemetry(ImmutableList.of(listener))) {
      SmallObjectOptimizer unpinnedOptimizer =
          new SmallObjectOptimizer(cacheOptions, readOptions, localTelemetry);
      unpinnedOptimizer.onOpen(unpinnedFileInfo, spyCacheManager);
      VectoredSeekableByteChannel spySource = spy(realSource);

      ByteBuffer firstDst = ByteBuffer.allocate(10);
      assertThat(unpinnedOptimizer.read(10, firstDst, spySource)).isEqualTo(10);
      assertThat(firstDst.array()).isEqualTo(new byte[] {10, 11, 12, 13, 14, 15, 16, 17, 18, 19});

      // Delete backing object to prove subsequent read and readVectored are served stream-locally.
      FakeGcsClientImpl.storage.delete("b", "test.parquet");
      ByteBuffer secondDst = ByteBuffer.allocate(10);
      assertThat(unpinnedOptimizer.read(20, secondDst, spySource)).isEqualTo(10);
      assertThat(secondDst.array()).isEqualTo(new byte[] {20, 21, 22, 23, 24, 25, 26, 27, 28, 29});

      GcsObjectRange localVectoredRange =
          GcsObjectRange.builder()
              .setOffset(30)
              .setLength(5)
              .setByteBufferFuture(new CompletableFuture<>())
              .build();
      assertThat(unpinnedOptimizer.readVectored(List.of(localVectoredRange), ByteBuffer::allocate))
          .isEmpty();
      ByteBuffer vectoredBytes = localVectoredRange.getByteBufferFuture().get();
      byte[] actualVectored = new byte[5];
      vectoredBytes.get(actualVectored);
      assertThat(actualVectored).isEqualTo(new byte[] {30, 31, 32, 33, 34});

      verify(spyCacheManager, times(1)).getSmallObject(any(), any()); // Only the pre-populate call.
      assertThat(recordedMetrics)
          .contains(GcsAnalyticsCoreTelemetryConstants.Metric.SMALL_OBJECT_CACHE_MISS);
      assertThat(recordedMetrics)
          .doesNotContain(GcsAnalyticsCoreTelemetryConstants.Metric.SMALL_OBJECT_CACHE_HIT);
    }

    // Overwrite object with same-size v2 payload and verify a fresh unpinned stream reads v2.
    byte[] v2Data = new byte[100];
    Arrays.fill(v2Data, (byte) 0x7B);
    VectoredSeekableByteChannel v2Source = inMemoryChannel(unpinnedItemInfo, v2Data);
    SmallObjectOptimizer v2Optimizer =
        new SmallObjectOptimizer(cacheOptions, readOptions, telemetry);
    v2Optimizer.onOpen(unpinnedFileInfo, spyCacheManager);
    ByteBuffer v2Dst = ByteBuffer.allocate(8);
    assertThat(v2Optimizer.read(0, v2Dst, v2Source)).isEqualTo(8);
    assertThat(v2Dst.array()).isEqualTo(Arrays.copyOf(v2Data, 8));
  }

  @Test
  void read_unpinnedOnFreshCache_doesNotPopulateSharedCache() throws IOException {
    GcsItemId unpinnedId =
        GcsItemId.builder().setBucketName("b").setObjectName("test.parquet").build();
    GcsFileInfo unpinnedFileInfo =
        FILE_INFO.toBuilder()
            .setItemInfo(GcsItemInfo.builder().setItemId(unpinnedId).setSize(100).build())
            .build();
    AnalyticsCacheManager freshCache = new AnalyticsCacheManager(cacheOptions);
    optimizer.onOpen(unpinnedFileInfo, freshCache);

    assertThat(optimizer.read(0, ByteBuffer.allocate(10), realSource)).isEqualTo(10);

    AtomicInteger loaderCalls = new AtomicInteger(0);
    freshCache.getSmallObject(
        unpinnedId,
        ignored -> {
          loaderCalls.incrementAndGet();
          return ByteBuffer.allocate(10);
        });
    assertThat(loaderCalls.get()).isEqualTo(1);
  }

  @Test
  void read_pinnedDifferentGenerations_cachesAndServesIndependently() throws IOException {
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
    GcsItemInfo gen1Info =
        GcsItemInfo.builder().setItemId(gen1Id).setSize(100).setContentGeneration(1L).build();
    GcsItemInfo gen2Info =
        GcsItemInfo.builder().setItemId(gen2Id).setSize(100).setContentGeneration(2L).build();
    GcsFileInfo gen1File = FILE_INFO.toBuilder().setItemInfo(gen1Info).build();
    GcsFileInfo gen2File = FILE_INFO.toBuilder().setItemInfo(gen2Info).build();

    byte[] gen1Bytes = new byte[100];
    byte[] gen2Bytes = new byte[100];
    Arrays.fill(gen1Bytes, (byte) 0x11);
    Arrays.fill(gen2Bytes, (byte) 0x22);
    VectoredSeekableByteChannel gen1Channel = inMemoryChannel(gen1Info, gen1Bytes);
    VectoredSeekableByteChannel gen2Channel = inMemoryChannel(gen2Info, gen2Bytes);

    SmallObjectOptimizer opt1 = new SmallObjectOptimizer(cacheOptions, readOptions, telemetry);
    opt1.onOpen(gen1File, cacheManager);
    ByteBuffer dst1 = ByteBuffer.allocate(8);
    assertThat(opt1.read(0, dst1, gen1Channel)).isEqualTo(8);
    assertThat(dst1.array()).isEqualTo(Arrays.copyOf(gen1Bytes, 8));

    SmallObjectOptimizer opt2 = new SmallObjectOptimizer(cacheOptions, readOptions, telemetry);
    opt2.onOpen(gen2File, cacheManager);
    ByteBuffer dst2 = ByteBuffer.allocate(8);
    assertThat(opt2.read(0, dst2, gen2Channel)).isEqualTo(8);
    assertThat(dst2.array()).isEqualTo(Arrays.copyOf(gen2Bytes, 8));

    // Re-open opt1 on gen2 to also confirm onOpen resets stream-local buffer.
    opt1.onOpen(gen2File, cacheManager);
    ByteBuffer reopenedDst = ByteBuffer.allocate(8);
    assertThat(opt1.read(0, reopenedDst, gen2Channel)).isEqualTo(8);
    assertThat(reopenedDst.array()).isEqualTo(Arrays.copyOf(gen2Bytes, 8));
  }

  @Test
  void readAndReadVectored_cachedBufferSizeMismatch_bypassesWithoutMutatingSharedCache()
      throws IOException {
    AnalyticsCacheManager spyCache = spy(cacheManager);
    spyCache.getSmallObject(ITEM_ID, ignored -> ByteBuffer.allocate(50));
    optimizer.onOpen(FILE_INFO, spyCache);

    assertThat(optimizer.read(60, ByteBuffer.allocate(10), realSource)).isEqualTo(0);
    // Subsequent calls short-circuit via cacheBypassed without re-querying shared cache.
    assertThat(optimizer.read(0, ByteBuffer.allocate(10), realSource)).isEqualTo(0);
    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    List<GcsObjectRange> ranges = List.of(range);
    assertThat(optimizer.readVectored(ranges, ByteBuffer::allocate)).isSameInstanceAs(ranges);

    // Fresh pinned optimizer hitting readVectored first must also bypass on size mismatch.
    SmallObjectOptimizer vectoredOptimizer =
        new SmallObjectOptimizer(cacheOptions, readOptions, telemetry);
    vectoredOptimizer.onOpen(FILE_INFO, spyCache);
    assertThat(vectoredOptimizer.readVectored(ranges, ByteBuffer::allocate))
        .isSameInstanceAs(ranges);
    assertThat(vectoredOptimizer.read(0, ByteBuffer.allocate(10), realSource)).isEqualTo(0);

    verify(spyCache, times(3))
        .getSmallObject(any(), any()); // 1 seed + 1 read + 1 readVectored mismatch check.
    verify(spyCache, never()).invalidateSmallObject(any());
  }

  @Test
  void read_unpinnedSourceMetadataMismatch_bypassesLocally() throws IOException {
    GcsItemId unpinnedId =
        GcsItemId.builder().setBucketName("b").setObjectName("test.parquet").build();
    GcsItemInfo unpinnedInfo = GcsItemInfo.builder().setItemId(unpinnedId).setSize(100).build();
    GcsFileInfo unpinnedFile = FILE_INFO.toBuilder().setItemInfo(unpinnedInfo).build();
    GcsItemInfo wrongNameInfo =
        GcsItemInfo.builder()
            .setItemId(
                GcsItemId.builder().setBucketName("b").setObjectName("other.parquet").build())
            .setSize(100)
            .build();
    VectoredSeekableByteChannel mismatchedChannel = inMemoryChannel(wrongNameInfo, new byte[100]);
    AnalyticsCacheManager spyCache = spy(cacheManager);

    optimizer.onOpen(unpinnedFile, spyCache);
    assertThat(optimizer.read(0, ByteBuffer.allocate(10), mismatchedChannel)).isEqualTo(0);
    // Subsequent read must short-circuit via cacheBypassed without reading source.
    assertThat(
            optimizer.read(
                0, ByteBuffer.allocate(10), inMemoryChannel(unpinnedInfo, new byte[100])))
        .isEqualTo(0);
    verify(spyCache, never()).getSmallObject(any(), any());
  }

  @Test
  void read_pinnedSourceMetadataMismatch_bypassesWithoutPopulatingSharedCache() throws IOException {
    AnalyticsCacheManager freshCache = new AnalyticsCacheManager(cacheOptions);
    GcsItemId wrongGenId =
        GcsItemId.builder()
            .setBucketName("b")
            .setObjectName("test.parquet")
            .setContentGeneration(99L)
            .build();
    GcsItemInfo wrongGenInfo =
        GcsItemInfo.builder().setItemId(wrongGenId).setSize(100).setContentGeneration(99L).build();
    VectoredSeekableByteChannel mismatchedChannel = inMemoryChannel(wrongGenInfo, new byte[100]);

    optimizer.onOpen(FILE_INFO, freshCache);
    assertThat(optimizer.read(0, ByteBuffer.allocate(10), mismatchedChannel)).isEqualTo(0);

    // Same ITEM_ID with mismatched source size must also bypass without populating shared cache.
    GcsItemInfo wrongSizeInfo =
        GcsItemInfo.builder().setItemId(ITEM_ID).setSize(50).setContentGeneration(1L).build();
    SmallObjectOptimizer sizeMismatchOptimizer =
        new SmallObjectOptimizer(cacheOptions, readOptions, telemetry);
    sizeMismatchOptimizer.onOpen(FILE_INFO, freshCache);
    assertThat(
            sizeMismatchOptimizer.read(
                0, ByteBuffer.allocate(10), inMemoryChannel(wrongSizeInfo, new byte[50])))
        .isEqualTo(0);

    // Cache entry must remain unpopulated after both mismatches.
    AtomicInteger loaderCalls = new AtomicInteger(0);
    freshCache.getSmallObject(
        ITEM_ID,
        ignored -> {
          loaderCalls.incrementAndGet();
          return ByteBuffer.allocate(100);
        });
    assertThat(loaderCalls.get()).isEqualTo(1);
  }

  @Test
  void read_pinnedItemIdWithUnsetItemInfoGeneration_cachesInSharedCache() throws IOException {
    GcsItemId pinnedId =
        GcsItemId.builder()
            .setBucketName("b")
            .setObjectName("id-only-gen.parquet")
            .setContentGeneration(7L)
            .build();
    // Only GcsItemId carries contentGeneration; GcsItemInfo.contentGeneration is empty.
    GcsItemInfo idOnlyGenInfo = GcsItemInfo.builder().setItemId(pinnedId).setSize(100).build();
    GcsFileInfo idOnlyGenFile = FILE_INFO.toBuilder().setItemInfo(idOnlyGenInfo).build();
    byte[] payload = new byte[100];
    Arrays.fill(payload, (byte) 0x3C);
    AnalyticsCacheManager freshCache = new AnalyticsCacheManager(cacheOptions);

    optimizer.onOpen(idOnlyGenFile, freshCache);
    ByteBuffer dst = ByteBuffer.allocate(8);
    assertThat(optimizer.read(0, dst, inMemoryChannel(idOnlyGenInfo, payload))).isEqualTo(8);
    assertThat(dst.array()).isEqualTo(Arrays.copyOf(payload, 8));

    // Shared cache must now hold the entry so a second stream serves without reading source.
    AtomicInteger loaderCalls = new AtomicInteger(0);
    ByteBuffer cached =
        freshCache.getSmallObject(
            pinnedId,
            ignored -> {
              loaderCalls.incrementAndGet();
              return ByteBuffer.allocate(100);
            });
    assertThat(loaderCalls.get()).isEqualTo(0);
    assertThat(cached.limit()).isEqualTo(100);
  }

  @Test
  void readVectored_degenerateRangesOnWarmCache_completesEachRangeCleanly() throws Exception {
    optimizer.onOpen(FILE_INFO, cacheManager);
    optimizer.read(0, ByteBuffer.allocate(10), realSource);

    GcsObjectRange negOffset =
        GcsObjectRange.builder()
            .setOffset(-1)
            .setLength(10)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    GcsObjectRange negLength =
        GcsObjectRange.builder()
            .setOffset(0)
            .setLength(-5)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    GcsObjectRange zeroLengthAtEof =
        GcsObjectRange.builder()
            .setOffset(100)
            .setLength(0)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    GcsObjectRange validRange =
        GcsObjectRange.builder()
            .setOffset(10)
            .setLength(4)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();

    AtomicInteger allocatorCalls = new AtomicInteger(0);
    assertThat(
            optimizer.readVectored(
                List.of(negOffset, negLength, zeroLengthAtEof, validRange),
                size -> {
                  allocatorCalls.incrementAndGet();
                  return ByteBuffer.allocate(size);
                }))
        .isEmpty();

    assertThat(allocatorCalls.get()).isEqualTo(1); // Only validRange invokes allocator.
    assertThat(
            assertThrows(ExecutionException.class, () -> negOffset.getByteBufferFuture().get())
                .getCause())
        .isInstanceOf(EOFException.class);
    assertThat(
            assertThrows(ExecutionException.class, () -> negLength.getByteBufferFuture().get())
                .getCause())
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(zeroLengthAtEof.getByteBufferFuture().get().remaining()).isEqualTo(0);
    byte[] validBytes = new byte[4];
    validRange.getByteBufferFuture().get().get(validBytes);
    assertThat(validBytes).isEqualTo(new byte[] {10, 11, 12, 13});
  }

  @Test
  void readVectored_pooledBufferWithNonZeroPositionAndOversizedLimit_preservesBounds()
      throws Exception {
    optimizer.onOpen(FILE_INFO, cacheManager);
    optimizer.read(0, ByteBuffer.allocate(10), realSource);

    GcsObjectRange range =
        GcsObjectRange.builder()
            .setOffset(10)
            .setLength(4)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    byte[] backing = new byte[16];
    Arrays.fill(backing, (byte) 0x55);
    ByteBuffer pooled = ByteBuffer.wrap(backing);
    pooled.position(2);
    pooled.limit(10);

    assertThat(optimizer.readVectored(List.of(range), size -> pooled)).isEmpty();

    ByteBuffer result = range.getByteBufferFuture().get();
    assertThat(result).isSameInstanceAs(pooled);
    assertThat(result.position()).isEqualTo(2);
    assertThat(result.limit()).isEqualTo(6);
    byte[] read = new byte[4];
    result.get(read);
    assertThat(read).isEqualTo(new byte[] {10, 11, 12, 13});
    assertThat(backing[0]).isEqualTo((byte) 0x55);
    assertThat(backing[1]).isEqualTo((byte) 0x55);
    assertThat(backing[6]).isEqualTo((byte) 0x55);

    GcsObjectRange undersizedRange =
        GcsObjectRange.builder()
            .setOffset(10)
            .setLength(4)
            .setByteBufferFuture(new CompletableFuture<>())
            .build();
    assertThat(
            optimizer.readVectored(List.of(undersizedRange), size -> ByteBuffer.allocate(size - 1)))
        .isEmpty();
    ExecutionException undersizedEx =
        assertThrows(ExecutionException.class, () -> undersizedRange.getByteBufferFuture().get());
    assertThat(undersizedEx.getCause()).isInstanceOf(IllegalArgumentException.class);
  }

  private static VectoredSeekableByteChannel inMemoryChannel(GcsItemInfo info, byte[] data)
      throws IOException {
    long[] pos = {0L};
    VectoredSeekableByteChannel channel = mock(VectoredSeekableByteChannel.class);
    when(channel.getItemInfo()).thenReturn(info);
    when(channel.size()).thenReturn((long) data.length);
    when(channel.position()).thenAnswer(inv -> pos[0]);
    when(channel.position(any(Long.class)))
        .thenAnswer(
            inv -> {
              pos[0] = inv.getArgument(0);
              return channel;
            });
    when(channel.read(any(ByteBuffer.class)))
        .thenAnswer(
            inv -> {
              ByteBuffer dst = inv.getArgument(0);
              if (pos[0] >= data.length) {
                return -1;
              }
              int len = (int) Math.min(dst.remaining(), data.length - pos[0]);
              dst.put(data, (int) pos[0], len);
              pos[0] += len;
              return len;
            });
    return channel;
  }
}
