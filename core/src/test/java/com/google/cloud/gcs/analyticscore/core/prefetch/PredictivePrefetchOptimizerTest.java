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

package com.google.cloud.gcs.analyticscore.core.prefetch;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.google.cloud.gcs.analyticscore.client.AnalyticsCacheManager;
import com.google.cloud.gcs.analyticscore.client.GcsCacheOptions;
import com.google.cloud.gcs.analyticscore.client.GcsFileInfo;
import com.google.cloud.gcs.analyticscore.client.GcsItemId;
import com.google.cloud.gcs.analyticscore.client.GcsItemInfo;
import com.google.cloud.gcs.analyticscore.client.GcsObjectRange;
import com.google.cloud.gcs.analyticscore.client.GcsReadOptions;
import com.google.cloud.gcs.analyticscore.client.PrefetchBufferCache;
import com.google.cloud.gcs.analyticscore.client.SchemaAccessHistory;
import com.google.cloud.gcs.analyticscore.client.VectoredSeekableByteChannel;
import com.google.cloud.gcs.analyticscore.common.GcsAnalyticsCoreTelemetryConstants.Metric;
import com.google.cloud.gcs.analyticscore.common.telemetry.RecordingOperationListener;
import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import com.google.cloud.gcs.analyticscore.core.channel.SmartReadChannel;
import com.google.cloud.gcs.analyticscore.core.optimizer.GcsFooterOptimizer;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Range;
import com.google.common.util.concurrent.Uninterruptibles;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;
import javax.annotation.Nullable;
import org.apache.parquet.format.PageHeader;
import org.apache.parquet.format.PageType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import shaded.parquet.org.apache.thrift.transport.TIOStreamTransport;

class PredictivePrefetchOptimizerTest {

  private static final GcsItemId ITEM_ID =
      GcsItemId.builder().setBucketName("bucket").setObjectName("data.parquet").build();
  private static final GcsItemId SECOND_ITEM_ID =
      GcsItemId.builder().setBucketName("bucket").setObjectName("data2.parquet").build();
  private static final GcsItemId GENERATION_ITEM_ID =
      GcsItemId.builder()
          .setBucketName("bucket")
          .setObjectName("data.parquet")
          .setContentGeneration(42L)
          .build();
  private static final GcsItemId SECOND_GENERATION_ITEM_ID =
      GcsItemId.builder()
          .setBucketName("bucket")
          .setObjectName("data2.parquet")
          .setContentGeneration(43L)
          .build();
  private static final GcsItemId THIRD_GENERATION_ITEM_ID =
      GcsItemId.builder()
          .setBucketName("bucket")
          .setObjectName("data3.parquet")
          .setContentGeneration(44L)
          .build();
  private static final GcsItemId FOURTH_GENERATION_ITEM_ID =
      GcsItemId.builder()
          .setBucketName("bucket")
          .setObjectName("data4.parquet")
          .setContentGeneration(45L)
          .build();
  private static final long MAX_MERGE_BYTES = 8L * 1024 * 1024;
  private static final long CACHE_CAPACITY_BYTES = 1024 * 1024;
  private static final int FOOTER_TAIL_BYTES = 1024;

  private byte[] singleRowGroupBytes;
  private ParquetFileLayout singleRowGroupLayout;
  private RecordingOperationListener metricListener;
  private Telemetry telemetry;
  private AnalyticsCacheManager cacheManager;
  private PrefetchBufferCache bufferCache;
  private SchemaAccessHistory accessHistory;
  private FakeChannel channel;
  private PredictivePrefetchOptimizer optimizer;

  @BeforeEach
  void setUp() throws IOException {
    singleRowGroupBytes = ParquetGoldenFiles.read(ParquetGoldenFiles.SINGLE_ROW_GROUP);
    singleRowGroupLayout = parseLayout(singleRowGroupBytes);
    metricListener = new RecordingOperationListener();
    telemetry = new Telemetry(ImmutableList.of(metricListener));
    cacheManager =
        new AnalyticsCacheManager(GcsCacheOptions.builder().setFooterCacheEnabled(true).build());
    bufferCache = new PrefetchBufferCache(CACHE_CAPACITY_BYTES, 60, telemetry);
    accessHistory = new SchemaAccessHistory();
    channel = new FakeChannel(singleRowGroupBytes);
    optimizer = new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
  }

  @AfterEach
  void tearDown() {
    optimizer.onClose();
    telemetry.close();
  }

  @Test
  void constructor_invalidArguments_throws() {
    assertThrows(
        NullPointerException.class,
        () -> new PredictivePrefetchOptimizer(null, accessHistory, MAX_MERGE_BYTES));
    assertThrows(
        NullPointerException.class,
        () -> new PredictivePrefetchOptimizer(bufferCache, null, MAX_MERGE_BYTES));
  }

  @Test
  void isApplicable_parquetExtensionsAndNonParquetObjects() {
    GcsItemId uppercase =
        GcsItemId.builder().setBucketName("bucket").setObjectName("DATA.PARQUET").build();
    GcsItemId csv = GcsItemId.builder().setBucketName("bucket").setObjectName("data.csv").build();
    GcsItemId bucketOnly = GcsItemId.builder().setBucketName("bucket").build();

    assertThat(optimizer.isApplicable(ITEM_ID)).isTrue();
    assertThat(optimizer.isApplicable(uppercase)).isTrue();
    assertThat(optimizer.isApplicable(csv)).isFalse();
    assertThat(optimizer.isApplicable(bucketOnly)).isFalse();
  }

  @Test
  void onClose_beforeOnOpen_isNoOp() {
    optimizer.onClose();
  }

  @Test
  void onOpen_withFileInfo_usesFileSizeWithoutQueryingSourceSize() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    GcsFileInfo fileInfo =
        GcsFileInfo.builder()
            .setItemInfo(
                GcsItemInfo.builder()
                    .setItemId(GENERATION_ITEM_ID)
                    .setSize(singleRowGroupBytes.length)
                    .setContentGeneration(42L)
                    .build())
            .setUri(URI.create("gs://bucket/data.parquet"))
            .setAttributes(ImmutableMap.of())
            .build();
    channel.setItemInfo(null);
    channel.failOnSizeCall();
    optimizer.onOpen(fileInfo, cacheManager);

    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    assertThat(channel.prefetchedRanges()).containsExactly(idChunk.getByteRange());
  }

  @Test
  void afterRead_sizeUnknownThenResolved_defersUntilItemInfoHasSize() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    channel.failOnSizeCall();
    channel.setItemInfo(null);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);

    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
    channel.setItemInfo(GcsItemInfo.builder().setItemId(GENERATION_ITEM_ID).build());
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
    assertThat(channel.prefetchedRanges()).isEmpty();

    channel.setItemInfo(
        GcsItemInfo.builder()
            .setItemId(GENERATION_ITEM_ID)
            .setSize(singleRowGroupBytes.length)
            .setContentGeneration(42L)
            .build());
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    assertThat(channel.prefetchedRanges()).containsExactly(idChunk.getByteRange());
  }

  @Test
  void afterRead_fileSizeSmallerThanCachedFooter_skipsPrefetchWithoutThrowing() throws IOException {
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    channel.setItemInfo(
        GcsItemInfo.builder()
            .setItemId(GENERATION_ITEM_ID)
            .setSize(0L)
            .setContentGeneration(42L)
            .build());
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);

    optimizer.afterRead(0L, 8, channel);

    assertThat(channel.prefetchedRanges()).isEmpty();
  }

  @Test
  void afterRead_footerCachedUnderBothBareAndGenerationId_prefersGenerationId() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    GcsItemId generationId =
        GcsItemId.builder()
            .setBucketName("bucket")
            .setObjectName("data.parquet")
            .setContentGeneration(42L)
            .build();
    cacheFooter(ITEM_ID, new byte[] {1, 2, 3, 4});
    cacheFooter(generationId, singleRowGroupBytes);
    channel.setItemInfo(
        GcsItemInfo.builder().setItemId(generationId).setSize(singleRowGroupBytes.length).build());
    optimizer.onOpen(ITEM_ID, cacheManager);

    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    assertThat(channel.prefetchedRanges()).containsExactly(idChunk.getByteRange());
  }

  @Test
  void afterRead_generationKnownAndFooterCachedOnlyUnderBareId_doesNotPrefetch()
      throws IOException {
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    channel.setItemInfo(
        GcsItemInfo.builder()
            .setItemId(GENERATION_ITEM_ID)
            .setSize(singleRowGroupBytes.length)
            .build());
    optimizer.onOpen(ITEM_ID, cacheManager);

    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    assertThat(channel.prefetchedRanges()).isEmpty();
  }

  @Test
  void singleRead_coldThenWarmSingleRowGroup_prefetchesAndServesFromCache() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);

    // Cold file: footer read triggers nothing; data read teaches the column.
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
    assertThat(channel.prefetchedRanges()).isEmpty();
    assertThat(optimizer.read(idChunk.getDataPageOffset(), ByteBuffer.allocate(16), channel))
        .isEqualTo(0);
    optimizer.afterRead(idChunk.getDataPageOffset(), 16, channel);
    optimizer.onClose();

    // Warm file: footer read prefetches the learned column and subsequent read hits cache.
    FakeChannel warmChannel = new FakeChannel(singleRowGroupBytes);
    cacheFooter(SECOND_GENERATION_ITEM_ID, singleRowGroupBytes);
    PredictivePrefetchOptimizer warmOptimizer =
        new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
    warmOptimizer.onOpen(SECOND_GENERATION_ITEM_ID, cacheManager);
    try {
      warmOptimizer.afterRead(singleRowGroupBytes.length - 8L, 8, warmChannel);
      ByteBuffer dst = ByteBuffer.allocate(32);

      int bytesRead = warmOptimizer.read(idChunk.getDataPageOffset(), dst, warmChannel);

      assertThat(bytesRead).isEqualTo(32);
      assertThat(Arrays.copyOf(dst.array(), bytesRead))
          .isEqualTo(slice(singleRowGroupBytes, idChunk.getDataPageOffset(), 32));
      assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_HIT)).isEqualTo(1L);
    } finally {
      warmOptimizer.onClose();
    }
  }

  @Test
  void read_cacheHitWithoutLoadedTracker_returnsBytesWithoutError() throws IOException {
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    PrefetchScheduler preloader = newPreloader();
    try {
      preloader.schedule(channel, ImmutableList.of(Range.closedOpen(4L, 20L)), 512L);
      ByteBuffer dst = ByteBuffer.allocate(16);

      int served = optimizer.read(4L, dst, channel);

      assertThat(served).isEqualTo(16);
      assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
    } finally {
      preloader.close();
    }
  }

  @Test
  void afterRead_footerCachedUnderGenerationId_loadsLayoutAndPrefetches() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    GcsItemId generationId =
        GcsItemId.builder()
            .setBucketName("bucket")
            .setObjectName("data.parquet")
            .setContentGeneration(42L)
            .build();
    cacheFooter(generationId, singleRowGroupBytes);
    channel.setItemInfo(
        GcsItemInfo.builder().setItemId(generationId).setSize(singleRowGroupBytes.length).build());
    optimizer.onOpen(ITEM_ID, cacheManager);

    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    assertThat(channel.prefetchedRanges()).containsExactly(idChunk.getByteRange());
  }

  @Test
  void afterRead_multiRowGroupWarmFile_doesNotPrefetchAtFooter() throws IOException {
    byte[] multiBytes = ParquetGoldenFiles.read(ParquetGoldenFiles.MULTI_ROW_GROUP);
    ParquetFileLayout multiLayout = parseLayout(multiBytes);
    accessHistory.recordDataAccess(
        multiLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    FakeChannel multiChannel = new FakeChannel(multiBytes);
    cacheFooter(GENERATION_ITEM_ID, multiBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);

    optimizer.afterRead(multiBytes.length - 8L, 8, multiChannel);

    assertThat(multiChannel.prefetchedRanges()).isEmpty();
  }

  @Test
  void afterRead_filteredWarmSchema_prefetchesDictionaryPagesAndNotDataAtFooter()
      throws IOException {
    ParquetColumnChunk categoryChunk =
        columnChunk(singleRowGroupLayout, ParquetGoldenFiles.CATEGORY_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDictionaryAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.CATEGORY_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);

    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    assertThat(channel.prefetchedRanges())
        .containsExactly(categoryChunk.getDictionaryPageRange().orElseThrow());
  }

  @Test
  void afterRead_differentSchema_doesNotPrefetchColumnsFromOtherSchema() throws IOException {
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    byte[] alternateBytes = ParquetGoldenFiles.read(ParquetGoldenFiles.ALTERNATE_SCHEMA);
    FakeChannel alternateChannel = new FakeChannel(alternateBytes);
    cacheFooter(GENERATION_ITEM_ID, alternateBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);

    optimizer.afterRead(alternateBytes.length - 8L, 8, alternateChannel);

    assertThat(alternateChannel.prefetchedRanges()).isEmpty();
  }

  @Test
  void afterRead_touchingLearnedColumns_mergesUpToMaxMergeBytes() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    ParquetColumnChunk categoryChunk =
        columnChunk(singleRowGroupLayout, ParquetGoldenFiles.CATEGORY_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.CATEGORY_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);

    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    assertThat(channel.prefetchedRanges())
        .containsExactly(Range.closedOpen(idChunk.getStartOffset(), categoryChunk.getEndOffset()));
  }

  @ParameterizedTest
  @ValueSource(longs = {0L, -1L})
  void afterRead_nonPositiveMaxMergeBytes_doesNotMergeTouchingChunks(long maxMergeBytes)
      throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    ParquetColumnChunk categoryChunk =
        columnChunk(singleRowGroupLayout, ParquetGoldenFiles.CATEGORY_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.CATEGORY_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    PredictivePrefetchOptimizer noMergeOptimizer =
        new PredictivePrefetchOptimizer(bufferCache, accessHistory, maxMergeBytes);
    try {
      noMergeOptimizer.onOpen(GENERATION_ITEM_ID, cacheManager);

      noMergeOptimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

      assertThat(channel.prefetchedRanges())
          .containsExactly(idChunk.getByteRange(), categoryChunk.getByteRange());
    } finally {
      noMergeOptimizer.onClose();
    }
  }

  @Test
  void read_withoutCachedFooter_doesNotRecordMiss() throws IOException {
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);

    int served = optimizer.read(4L, ByteBuffer.allocate(16), channel);

    assertThat(served).isEqualTo(0);
    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
  }

  @Test
  void afterRead_unparseableCachedFooter_looksUpTheFooterOnce() throws IOException {
    AnalyticsCacheManager countingCacheManager = spy(cacheManager);
    cacheFooter(GENERATION_ITEM_ID, new byte[] {1, 2, 3, 4});
    optimizer.onOpen(GENERATION_ITEM_ID, countingCacheManager);
    optimizer.afterRead(4L, 16, channel);

    optimizer.afterRead(20L, 16, channel);

    verify(countingCacheManager, times(1)).getFooter(any(GcsItemId.class));
  }

  @Test
  void read_cacheMiss_doesNotLookUpTheFooter() throws IOException {
    AnalyticsCacheManager countingCacheManager = spy(cacheManager);
    optimizer.onOpen(GENERATION_ITEM_ID, countingCacheManager);

    optimizer.read(4L, ByteBuffer.allocate(16), channel);

    verify(countingCacheManager, never()).getFooter(any(GcsItemId.class));
  }

  @Test
  void read_cacheHitBeforeTheLayoutIsLoaded_loadsItAndObservesTheRead() throws IOException {
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    PrefetchScheduler preloader = newPreloader();
    try {
      preloader.schedule(channel, ImmutableList.of(Range.closedOpen(4L, 20L)), 512L);

      optimizer.read(4L, ByteBuffer.allocate(16), channel);

      assertThat(accessHistory.getDataColumns(singleRowGroupLayout.getSchemaFingerprint()))
          .containsExactly(ParquetGoldenFiles.ID_COLUMN);
    } finally {
      preloader.close();
    }
  }

  @Test
  void afterRead_trailerReadWithoutCachedFooter_stopsLookingUpTheFooter() throws IOException {
    AnalyticsCacheManager countingCacheManager = spy(cacheManager);
    optimizer.onOpen(GENERATION_ITEM_ID, countingCacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 4, channel);

    optimizer.afterRead(4L, 16, channel);

    verify(countingCacheManager, times(1)).getFooter(any(GcsItemId.class));
  }

  @Test
  void afterRead_footerCachedAfterAnEarlierRead_loadsLayoutAndPrefetches() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.afterRead(0L, 4, channel);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);

    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    assertThat(channel.prefetchedRanges()).containsExactly(idChunk.getByteRange());
  }

  @Test
  void afterRead_footerCachedAfterReadEndingWhereTheTrailerStarts_loadsLayoutAndPrefetches()
      throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 16L, 8, channel);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);

    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    assertThat(channel.prefetchedRanges()).containsExactly(idChunk.getByteRange());
  }

  @Test
  void afterRead_footerCachedAfterVectoredTrailerRead_loadsLayoutAndPrefetches()
      throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.readVectored(
        ImmutableList.of(range(singleRowGroupBytes.length - 8L, 8)), ByteBuffer::allocate, channel);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);

    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    assertThat(channel.prefetchedRanges()).containsExactly(idChunk.getByteRange());
  }

  @Test
  void read_coldFileWithLoadedLayout_doesNotRecordMiss() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);

    optimizer.read(idChunk.getDataPageOffset(), ByteBuffer.allocate(16), channel);

    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
  }

  @Test
  void read_prefetchedBytesGoneFromCache_recordsMiss() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    prefetchIdChunkOnFooterRead();
    bufferCache.invalidateAll();

    optimizer.read(idChunk.getStartOffset(), ByteBuffer.allocate(16), channel);

    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(1L);
  }

  @Test
  void read_bytesOutsideThePrefetchedRanges_doesNotRecordMiss() throws IOException {
    ParquetColumnChunk categoryChunk =
        columnChunk(singleRowGroupLayout, ParquetGoldenFiles.CATEGORY_COLUMN);
    prefetchIdChunkOnFooterRead();

    optimizer.read(categoryChunk.getStartOffset(), ByteBuffer.allocate(16), channel);

    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
  }

  @Test
  void read_prefetchedBytesGoneFromCache_emptyBuffer_doesNotRecordMiss() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    prefetchIdChunkOnFooterRead();
    bufferCache.invalidateAll();

    optimizer.read(idChunk.getStartOffset(), ByteBuffer.allocate(0), channel);

    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
  }

  @Test
  void read_prefetchedBytesReadASecondTime_doesNotRecordMiss() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    prefetchIdChunkOnFooterRead();
    int chunkLength = (int) idChunk.getCompressedSize();
    optimizer.read(idChunk.getStartOffset(), ByteBuffer.allocate(chunkLength), channel);

    optimizer.read(idChunk.getStartOffset(), ByteBuffer.allocate(chunkLength), channel);

    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
  }

  @Test
  void read_missedBytesReadASecondTime_recordsOneMiss() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    prefetchIdChunkOnFooterRead();
    bufferCache.invalidateAll();
    optimizer.read(idChunk.getStartOffset(), ByteBuffer.allocate(16), channel);
    optimizer.afterRead(idChunk.getStartOffset(), 16, channel);

    optimizer.read(idChunk.getStartOffset(), ByteBuffer.allocate(16), channel);

    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(1L);
  }

  @Test
  void read_prefetchThatDidNotFitInTheCache_doesNotRecordMiss() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    PrefetchBufferCache smallCache =
        new PrefetchBufferCache(idChunk.getCompressedSize() - 1, 60, telemetry);
    PredictivePrefetchOptimizer smallCacheOptimizer =
        new PredictivePrefetchOptimizer(smallCache, accessHistory, MAX_MERGE_BYTES);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    smallCacheOptimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    try {
      smallCacheOptimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

      smallCacheOptimizer.read(idChunk.getStartOffset(), ByteBuffer.allocate(16), channel);

      assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
    } finally {
      smallCacheOptimizer.onClose();
    }
  }

  @Test
  void readVectored_prefetchedRangeGoneFromCache_recordsMiss() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    prefetchIdChunkOnFooterRead();
    bufferCache.invalidateAll();

    optimizer.readVectored(
        ImmutableList.of(range(idChunk.getStartOffset(), 16)), ByteBuffer::allocate, channel);

    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(1L);
  }

  @Test
  void readVectored_rangeOutsideThePrefetchedRanges_doesNotRecordMiss() throws IOException {
    ParquetColumnChunk categoryChunk =
        columnChunk(singleRowGroupLayout, ParquetGoldenFiles.CATEGORY_COLUMN);
    prefetchIdChunkOnFooterRead();

    optimizer.readVectored(
        ImmutableList.of(range(categoryChunk.getStartOffset(), 16)), ByteBuffer::allocate, channel);

    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
  }

  @Test
  void readVectored_rangeRunningPastThePrefetchedRanges_doesNotRecordMiss() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    prefetchIdChunkOnFooterRead();
    bufferCache.invalidateAll();
    int pastTheChunk = (int) idChunk.getCompressedSize() + 16;

    optimizer.readVectored(
        ImmutableList.of(range(idChunk.getStartOffset(), pastTheChunk)),
        ByteBuffer::allocate,
        channel);

    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
  }

  @Test
  void readVectored_prefetchedRangeGoneFromCache_zeroLengthRange_doesNotRecordMiss()
      throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    prefetchIdChunkOnFooterRead();
    bufferCache.invalidateAll();

    optimizer.readVectored(
        ImmutableList.of(range(idChunk.getStartOffset(), 0)), ByteBuffer::allocate, channel);

    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
  }

  @Test
  void readVectored_prefetchedRangeReadASecondTime_doesNotRecordMiss() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    prefetchIdChunkOnFooterRead();
    int chunkLength = (int) idChunk.getCompressedSize();
    optimizer.readVectored(
        ImmutableList.of(range(idChunk.getStartOffset(), chunkLength)),
        ByteBuffer::allocate,
        channel);

    optimizer.readVectored(
        ImmutableList.of(range(idChunk.getStartOffset(), chunkLength)),
        ByteBuffer::allocate,
        channel);

    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
  }

  @Test
  void readVectored_missedRangeReadASecondTime_recordsOneMiss() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    prefetchIdChunkOnFooterRead();
    bufferCache.invalidateAll();
    optimizer.readVectored(
        ImmutableList.of(range(idChunk.getStartOffset(), 16)), ByteBuffer::allocate, channel);

    optimizer.readVectored(
        ImmutableList.of(range(idChunk.getStartOffset(), 16)), ByteBuffer::allocate, channel);

    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(1L);
  }

  @Test
  void readVectored_coldLearnsColumnAndWarmServesFromCache() throws Exception {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    GcsObjectRange coldRange = range(idChunk.getStartOffset(), (int) idChunk.getCompressedSize());

    List<GcsObjectRange> unservedCold =
        optimizer.readVectored(ImmutableList.of(coldRange), ByteBuffer::allocate, channel);

    assertThat(unservedCold).containsExactly(coldRange);
    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
    optimizer.onClose();

    // Warm file: footer read prefetches the learned column; vectored read serves it from cache.
    FakeChannel warmChannel = new FakeChannel(singleRowGroupBytes);
    cacheFooter(SECOND_GENERATION_ITEM_ID, singleRowGroupBytes);
    PredictivePrefetchOptimizer warmOptimizer =
        new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
    warmOptimizer.onOpen(SECOND_GENERATION_ITEM_ID, cacheManager);
    try {
      warmOptimizer.afterRead(singleRowGroupBytes.length - 8L, 8, warmChannel);
      GcsObjectRange warmRange = range(idChunk.getStartOffset(), (int) idChunk.getCompressedSize());

      List<GcsObjectRange> unservedWarm =
          warmOptimizer.readVectored(
              ImmutableList.of(warmRange), ByteBuffer::allocate, warmChannel);

      assertThat(unservedWarm).isEmpty();
      ByteBuffer result = warmRange.getByteBufferFuture().get(5, TimeUnit.SECONDS);
      assertThat(toBytes(result))
          .isEqualTo(
              slice(
                  singleRowGroupBytes,
                  idChunk.getStartOffset(),
                  (int) idChunk.getCompressedSize()));
      assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_HIT)).isEqualTo(1L);
    } finally {
      warmOptimizer.onClose();
    }
  }

  @Test
  void readVectored_withoutLoadedTracker_returnsRangesWithoutRecordingMiss() throws IOException {
    optimizer.onOpen(ITEM_ID, cacheManager);
    GcsObjectRange request = range(4L, 16);

    List<GcsObjectRange> unserved =
        optimizer.readVectored(ImmutableList.of(request), ByteBuffer::allocate, channel);

    assertThat(unserved).containsExactly(request);
    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
  }

  @Test
  void readVectored_whenPrefetchDownloadFails_fallsBackToSourceAndRecordsMiss() throws Exception {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    channel.holdPrefetches();
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    GcsObjectRange request = range(idChunk.getStartOffset(), (int) idChunk.getCompressedSize());
    List<GcsObjectRange> unserved =
        optimizer.readVectored(ImmutableList.of(request), ByteBuffer::allocate, channel);
    assertThat(unserved).isEmpty();

    channel.failHeldPrefetches(new IOException("prefetch failed"));

    ByteBuffer result = request.getByteBufferFuture().get(5, TimeUnit.SECONDS);
    assertThat(toBytes(result))
        .isEqualTo(
            slice(
                singleRowGroupBytes, idChunk.getStartOffset(), (int) idChunk.getCompressedSize()));
    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(1L);
  }

  @Test
  void readVectored_whenFallbackReadThrowsIOException_failsRangeFuture() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    channel.holdPrefetches();
    channel.failReadVectoredWith(new IOException("fallback failed"));
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    GcsObjectRange request = range(idChunk.getStartOffset(), (int) idChunk.getCompressedSize());
    optimizer.readVectored(ImmutableList.of(request), ByteBuffer::allocate, channel);
    channel.failHeldPrefetches(new IOException("prefetch failed"));

    ExecutionException error =
        assertThrows(
            ExecutionException.class, () -> request.getByteBufferFuture().get(5, TimeUnit.SECONDS));
    assertThat(error.getCause()).hasMessageThat().isEqualTo("fallback failed");
  }

  @Test
  void readVectored_fallbackWithoutTracker_doesNotRecordMiss() throws Exception {
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    channel.holdPrefetches();
    PrefetchScheduler preloader = newPreloader();
    try {
      preloader.schedule(channel, ImmutableList.of(Range.closedOpen(4L, 20L)), 512L);
      GcsObjectRange request = range(4L, 16);
      optimizer.readVectored(ImmutableList.of(request), ByteBuffer::allocate, channel);

      channel.failHeldPrefetches(new IOException("prefetch failed"));

      ByteBuffer result = request.getByteBufferFuture().get(5, TimeUnit.SECONDS);
      assertThat(toBytes(result)).isEqualTo(slice(singleRowGroupBytes, 4L, 16));
      assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
    } finally {
      preloader.close();
    }
  }

  @Test
  void onClose_afterDictionaryPageRead_recordsDictionaryColumn() throws IOException {
    Range<Long> dictionaryPage = ParquetGoldenFiles.SINGLE_ROW_GROUP_CATEGORY_DICTIONARY_PAGE;
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.afterRead(
        dictionaryPage.lowerEndpoint(),
        (int) (dictionaryPage.upperEndpoint() - dictionaryPage.lowerEndpoint()),
        channel);

    optimizer.onClose();

    assertThat(accessHistory.getDictionaryColumns(singleRowGroupLayout.getSchemaFingerprint()))
        .containsExactly(ParquetGoldenFiles.CATEGORY_COLUMN);
  }

  @Test
  void onClose_streamWithoutGeneration_releasesItsCachedBytes() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    PrefetchBufferCache oneChunkCache =
        new PrefetchBufferCache(idChunk.getCompressedSize(), 60, telemetry);
    PredictivePrefetchOptimizer firstOptimizer =
        new PredictivePrefetchOptimizer(
            oneChunkCache,
            accessHistory,
            MAX_MERGE_BYTES,
            () -> Optional.of(ByteBuffer.wrap(singleRowGroupBytes)));
    PredictivePrefetchOptimizer secondOptimizer =
        new PredictivePrefetchOptimizer(
            oneChunkCache,
            accessHistory,
            MAX_MERGE_BYTES,
            () -> Optional.of(ByteBuffer.wrap(singleRowGroupBytes)));
    FakeChannel secondChannel = new FakeChannel(singleRowGroupBytes);
    firstOptimizer.onOpen(ITEM_ID, cacheManager);
    firstOptimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
    secondOptimizer.onOpen(SECOND_ITEM_ID, cacheManager);
    try {
      firstOptimizer.onClose();

      secondOptimizer.afterRead(singleRowGroupBytes.length - 8L, 8, secondChannel);

      assertThat(secondChannel.prefetchedRanges()).containsExactly(idChunk.getByteRange());
    } finally {
      secondOptimizer.onClose();
    }
  }

  @Test
  void onClose_cancelsInFlightPrefetches() throws IOException {
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    channel.holdPrefetches();
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    optimizer.onClose();

    assertThat(channel.heldPrefetches()).hasSize(1);
    assertThat(channel.heldPrefetches().get(0).getByteBufferFuture().isCancelled()).isTrue();
  }

  @Test
  void read_streamsOnDifferentGenerationsOfOneObject_servesOwnGenerationBytes() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    byte[] overwrittenBytes = singleRowGroupBytes.clone();
    overwrittenBytes[(int) idChunk.getDataPageOffset()] ^= 0x5A;
    FakeChannel overwrittenChannel = new FakeChannel(overwrittenBytes);
    PredictivePrefetchOptimizer overwrittenOptimizer =
        new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
    openOnGeneration(optimizer, channel, 1L, singleRowGroupBytes);
    openOnGeneration(overwrittenOptimizer, overwrittenChannel, 2L, overwrittenBytes);
    try {
      optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
      overwrittenOptimizer.afterRead(overwrittenBytes.length - 8L, 8, overwrittenChannel);
      ByteBuffer dst = ByteBuffer.allocate(32);

      overwrittenOptimizer.read(idChunk.getDataPageOffset(), dst, overwrittenChannel);

      assertThat(dst.array()).isEqualTo(slice(overwrittenBytes, idChunk.getDataPageOffset(), 32));
    } finally {
      overwrittenOptimizer.onClose();
    }
  }

  @Test
  void read_streamsWithoutGenerationOnOneObject_servesOwnBytes() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    byte[] overwrittenBytes = singleRowGroupBytes.clone();
    overwrittenBytes[(int) idChunk.getDataPageOffset()] ^= 0x5A;
    FakeChannel overwrittenChannel = new FakeChannel(overwrittenBytes);
    PredictivePrefetchOptimizer firstLocalOptimizer =
        new PredictivePrefetchOptimizer(
            bufferCache,
            accessHistory,
            MAX_MERGE_BYTES,
            () -> Optional.of(ByteBuffer.wrap(singleRowGroupBytes)));
    PredictivePrefetchOptimizer overwrittenOptimizer =
        new PredictivePrefetchOptimizer(
            bufferCache,
            accessHistory,
            MAX_MERGE_BYTES,
            () -> Optional.of(ByteBuffer.wrap(overwrittenBytes)));
    firstLocalOptimizer.onOpen(ITEM_ID, cacheManager);
    overwrittenOptimizer.onOpen(ITEM_ID, cacheManager);
    try {
      firstLocalOptimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
      overwrittenOptimizer.afterRead(overwrittenBytes.length - 8L, 8, overwrittenChannel);
      ByteBuffer dst = ByteBuffer.allocate(32);

      overwrittenOptimizer.read(idChunk.getDataPageOffset(), dst, overwrittenChannel);

      assertThat(dst.array()).isEqualTo(slice(overwrittenBytes, idChunk.getDataPageOffset(), 32));
    } finally {
      firstLocalOptimizer.onClose();
      overwrittenOptimizer.onClose();
    }
  }

  @Test
  void read_streamsWithZeroGeneration_usePrivateCacheAndBypassSharedFooterCache()
      throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    GcsItemId zeroGenId =
        GcsItemId.builder()
            .setBucketName("bucket")
            .setObjectName("data.parquet")
            .setContentGeneration(0L)
            .build();
    cacheFooter(zeroGenId, singleRowGroupBytes);
    AnalyticsCacheManager countingCacheManager = spy(cacheManager);
    byte[] overwrittenBytes = singleRowGroupBytes.clone();
    overwrittenBytes[(int) idChunk.getDataPageOffset()] ^= 0x33;
    FakeChannel overwrittenChannel = new FakeChannel(overwrittenBytes);
    PredictivePrefetchOptimizer firstZeroOpt =
        new PredictivePrefetchOptimizer(
            bufferCache,
            accessHistory,
            MAX_MERGE_BYTES,
            () -> Optional.of(ByteBuffer.wrap(singleRowGroupBytes)));
    PredictivePrefetchOptimizer secondZeroOpt =
        new PredictivePrefetchOptimizer(
            bufferCache,
            accessHistory,
            MAX_MERGE_BYTES,
            () -> Optional.of(ByteBuffer.wrap(overwrittenBytes)));
    optimizer.onOpen(zeroGenId, countingCacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
    assertThat(channel.prefetchedRanges()).isEmpty();
    firstZeroOpt.onOpen(zeroGenId, countingCacheManager);
    secondZeroOpt.onOpen(zeroGenId, countingCacheManager);
    try {
      firstZeroOpt.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
      secondZeroOpt.afterRead(overwrittenBytes.length - 8L, 8, overwrittenChannel);
      ByteBuffer dst = ByteBuffer.allocate(32);

      secondZeroOpt.read(idChunk.getDataPageOffset(), dst, overwrittenChannel);

      assertThat(dst.array()).isEqualTo(slice(overwrittenBytes, idChunk.getDataPageOffset(), 32));
      verify(countingCacheManager, never()).getFooter(any(GcsItemId.class));
    } finally {
      firstZeroOpt.onClose();
      secondZeroOpt.onClose();
    }
  }

  @Test
  void afterRead_absentGenerationWithEmptyLocalFooter_bypassesSharedFooterCache()
      throws IOException {
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    AnalyticsCacheManager countingCacheManager = spy(cacheManager);
    optimizer.onOpen(ITEM_ID, countingCacheManager);

    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    assertThat(channel.prefetchedRanges()).isEmpty();
    verify(countingCacheManager, never()).getFooter(any(GcsItemId.class));
  }

  @Test
  void afterRead_streamsOnSameGeneration_secondStreamReusesFirstStreamsPrefetch()
      throws IOException {
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    FakeChannel secondChannel = new FakeChannel(singleRowGroupBytes);
    PredictivePrefetchOptimizer secondOptimizer =
        new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    secondOptimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    try {
      optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

      secondOptimizer.afterRead(singleRowGroupBytes.length - 8L, 8, secondChannel);

      assertThat(secondChannel.prefetchedRanges()).isEmpty();
    } finally {
      secondOptimizer.onClose();
    }
  }

  @Test
  void read_beforeSizeIsKnown_doesNotServeFromCache() throws IOException {
    PrefetchScheduler preloader = newPreloader();
    try {
      preloader.schedule(channel, ImmutableList.of(Range.closedOpen(4L, 20L)), 512L);
      FakeChannel unresolvedChannel = new FakeChannel(singleRowGroupBytes);
      unresolvedChannel.setItemInfo(null);
      optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);

      int served = optimizer.read(4L, ByteBuffer.allocate(16), unresolvedChannel);

      assertThat(served).isEqualTo(0);
    } finally {
      preloader.close();
    }
  }

  @Test
  void readVectored_beforeSizeIsKnown_returnsAllRanges() throws IOException {
    PrefetchScheduler preloader = newPreloader();
    try {
      preloader.schedule(channel, ImmutableList.of(Range.closedOpen(4L, 20L)), 512L);
      FakeChannel unresolvedChannel = new FakeChannel(singleRowGroupBytes);
      unresolvedChannel.setItemInfo(null);
      optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
      GcsObjectRange request = range(4L, 16);

      List<GcsObjectRange> unserved =
          optimizer.readVectored(
              ImmutableList.of(request), ByteBuffer::allocate, unresolvedChannel);

      assertThat(unserved).containsExactly(request);
    } finally {
      preloader.close();
    }
  }

  @Test
  void smartReadChannel_footerOptimizerServesFooterTail_prefetchesLearnedColumn()
      throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    GcsReadOptions readOptions =
        GcsReadOptions.builder()
            .setFooterPrefetchEnabled(true)
            .setFooterPrefetchSizeSmallFile(FOOTER_TAIL_BYTES)
            .build();
    GcsFileInfo fileInfo =
        GcsFileInfo.builder()
            .setItemInfo(
                GcsItemInfo.builder()
                    .setItemId(ITEM_ID)
                    .setSize(singleRowGroupBytes.length)
                    .build())
            .setUri(URI.create("gs://bucket/data.parquet"))
            .setAttributes(ImmutableMap.of())
            .build();
    GcsFooterOptimizer footerOptimizer = new GcsFooterOptimizer(readOptions, telemetry);
    PredictivePrefetchOptimizer wiredOptimizer =
        new PredictivePrefetchOptimizer(
            bufferCache, accessHistory, MAX_MERGE_BYTES, footerOptimizer::getLocalFooterBuffer);
    try (SmartReadChannel smartChannel =
        SmartReadChannel.builder()
            .setDelegate(channel)
            .setItemId(ITEM_ID)
            .setFileInfo(fileInfo)
            .setCacheManager(cacheManager)
            .addOptimizer(footerOptimizer)
            .addOptimizer(wiredOptimizer)
            .build()) {
      smartChannel.position(singleRowGroupBytes.length - 8L);

      smartChannel.read(ByteBuffer.allocate(8));

      assertThat(channel.prefetchedRanges()).containsExactly(idChunk.getByteRange());
      assertThat(cacheManager.getFooter(ITEM_ID)).isEmpty();
    }
  }

  @Test
  void read_warmFilteredMultiRowGroup_prefetchesDictsAtFooterAndFirstRowGroupDataOnDictRead()
      throws IOException {
    byte[] multiBytes = ParquetGoldenFiles.read(ParquetGoldenFiles.MULTI_ROW_GROUP);
    ParquetFileLayout multiLayout = parseLayout(multiBytes);
    accessHistory.recordDataAccess(
        multiLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDictionaryAccess(
        multiLayout.getSchemaFingerprint(), ParquetGoldenFiles.CATEGORY_COLUMN);
    FakeChannel multiChannel = new FakeChannel(multiBytes);
    cacheFooter(GENERATION_ITEM_ID, multiBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);

    optimizer.afterRead(multiBytes.length - 8L, 8, multiChannel);

    List<Range<Long>> expectedDicts = new ArrayList<>();
    for (ParquetRowGroup rowGroup : multiLayout.getRowGroups()) {
      expectedDicts.add(
          rowGroup
              .getColumnChunk(ParquetGoldenFiles.CATEGORY_COLUMN)
              .orElseThrow()
              .getDictionaryPageRange()
              .orElseThrow());
    }
    assertThat(multiChannel.prefetchedRanges()).containsExactlyElementsIn(expectedDicts).inOrder();

    Range<Long> rg0Dict = expectedDicts.get(0);
    int rg0DictLength = (int) (rg0Dict.upperEndpoint() - rg0Dict.lowerEndpoint());
    ByteBuffer rg0DictBuf = ByteBuffer.allocate(rg0DictLength);
    assertThat(optimizer.read(rg0Dict.lowerEndpoint(), rg0DictBuf, multiChannel))
        .isEqualTo(rg0DictLength);

    Range<Long> rg0IdChunk =
        multiLayout
            .getRowGroups()
            .get(0)
            .getColumnChunk(ParquetGoldenFiles.ID_COLUMN)
            .orElseThrow()
            .getByteRange();
    assertThat(multiChannel.prefetchedRanges()).contains(rg0IdChunk);
    int prefetchesAfterRg0Dict = multiChannel.prefetchedRanges().size();

    // Reading RG 1's dictionary while RG 0's data prefetch is still pending does not prefetch RG 1.
    Range<Long> rg1Dict = expectedDicts.get(1);
    int rg1DictLength = (int) (rg1Dict.upperEndpoint() - rg1Dict.lowerEndpoint());
    assertThat(
            optimizer.read(
                rg1Dict.lowerEndpoint(), ByteBuffer.allocate(rg1DictLength), multiChannel))
        .isEqualTo(rg1DictLength);
    assertThat(multiChannel.prefetchedRanges()).hasSize(prefetchesAfterRg0Dict);
  }

  @Test
  void read_inFlightCachedDictionaryPage_triggersDataPrefetchBeforeWaitingForDictionary()
      throws Exception {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    Range<Long> categoryDict = ParquetGoldenFiles.SINGLE_ROW_GROUP_CATEGORY_DICTIONARY_PAGE;
    int dictLength = (int) (categoryDict.upperEndpoint() - categoryDict.lowerEndpoint());
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDictionaryAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.CATEGORY_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    channel.holdPrefetches();
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
    assertThat(channel.prefetchedRanges()).containsExactly(categoryDict);

    ExecutorService readerThread = Executors.newSingleThreadExecutor();
    ByteBuffer dst = ByteBuffer.allocate(dictLength);
    try {
      Future<Integer> readFuture =
          readerThread.submit(() -> optimizer.read(categoryDict.lowerEndpoint(), dst, channel));

      // Wait until the dictionary read triggers the data prefetch while the dictionary itself is
      // still held in flight.
      long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (!channel.prefetchedRanges().contains(idChunk.getByteRange())
          && System.nanoTime() < deadlineNanos) {
        Thread.sleep(5);
      }
      assertThat(channel.prefetchedRanges()).containsExactly(categoryDict, idChunk.getByteRange());
      assertThat(readFuture.isDone()).isFalse();

      channel.completeHeldPrefetches();

      assertThat(readFuture.get(5, TimeUnit.SECONDS)).isEqualTo(dictLength);
      assertThat(dst.array())
          .isEqualTo(slice(singleRowGroupBytes, categoryDict.lowerEndpoint(), dictLength));
    } finally {
      channel.completeHeldPrefetches();
      readerThread.shutdownNow();
    }
  }

  @Test
  void read_uncachedMultiSliceDictionaryPageOfDataColumn_doesNotInterceptSecondSliceWithChunk()
      throws IOException {
    ParquetColumnChunk categoryChunk =
        columnChunk(singleRowGroupLayout, ParquetGoldenFiles.CATEGORY_COLUMN);
    Range<Long> categoryDict = ParquetGoldenFiles.SINGLE_ROW_GROUP_CATEGORY_DICTIONARY_PAGE;
    int dictLength = (int) (categoryDict.upperEndpoint() - categoryDict.lowerEndpoint());
    int firstSliceLength = 10;
    int secondSliceLength = dictLength - firstSliceLength;
    long fingerprint = singleRowGroupLayout.getSchemaFingerprint();
    accessHistory.recordDataAccess(fingerprint, ParquetGoldenFiles.CATEGORY_COLUMN);
    accessHistory.recordDictionaryAccess(fingerprint, ParquetGoldenFiles.CATEGORY_COLUMN);
    closeFooterGate(fingerprint);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    channel.holdPrefetches();
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
    assertThat(channel.prefetchedRanges()).isEmpty();

    // Slice 1 misses cache and does not schedule the column chunk yet.
    int slice1Served =
        optimizer.read(
            categoryDict.lowerEndpoint(), ByteBuffer.allocate(firstSliceLength), channel);
    optimizer.afterRead(categoryDict.lowerEndpoint(), firstSliceLength, channel);
    assertThat(slice1Served).isEqualTo(0);
    assertThat(channel.prefetchedRanges()).isEmpty();

    // Slice 2 also misses cache (never intercepted by a held chunk) and triggers chunk prefetch in
    // afterRead once the dictionary page ends.
    long slice2Start = categoryDict.lowerEndpoint() + firstSliceLength;
    int slice2Served = optimizer.read(slice2Start, ByteBuffer.allocate(secondSliceLength), channel);
    assertThat(slice2Served).isEqualTo(0);
    assertThat(channel.prefetchedRanges()).isEmpty();

    optimizer.afterRead(slice2Start, secondSliceLength, channel);
    assertThat(channel.prefetchedRanges()).containsExactly(categoryChunk.getByteRange());
    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);

    // Once the prefetched chunk completes, reading the full chunk from its start hits the cache.
    channel.completeHeldPrefetches();
    int chunkLength = (int) categoryChunk.getCompressedSize();
    ByteBuffer chunkBuf = ByteBuffer.allocate(chunkLength);
    int chunkServed = optimizer.read(categoryChunk.getStartOffset(), chunkBuf, channel);
    assertThat(chunkServed).isEqualTo(chunkLength);
    assertThat(chunkBuf.array())
        .isEqualTo(slice(singleRowGroupBytes, categoryChunk.getStartOffset(), chunkLength));
  }

  @Test
  void goldenFiles_dictionaryEncodedChunks_dictionaryPagesEndAtDataPageOffset() throws Exception {
    for (String fileName :
        ImmutableList.of(
            ParquetGoldenFiles.SINGLE_ROW_GROUP,
            ParquetGoldenFiles.MULTI_ROW_GROUP,
            ParquetGoldenFiles.DICTIONARY_FALLBACK)) {
      byte[] fileBytes = ParquetGoldenFiles.read(fileName);
      ParquetFileLayout fileLayout = parseLayout(fileBytes);
      int checkedChunks = 0;
      for (ParquetRowGroup rowGroup : fileLayout.getRowGroups()) {
        for (ParquetColumnChunk chunk : rowGroup.getColumnChunks().values()) {
          if (!chunk.hasDictionaryPage()) {
            continue;
          }
          int dictRegionLength = (int) (chunk.getDataPageOffset() - chunk.getStartOffset());
          ByteArrayInputStream pageStream =
              new ByteArrayInputStream(fileBytes, (int) chunk.getStartOffset(), dictRegionLength);
          PageHeader pageHeader = new PageHeader();
          pageHeader.read(
              new BoundedCompactProtocol(new TIOStreamTransport(pageStream), dictRegionLength));
          int headerBytes = dictRegionLength - pageStream.available();
          assertThat(pageHeader.getType()).isEqualTo(PageType.DICTIONARY_PAGE);
          assertThat(headerBytes + pageHeader.getCompressed_page_size())
              .isEqualTo(dictRegionLength);
          checkedChunks++;
        }
      }
      assertThat(checkedChunks).isGreaterThan(0);
    }
  }

  @Test
  void onClose_twoFooterRejectedFiles_closesFooterGateAndDefersDictionaryPrefetchToFirstDictRead()
      throws IOException {
    byte[] multiBytes = ParquetGoldenFiles.read(ParquetGoldenFiles.MULTI_ROW_GROUP);
    ParquetFileLayout multiLayout = parseLayout(multiBytes);
    long fingerprint = multiLayout.getSchemaFingerprint();
    accessHistory.recordDataAccess(fingerprint, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDictionaryAccess(fingerprint, ParquetGoldenFiles.CATEGORY_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, multiBytes);

    for (GcsItemId rejectedItemId :
        ImmutableList.of(SECOND_GENERATION_ITEM_ID, THIRD_GENERATION_ITEM_ID)) {
      PredictivePrefetchOptimizer rejected =
          new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
      FakeChannel rejectedChannel = new FakeChannel(multiBytes);
      cacheFooter(rejectedItemId, multiBytes);
      rejected.onOpen(rejectedItemId, cacheManager);
      rejected.afterRead(multiBytes.length - 8L, 8, rejectedChannel);
      rejected.onClose();
    }

    FakeChannel thirdChannel = new FakeChannel(multiBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.afterRead(multiBytes.length - 8L, 8, thirdChannel);
    assertThat(thirdChannel.prefetchedRanges()).isEmpty();

    Range<Long> rg0Dict =
        multiLayout
            .getRowGroups()
            .get(0)
            .getColumnChunk(ParquetGoldenFiles.CATEGORY_COLUMN)
            .orElseThrow()
            .getDictionaryPageRange()
            .orElseThrow();
    int rg0DictLen = (int) (rg0Dict.upperEndpoint() - rg0Dict.lowerEndpoint());
    assertThat(
            optimizer.read(rg0Dict.lowerEndpoint(), ByteBuffer.allocate(rg0DictLen), thirdChannel))
        .isEqualTo(0);
    optimizer.afterRead(rg0Dict.lowerEndpoint(), rg0DictLen, thirdChannel);

    List<Range<Long>> expectedRanges = new ArrayList<>();
    for (int rg = 1; rg < multiLayout.getRowGroups().size(); rg++) {
      expectedRanges.add(
          multiLayout
              .getRowGroups()
              .get(rg)
              .getColumnChunk(ParquetGoldenFiles.CATEGORY_COLUMN)
              .orElseThrow()
              .getDictionaryPageRange()
              .orElseThrow());
    }
    expectedRanges.add(
        multiLayout
            .getRowGroups()
            .get(0)
            .getColumnChunk(ParquetGoldenFiles.ID_COLUMN)
            .orElseThrow()
            .getByteRange());
    assertThat(thirdChannel.prefetchedRanges()).containsExactlyElementsIn(expectedRanges).inOrder();
  }

  @Test
  void onClose_twoDictRejectedFiles_closesDictionaryGateButKeepsFooterDictionaryPrefetchOpen()
      throws IOException {
    Range<Long> categoryDict = ParquetGoldenFiles.SINGLE_ROW_GROUP_CATEGORY_DICTIONARY_PAGE;
    int dictLen = (int) (categoryDict.upperEndpoint() - categoryDict.lowerEndpoint());
    long fingerprint = singleRowGroupLayout.getSchemaFingerprint();
    accessHistory.recordDataAccess(fingerprint, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDictionaryAccess(fingerprint, ParquetGoldenFiles.CATEGORY_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);

    for (GcsItemId rejectedItemId :
        ImmutableList.of(SECOND_GENERATION_ITEM_ID, THIRD_GENERATION_ITEM_ID)) {
      PredictivePrefetchOptimizer rejected =
          new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
      FakeChannel rejectedChannel = new FakeChannel(singleRowGroupBytes);
      cacheFooter(rejectedItemId, singleRowGroupBytes);
      rejected.onOpen(rejectedItemId, cacheManager);
      rejected.afterRead(singleRowGroupBytes.length - 8L, 8, rejectedChannel);
      rejected.read(categoryDict.lowerEndpoint(), ByteBuffer.allocate(dictLen), rejectedChannel);
      rejected.onClose();
    }

    FakeChannel thirdChannel = new FakeChannel(singleRowGroupBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, thirdChannel);
    assertThat(thirdChannel.prefetchedRanges()).containsExactly(categoryDict);

    int served =
        optimizer.read(categoryDict.lowerEndpoint(), ByteBuffer.allocate(dictLen), thirdChannel);

    assertThat(served).isEqualTo(dictLen);
    assertThat(thirdChannel.prefetchedRanges()).containsExactly(categoryDict);
  }

  @Test
  void read_dataReadRecordsSurvivedBeforeClose_keepsDictionaryGateOpenForNextStream()
      throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    Range<Long> categoryDict = ParquetGoldenFiles.SINGLE_ROW_GROUP_CATEGORY_DICTIONARY_PAGE;
    int dictLen = (int) (categoryDict.upperEndpoint() - categoryDict.lowerEndpoint());
    long fingerprint = singleRowGroupLayout.getSchemaFingerprint();
    accessHistory.recordDataAccess(fingerprint, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDictionaryAccess(fingerprint, ParquetGoldenFiles.CATEGORY_COLUMN);
    accessHistory.recordFileOutcome(
        fingerprint,
        SECOND_GENERATION_ITEM_ID,
        SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);
    accessHistory.recordFileOutcome(
        fingerprint, THIRD_GENERATION_ITEM_ID, SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);
    accessHistory.recordFileOutcome(
        fingerprint, FOURTH_GENERATION_ITEM_ID, SchemaAccessHistory.FileFilterOutcome.SURVIVED);
    assertThat(accessHistory.shouldSpeculateOnDictionary(fingerprint)).isFalse();
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);

    // Stream stays open after reading data; SURVIVED must already be recorded.
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
    optimizer.afterRead(idChunk.getDataPageOffset(), 16, channel);

    assertThat(accessHistory.shouldSpeculateOnDictionary(fingerprint)).isTrue();
    PredictivePrefetchOptimizer nextStream =
        new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
    FakeChannel nextChannel = new FakeChannel(singleRowGroupBytes);
    try {
      nextStream.onOpen(SECOND_GENERATION_ITEM_ID, cacheManager);
      cacheFooter(SECOND_GENERATION_ITEM_ID, singleRowGroupBytes);
      nextStream.afterRead(singleRowGroupBytes.length - 8L, 8, nextChannel);
      nextStream.read(categoryDict.lowerEndpoint(), ByteBuffer.allocate(dictLen), nextChannel);

      assertThat(nextChannel.prefetchedRanges()).contains(idChunk.getByteRange());
    } finally {
      nextStream.onClose();
    }
  }

  @Test
  void read_inFlightDictionaryPageOfDataColumn_isServedWhileItsChunkIsStillInFlight()
      throws Exception {
    Range<Long> chunkRange = learnCategoryAsDictionaryAndDataColumn();
    Range<Long> categoryDict = ParquetGoldenFiles.SINGLE_ROW_GROUP_CATEGORY_DICTIONARY_PAGE;
    int dictLength = (int) (categoryDict.upperEndpoint() - categoryDict.lowerEndpoint());
    channel.holdPrefetches();
    readFooterOnMainStream();
    ByteBuffer dst = ByteBuffer.allocate(dictLength);
    ExecutorService readerThread = Executors.newSingleThreadExecutor();
    try {
      Future<Integer> dictionaryRead =
          readerThread.submit(() -> optimizer.read(categoryDict.lowerEndpoint(), dst, channel));
      waitForPrefetchOf(chunkRange);

      channel.completeHeldPrefetch(categoryDict);

      assertThat(dictionaryRead.get(5, TimeUnit.SECONDS)).isEqualTo(dictLength);
      assertThat(dst.array())
          .isEqualTo(slice(singleRowGroupBytes, categoryDict.lowerEndpoint(), dictLength));
      assertThat(channel.isHeld(chunkRange)).isTrue();
    } finally {
      channel.completeHeldPrefetches();
      readerThread.shutdownNow();
    }
  }

  @Test
  void read_chunkScheduledByItsDictionaryReadFails_recordsMiss() throws IOException {
    Range<Long> chunkRange = readCachedDictionaryThenFailItsChunk();

    int served = optimizer.read(chunkRange.lowerEndpoint(), ByteBuffer.allocate(16), channel);

    assertThat(served).isEqualTo(0);
    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(1L);
  }

  @Test
  void readVectored_chunkScheduledByItsDictionaryReadFails_recordsMiss() throws IOException {
    Range<Long> chunkRange = readCachedDictionaryThenFailItsChunk();
    GcsObjectRange request = rangeOf(chunkRange);

    List<GcsObjectRange> unserved =
        optimizer.readVectored(ImmutableList.of(request), ByteBuffer::allocate, channel);

    assertThat(unserved).containsExactly(request);
    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(1L);
  }

  @Test
  void readVectored_knownDictionaryPage_prefetchesLaterDictionariesAndRowGroupData()
      throws Exception {
    byte[] multiBytes = ParquetGoldenFiles.read(ParquetGoldenFiles.MULTI_ROW_GROUP);
    ParquetFileLayout multiLayout = parseLayout(multiBytes);
    long fingerprint = multiLayout.getSchemaFingerprint();
    accessHistory.recordDataAccess(fingerprint, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDictionaryAccess(fingerprint, ParquetGoldenFiles.CATEGORY_COLUMN);
    closeFooterGate(fingerprint);
    FakeChannel multiChannel = new FakeChannel(multiBytes);
    cacheFooter(GENERATION_ITEM_ID, multiBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    List<Range<Long>> dictionaries = new ArrayList<>();
    for (ParquetRowGroup rowGroup : multiLayout.getRowGroups()) {
      dictionaries.add(
          rowGroup
              .getColumnChunk(ParquetGoldenFiles.CATEGORY_COLUMN)
              .orElseThrow()
              .getDictionaryPageRange()
              .orElseThrow());
    }
    GcsObjectRange firstDictionary = rangeOf(dictionaries.get(0));

    List<GcsObjectRange> unserved =
        optimizer.readVectored(
            ImmutableList.of(firstDictionary), ByteBuffer::allocate, multiChannel);

    assertThat(unserved).containsExactly(firstDictionary);
    List<Range<Long>> expectedPrefetches =
        new ArrayList<>(dictionaries.subList(1, dictionaries.size()));
    expectedPrefetches.add(columnChunk(multiLayout, ParquetGoldenFiles.ID_COLUMN).getByteRange());
    assertThat(multiChannel.prefetchedRanges())
        .containsExactlyElementsIn(expectedPrefetches)
        .inOrder();

    GcsObjectRange secondDictionary = rangeOf(dictionaries.get(1));
    assertThat(
            optimizer.readVectored(
                ImmutableList.of(secondDictionary), ByteBuffer::allocate, multiChannel))
        .isEmpty();
    assertThat(toBytes(secondDictionary.getByteBufferFuture().get(5, TimeUnit.SECONDS)))
        .isEqualTo(slice(multiBytes, secondDictionary.getOffset(), secondDictionary.getLength()));
  }

  @Test
  void read_trackingFails_stillServesCachedBytes() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory = spy(accessHistory);
    optimizer = new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
    prefetchIdChunkOnFooterRead();
    failTracking();
    ByteBuffer dst = ByteBuffer.allocate(16);

    int served = optimizer.read(idChunk.getStartOffset(), dst, channel);

    assertThat(served).isEqualTo(16);
    assertThat(dst.array()).isEqualTo(slice(singleRowGroupBytes, idChunk.getStartOffset(), 16));
  }

  @Test
  void readVectored_trackingFails_stillReturnsUnservedRanges() throws IOException {
    accessHistory = spy(accessHistory);
    optimizer = new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    failTracking();
    GcsObjectRange request =
        rangeOf(columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN).getByteRange());

    List<GcsObjectRange> unserved =
        optimizer.readVectored(ImmutableList.of(request), ByteBuffer::allocate, channel);

    assertThat(unserved).containsExactly(request);
  }

  @Test
  void onClose_footerOnlyStreamBeforeEachDataStream_keepsPrefetchingInDataStreams()
      throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);

    for (GcsItemId fileId :
        ImmutableList.of(GENERATION_ITEM_ID, SECOND_GENERATION_ITEM_ID, THIRD_GENERATION_ITEM_ID)) {
      cacheFooter(fileId, singleRowGroupBytes);
      PredictivePrefetchOptimizer footerStream =
          new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
      footerStream.onOpen(fileId, cacheManager);
      footerStream.afterRead(
          singleRowGroupBytes.length - 8L, 8, new FakeChannel(singleRowGroupBytes));
      footerStream.onClose();

      PredictivePrefetchOptimizer dataStream =
          new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
      FakeChannel dataChannel = new FakeChannel(singleRowGroupBytes);
      dataStream.onOpen(fileId, cacheManager);
      dataStream.afterRead(singleRowGroupBytes.length - 8L, 8, dataChannel);
      assertThat(dataChannel.prefetchedRanges()).containsExactly(idChunk.getByteRange());
      dataStream.read(idChunk.getStartOffset(), ByteBuffer.allocate(16), dataChannel);
      dataStream.onClose();
    }
  }

  @Test
  void onClose_unpinnedFileInfoFooterOnlyStreams_doNotCloseFooterGateForPinnedStream()
      throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    long fingerprint = singleRowGroupLayout.getSchemaFingerprint();
    accessHistory.recordDataAccess(fingerprint, ParquetGoldenFiles.ID_COLUMN);

    for (int i = 1; i <= 3; i++) {
      GcsItemId unpinnedId = unpinnedItemId("unpinned-fileinfo-" + i + ".parquet");
      GcsFileInfo fileInfo = unpinnedFileInfo(unpinnedId, singleRowGroupBytes.length);
      FakeChannel unpinnedChannel = new FakeChannel(singleRowGroupBytes);
      unpinnedChannel.setItemInfo(fileInfo.getItemInfo());
      try (SmartReadChannel smartChannel =
          openSmartChannelWithFileInfo(unpinnedChannel, unpinnedId, fileInfo)) {
        smartChannel.position(singleRowGroupBytes.length - 8L);
        smartChannel.read(ByteBuffer.allocate(8));
      }
    }

    assertThat(accessHistory.shouldSpeculateAtFooter(fingerprint)).isTrue();
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
    assertThat(channel.prefetchedRanges()).containsExactly(idChunk.getByteRange());
  }

  @Test
  void
      onClose_itemIdOnlyFooterOnlyStreamsWithResolvedGeneration_doNotCloseFooterGateForPinnedStream()
          throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    long fingerprint = singleRowGroupLayout.getSchemaFingerprint();
    accessHistory.recordDataAccess(fingerprint, ParquetGoldenFiles.ID_COLUMN);

    for (int i = 1; i <= 3; i++) {
      String objectName = "unpinned-itemid-" + i + ".parquet";
      GcsItemId openedId = unpinnedItemId(objectName);
      GcsItemId resolvedId = pinnedItemId(objectName, 100L + i);
      FakeChannel unpinnedChannel = new FakeChannel(singleRowGroupBytes);
      unpinnedChannel.setItemInfo(
          GcsItemInfo.builder()
              .setItemId(resolvedId)
              .setSize(singleRowGroupBytes.length)
              .setContentGeneration(100L + i)
              .build());
      try (SmartReadChannel smartChannel = openSmartChannelWithItemId(unpinnedChannel, openedId)) {
        smartChannel.position(singleRowGroupBytes.length - 8L);
        smartChannel.read(ByteBuffer.allocate(8));
      }
    }

    assertThat(accessHistory.shouldSpeculateAtFooter(fingerprint)).isTrue();
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
    assertThat(channel.prefetchedRanges()).containsExactly(idChunk.getByteRange());
  }

  @Test
  void onClose_unpinnedDataAndDictionaryStreams_doNotReopenClosedFooterGate() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    Range<Long> categoryDict = ParquetGoldenFiles.SINGLE_ROW_GROUP_CATEGORY_DICTIONARY_PAGE;
    int dictLen = (int) (categoryDict.upperEndpoint() - categoryDict.lowerEndpoint());
    long fingerprint = singleRowGroupLayout.getSchemaFingerprint();
    accessHistory.recordDataAccess(fingerprint, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDictionaryAccess(fingerprint, ParquetGoldenFiles.CATEGORY_COLUMN);
    closeFooterGate(fingerprint);
    assertThat(accessHistory.shouldSpeculateAtFooter(fingerprint)).isFalse();

    // Unpinned generation-less GcsFileInfo streams reading data (SURVIVED) and dictionary
    // (DICT_REJECTED).
    GcsItemId unpinnedDataFileId = unpinnedItemId("unpinned-fileinfo-survived.parquet");
    GcsFileInfo unpinnedDataFileInfo =
        unpinnedFileInfo(unpinnedDataFileId, singleRowGroupBytes.length);
    FakeChannel unpinnedDataFileChannel = new FakeChannel(singleRowGroupBytes);
    unpinnedDataFileChannel.setItemInfo(unpinnedDataFileInfo.getItemInfo());
    try (SmartReadChannel smartChannel =
        openSmartChannelWithFileInfo(
            unpinnedDataFileChannel, unpinnedDataFileId, unpinnedDataFileInfo)) {
      smartChannel.position(singleRowGroupBytes.length - 8L);
      smartChannel.read(ByteBuffer.allocate(8));
      smartChannel.position(idChunk.getDataPageOffset());
      smartChannel.read(ByteBuffer.allocate(16));
    }

    GcsItemId unpinnedDictFileId = unpinnedItemId("unpinned-fileinfo-dict.parquet");
    GcsFileInfo unpinnedDictFileInfo =
        unpinnedFileInfo(unpinnedDictFileId, singleRowGroupBytes.length);
    FakeChannel unpinnedDictFileChannel = new FakeChannel(singleRowGroupBytes);
    unpinnedDictFileChannel.setItemInfo(unpinnedDictFileInfo.getItemInfo());
    try (SmartReadChannel smartChannel =
        openSmartChannelWithFileInfo(
            unpinnedDictFileChannel, unpinnedDictFileId, unpinnedDictFileInfo)) {
      smartChannel.position(singleRowGroupBytes.length - 8L);
      smartChannel.read(ByteBuffer.allocate(8));
      smartChannel.position(categoryDict.lowerEndpoint());
      smartChannel.read(ByteBuffer.allocate(dictLen));
    }

    // Unpinned GcsItemId-only streams whose source resolves a positive generation.
    GcsItemId unpinnedDataItemId = unpinnedItemId("unpinned-itemid-survived.parquet");
    FakeChannel unpinnedDataItemChannel = new FakeChannel(singleRowGroupBytes);
    unpinnedDataItemChannel.setItemInfo(
        GcsItemInfo.builder()
            .setItemId(pinnedItemId("unpinned-itemid-survived.parquet", 201L))
            .setSize(singleRowGroupBytes.length)
            .setContentGeneration(201L)
            .build());
    try (SmartReadChannel smartChannel =
        openSmartChannelWithItemId(unpinnedDataItemChannel, unpinnedDataItemId)) {
      smartChannel.position(singleRowGroupBytes.length - 8L);
      smartChannel.read(ByteBuffer.allocate(8));
      smartChannel.position(idChunk.getDataPageOffset());
      smartChannel.read(ByteBuffer.allocate(16));
    }

    GcsItemId unpinnedDictItemId = unpinnedItemId("unpinned-itemid-dict.parquet");
    FakeChannel unpinnedDictItemChannel = new FakeChannel(singleRowGroupBytes);
    unpinnedDictItemChannel.setItemInfo(
        GcsItemInfo.builder()
            .setItemId(pinnedItemId("unpinned-itemid-dict.parquet", 202L))
            .setSize(singleRowGroupBytes.length)
            .setContentGeneration(202L)
            .build());
    try (SmartReadChannel smartChannel =
        openSmartChannelWithItemId(unpinnedDictItemChannel, unpinnedDictItemId)) {
      smartChannel.position(singleRowGroupBytes.length - 8L);
      smartChannel.read(ByteBuffer.allocate(8));
      smartChannel.position(categoryDict.lowerEndpoint());
      smartChannel.read(ByteBuffer.allocate(dictLen));
    }

    assertThat(accessHistory.shouldSpeculateAtFooter(fingerprint)).isFalse();
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
    assertThat(channel.prefetchedRanges()).isEmpty();
  }

  @Test
  void onClose_unpinnedDataStreams_doNotReopenClosedDictionaryGate() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    Range<Long> categoryDict = ParquetGoldenFiles.SINGLE_ROW_GROUP_CATEGORY_DICTIONARY_PAGE;
    int dictLen = (int) (categoryDict.upperEndpoint() - categoryDict.lowerEndpoint());
    long fingerprint = singleRowGroupLayout.getSchemaFingerprint();
    accessHistory.recordDataAccess(fingerprint, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDictionaryAccess(fingerprint, ParquetGoldenFiles.CATEGORY_COLUMN);
    accessHistory.recordFileOutcome(
        fingerprint,
        SECOND_GENERATION_ITEM_ID,
        SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);
    accessHistory.recordFileOutcome(
        fingerprint, THIRD_GENERATION_ITEM_ID, SchemaAccessHistory.FileFilterOutcome.DICT_REJECTED);
    assertThat(accessHistory.shouldSpeculateOnDictionary(fingerprint)).isFalse();

    // Unpinned generation-less GcsFileInfo stream reading data (SURVIVED).
    GcsItemId unpinnedFileId = unpinnedItemId("unpinned-fileinfo-dict-gate.parquet");
    GcsFileInfo unpinnedFileInfo = unpinnedFileInfo(unpinnedFileId, singleRowGroupBytes.length);
    FakeChannel unpinnedFileChannel = new FakeChannel(singleRowGroupBytes);
    unpinnedFileChannel.setItemInfo(unpinnedFileInfo.getItemInfo());
    try (SmartReadChannel smartChannel =
        openSmartChannelWithFileInfo(unpinnedFileChannel, unpinnedFileId, unpinnedFileInfo)) {
      smartChannel.position(singleRowGroupBytes.length - 8L);
      smartChannel.read(ByteBuffer.allocate(8));
      smartChannel.position(idChunk.getDataPageOffset());
      smartChannel.read(ByteBuffer.allocate(16));
    }

    // Unpinned GcsItemId-only stream whose source resolves a positive generation reading data.
    GcsItemId unpinnedItemId = unpinnedItemId("unpinned-itemid-dict-gate.parquet");
    FakeChannel unpinnedItemChannel = new FakeChannel(singleRowGroupBytes);
    unpinnedItemChannel.setItemInfo(
        GcsItemInfo.builder()
            .setItemId(pinnedItemId("unpinned-itemid-dict-gate.parquet", 301L))
            .setSize(singleRowGroupBytes.length)
            .setContentGeneration(301L)
            .build());
    try (SmartReadChannel smartChannel =
        openSmartChannelWithItemId(unpinnedItemChannel, unpinnedItemId)) {
      smartChannel.position(singleRowGroupBytes.length - 8L);
      smartChannel.read(ByteBuffer.allocate(8));
      smartChannel.position(idChunk.getDataPageOffset());
      smartChannel.read(ByteBuffer.allocate(16));
    }

    assertThat(accessHistory.shouldSpeculateOnDictionary(fingerprint)).isFalse();
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
    assertThat(channel.prefetchedRanges()).containsExactly(categoryDict);
    optimizer.read(categoryDict.lowerEndpoint(), ByteBuffer.allocate(dictLen), channel);
    assertThat(channel.prefetchedRanges()).containsExactly(categoryDict);
  }

  private SmartReadChannel openSmartChannelWithFileInfo(
      FakeChannel delegateChannel, GcsItemId unpinnedId, GcsFileInfo fileInfo) throws IOException {
    GcsFooterOptimizer footerOptimizer =
        new GcsFooterOptimizer(singleRowGroupFooterReadOptions(), telemetry);
    PredictivePrefetchOptimizer wiredOptimizer =
        new PredictivePrefetchOptimizer(
            bufferCache, accessHistory, MAX_MERGE_BYTES, footerOptimizer::getLocalFooterBuffer);
    return SmartReadChannel.builder()
        .setDelegate(delegateChannel)
        .setItemId(unpinnedId)
        .setFileInfo(fileInfo)
        .setCacheManager(cacheManager)
        .addOptimizer(footerOptimizer)
        .addOptimizer(wiredOptimizer)
        .build();
  }

  private SmartReadChannel openSmartChannelWithItemId(
      FakeChannel delegateChannel, GcsItemId openedId) throws IOException {
    GcsFooterOptimizer footerOptimizer =
        new GcsFooterOptimizer(singleRowGroupFooterReadOptions(), telemetry);
    PredictivePrefetchOptimizer wiredOptimizer =
        new PredictivePrefetchOptimizer(
            bufferCache, accessHistory, MAX_MERGE_BYTES, footerOptimizer::getLocalFooterBuffer);
    return SmartReadChannel.builder()
        .setDelegate(delegateChannel)
        .setItemId(openedId)
        .setCacheManager(cacheManager)
        .addOptimizer(footerOptimizer)
        .addOptimizer(wiredOptimizer)
        .build();
  }

  private GcsReadOptions singleRowGroupFooterReadOptions() {
    return GcsReadOptions.builder()
        .setFooterPrefetchEnabled(true)
        .setFooterPrefetchSizeSmallFile(
            Math.toIntExact(
                singleRowGroupBytes.length - singleRowGroupLayout.getFooterStartOffset()))
        .build();
  }

  private static GcsItemId unpinnedItemId(String objectName) {
    return GcsItemId.builder().setBucketName("bucket").setObjectName(objectName).build();
  }

  private static GcsItemId pinnedItemId(String objectName, long generation) {
    return GcsItemId.builder()
        .setBucketName("bucket")
        .setObjectName(objectName)
        .setContentGeneration(generation)
        .build();
  }

  private static GcsFileInfo unpinnedFileInfo(GcsItemId unpinnedId, long size) {
    return GcsFileInfo.builder()
        .setItemInfo(GcsItemInfo.builder().setItemId(unpinnedId).setSize(size).build())
        .setUri(URI.create("gs://bucket/" + unpinnedId.getObjectName().orElseThrow()))
        .setAttributes(ImmutableMap.of())
        .build();
  }

  @Test
  void readVectored_filteredMultiRowGroup_prefetchesNextRowGroupOnceTheReadFinishes()
      throws Exception {
    FakeChannel multiChannel = openFilteredMultiRowGroupFile();
    multiChannel.holdPrefetches();
    readDictionaries(multiChannel, 0, 1);
    GcsObjectRange firstRead = rangeOf(multiRowGroupChunk(0, ParquetGoldenFiles.ID_COLUMN));
    Range<Long> nextChunk = multiRowGroupChunk(1, ParquetGoldenFiles.ID_COLUMN);

    assertThat(
            optimizer.readVectored(ImmutableList.of(firstRead), ByteBuffer::allocate, multiChannel))
        .isEmpty();
    assertThat(multiChannel.prefetchedRanges()).doesNotContain(nextChunk);
    multiChannel.completeHeldPrefetch(multiRowGroupChunk(0, ParquetGoldenFiles.ID_COLUMN));

    assertThat(multiChannel.prefetchedRanges()).contains(nextChunk);
    multiChannel.completeHeldPrefetch(nextChunk);
    GcsObjectRange secondRead = rangeOf(nextChunk);
    assertThat(
            optimizer.readVectored(
                ImmutableList.of(secondRead), ByteBuffer::allocate, multiChannel))
        .isEmpty();
    assertThat(toBytes(secondRead.getByteBufferFuture().get(5, TimeUnit.SECONDS)))
        .isEqualTo(slice(multiChannel.content, secondRead.getOffset(), secondRead.getLength()));
  }

  @Test
  void readVectored_foregroundReadFails_doesNotPrefetchNextRowGroup() throws IOException {
    FakeChannel multiChannel = openFilteredMultiRowGroupFile();
    readDictionaries(multiChannel, 0, 1);
    GcsObjectRange uncachedRead = rangeOf(multiRowGroupChunk(0, ParquetGoldenFiles.VALUE_COLUMN));

    assertThat(
            optimizer.readVectored(
                ImmutableList.of(uncachedRead), ByteBuffer::allocate, multiChannel))
        .containsExactly(uncachedRead);
    uncachedRead.getByteBufferFuture().completeExceptionally(new IOException("read failed"));

    assertThat(multiChannel.prefetchedRanges())
        .doesNotContain(multiRowGroupChunk(1, ParquetGoldenFiles.ID_COLUMN));
  }

  @Test
  void readVectored_streamClosesBeforeTheReadFinishes_doesNotPrefetchNextRowGroup()
      throws IOException {
    FakeChannel multiChannel = openFilteredMultiRowGroupFile();
    readDictionaries(multiChannel, 0, 1);
    GcsObjectRange uncachedRead = rangeOf(multiRowGroupChunk(0, ParquetGoldenFiles.VALUE_COLUMN));
    List<GcsObjectRange> unserved =
        optimizer.readVectored(ImmutableList.of(uncachedRead), ByteBuffer::allocate, multiChannel);

    optimizer.onClose();
    multiChannel.readVectored(unserved, ByteBuffer::allocate);

    assertThat(multiChannel.prefetchedRanges())
        .doesNotContain(multiRowGroupChunk(1, ParquetGoldenFiles.ID_COLUMN));
  }

  @Test
  void afterRead_filterRejectedPrefetchedRowGroup_dropsItsBytesAndPrefetchesNext()
      throws IOException {
    FakeChannel multiChannel = openFilteredMultiRowGroupFile();
    readDictionaries(multiChannel, 0, 1, 2);
    Range<Long> rejectedChunk = multiRowGroupChunk(0, ParquetGoldenFiles.ID_COLUMN);
    assertThat(multiChannel.prefetchedRanges()).contains(rejectedChunk);

    optimizer.afterRead(
        multiRowGroupChunk(1, ParquetGoldenFiles.ID_COLUMN).lowerEndpoint(), 16, multiChannel);

    assertThat(multiChannel.prefetchedRanges())
        .contains(multiRowGroupChunk(2, ParquetGoldenFiles.ID_COLUMN));
    assertThat(optimizer.read(rejectedChunk.lowerEndpoint(), ByteBuffer.allocate(16), multiChannel))
        .isEqualTo(0);
    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  void readVectored_readerReachedNextRowGroupBeforeTheReadFinishes_doesNotPrefetchIt(
      int reachedRowGroup) throws IOException {
    FakeChannel multiChannel = openFilteredMultiRowGroupFile();
    readDictionaries(multiChannel, 0, 1);
    List<GcsObjectRange> unserved = readUncachedChunkOfFirstRowGroup(multiChannel);

    readDataOf(multiChannel, reachedRowGroup);
    multiChannel.readVectored(unserved, ByteBuffer::allocate);

    assertThat(multiChannel.prefetchedRanges())
        .doesNotContain(multiRowGroupChunk(1, ParquetGoldenFiles.ID_COLUMN));
  }

  @Test
  void readVectored_readerPassesNextRowGroupWhileItIsScheduled_dropsItsRanges() throws IOException {
    FakeChannel multiChannel = openFilteredMultiRowGroupFile();
    readDictionaries(multiChannel, 0, 1);
    List<GcsObjectRange> unserved = readUncachedChunkOfFirstRowGroup(multiChannel);
    Range<Long> passedChunk = multiRowGroupChunk(1, ParquetGoldenFiles.ID_COLUMN);
    multiChannel.holdPrefetches();
    multiChannel.onNextPrefetch(() -> readDataOf(multiChannel, 2));

    multiChannel.readVectored(unserved, ByteBuffer::allocate);

    assertThat(multiChannel.prefetchedRanges()).contains(passedChunk);
    assertThat(multiChannel.isHeld(passedChunk)).isFalse();
    assertReadIsUncachedButNotAMiss(multiChannel, passedChunk);
  }

  @Test
  void readVectored_readerPassesNextRowGroupJustBeforeItIsScheduled_dropsIt() throws Exception {
    AtomicReference<Runnable> onCoverageCheck = new AtomicReference<>(() -> {});
    optimizer =
        new PredictivePrefetchOptimizer(
            cacheRunningOnCoverageCheck(onCoverageCheck), accessHistory, MAX_MERGE_BYTES);
    FakeChannel multiChannel = openFilteredMultiRowGroupFile();
    readDictionaries(multiChannel, 0, 1);
    List<GcsObjectRange> unserved = readUncachedChunkOfFirstRowGroup(multiChannel);
    Range<Long> passedChunk = multiRowGroupChunk(1, ParquetGoldenFiles.ID_COLUMN);
    CountDownLatch scheduling = new CountDownLatch(1);
    CountDownLatch readerPassed = new CountDownLatch(1);
    multiChannel.holdPrefetches();
    onCoverageCheck.set(
        () -> {
          scheduling.countDown();
          boolean unused = Uninterruptibles.awaitUninterruptibly(readerPassed, 5, TimeUnit.SECONDS);
        });
    ExecutorService readPool = Executors.newSingleThreadExecutor();
    try {
      Future<?> foregroundRead =
          readPool.submit(
              () -> {
                multiChannel.readVectored(unserved, ByteBuffer::allocate);
                return null;
              });
      assertThat(scheduling.await(5, TimeUnit.SECONDS)).isTrue();

      readDataOf(multiChannel, 2);
      readerPassed.countDown();
      foregroundRead.get(5, TimeUnit.SECONDS);
    } finally {
      readPool.shutdownNow();
    }

    assertThat(multiChannel.prefetchedRanges()).contains(passedChunk);
    assertThat(multiChannel.isHeld(passedChunk)).isFalse();
    assertReadIsUncachedButNotAMiss(multiChannel, passedChunk);
  }

  @Test
  void afterRead_readerSkipsRowGroupAfterTouchingEarlierOne_dropsMiddleDictionaryPage()
      throws IOException {
    FakeChannel multiChannel = openFilteredMultiRowGroupFile();
    Range<Long> skippedPage = dictionaryPageOf(multiChannel, 1);
    optimizer.afterRead(multiChannel.content.length - 8L, 8, multiChannel);
    assertThat(multiChannel.prefetchedRanges()).contains(skippedPage);
    readDataOf(multiChannel, 0);

    readDataOf(multiChannel, 2);

    assertReadIsUncachedButNotAMiss(multiChannel, skippedPage);
  }

  @Test
  void readVectored_twoSplitsSharingGeneration_laterSplitKeepsEarlierSplitDictionaryPages()
      throws Exception {
    byte[] multiBytes = ParquetGoldenFiles.read(ParquetGoldenFiles.MULTI_ROW_GROUP);
    long fingerprint = parseLayout(multiBytes).getSchemaFingerprint();
    accessHistory.recordDataAccess(fingerprint, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDictionaryAccess(fingerprint, ParquetGoldenFiles.CATEGORY_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, multiBytes);
    GcsItemInfo generationInfo =
        GcsItemInfo.builder().setItemId(GENERATION_ITEM_ID).setSize(multiBytes.length).build();
    FakeChannel earlierChannel = new FakeChannel(multiBytes);
    earlierChannel.setItemInfo(generationInfo);
    FakeChannel laterChannel = new FakeChannel(multiBytes);
    laterChannel.setItemInfo(generationInfo);
    PredictivePrefetchOptimizer earlierOptimizer =
        new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
    PredictivePrefetchOptimizer laterOptimizer =
        new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
    earlierOptimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    laterOptimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    try {
      // Later split reads footer first and owns the dictionary pages of every row group.
      laterOptimizer.afterRead(multiBytes.length - 8L, 8, laterChannel);
      earlierOptimizer.afterRead(multiBytes.length - 8L, 8, earlierChannel);
      Range<Long> middleDict = dictionaryPageOf(laterChannel, 1);
      Range<Long> laterDict = dictionaryPageOf(laterChannel, 2);
      laterOptimizer.afterRead(
          middleDict.lowerEndpoint(), rangeOf(middleDict).getLength(), laterChannel);
      laterOptimizer.afterRead(
          laterDict.lowerEndpoint(), rangeOf(laterDict).getLength(), laterChannel);
      GcsObjectRange laterData = rangeOf(multiRowGroupChunk(2, ParquetGoldenFiles.ID_COLUMN));

      List<GcsObjectRange> unused =
          laterOptimizer.readVectored(
              ImmutableList.of(laterData), ByteBuffer::allocate, laterChannel);

      // Middle row group (inside later split's range) is evicted, while row group 0 stays cached.
      assertThat(
              bufferCache.isCovered(
                  GENERATION_ITEM_ID, middleDict.lowerEndpoint(), rangeOf(middleDict).getLength()))
          .isFalse();
      GcsObjectRange earlierDict = rangeOf(dictionaryPageOf(earlierChannel, 0));
      assertThat(
              earlierOptimizer.readVectored(
                  ImmutableList.of(earlierDict), ByteBuffer::allocate, earlierChannel))
          .isEmpty();
      assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
    } finally {
      earlierOptimizer.onClose();
      laterOptimizer.onClose();
    }
  }

  @Test
  void readVectored_cacheIsFull_nextRowGroupIsNotExpectedInCache() throws IOException {
    FakeChannel multiChannel = openFilteredMultiRowGroupFile();
    readDictionaries(multiChannel, 0, 1);
    List<GcsObjectRange> unserved = readUncachedChunkOfFirstRowGroup(multiChannel);
    PrefetchBufferCache.RegisteredStream otherStream =
        bufferCache.registerStream(SECOND_GENERATION_ITEM_ID);
    int offset = 0;
    for (int length = (int) CACHE_CAPACITY_BYTES; length > 0; length /= 2) {
      while (otherStream.registerRange(offset, length, new CompletableFuture<>(), () -> {})) {
        offset += length;
      }
    }

    multiChannel.readVectored(unserved, ByteBuffer::allocate);

    Range<Long> refusedChunk = multiRowGroupChunk(1, ParquetGoldenFiles.ID_COLUMN);
    assertThat(multiChannel.prefetchedRanges()).doesNotContain(refusedChunk);
    assertReadIsUncachedButNotAMiss(multiChannel, refusedChunk);
  }

  @Test
  void readVectored_rowGroupScheduledAndPassedInOneCall_isNotExpectedInCache() throws IOException {
    FakeChannel multiChannel = openFilteredMultiRowGroupFile();
    Range<Long> dictionaryPage = dictionaryPageOf(multiChannel, 0);
    Range<Long> passedChunk = multiRowGroupChunk(0, ParquetGoldenFiles.ID_COLUMN);

    List<GcsObjectRange> unused =
        optimizer.readVectored(
            ImmutableList.of(
                rangeOf(dictionaryPage),
                rangeOf(multiRowGroupChunk(2, ParquetGoldenFiles.ID_COLUMN))),
            ByteBuffer::allocate,
            multiChannel);

    assertThat(multiChannel.prefetchedRanges()).doesNotContain(passedChunk);
    assertReadIsUncachedButNotAMiss(multiChannel, passedChunk);
  }

  @Test
  void readVectored_allRangesAlreadyCached_schedulesNextRowGroupInlineAndExpectsIt()
      throws IOException {
    FakeChannel multiChannel = openFilteredMultiRowGroupFile();
    readDictionaries(multiChannel, 0, 1);
    GcsObjectRange firstRead = rangeOf(multiRowGroupChunk(0, ParquetGoldenFiles.ID_COLUMN));
    Range<Long> nextChunk = multiRowGroupChunk(1, ParquetGoldenFiles.ID_COLUMN);

    assertThat(
            optimizer.readVectored(ImmutableList.of(firstRead), ByteBuffer::allocate, multiChannel))
        .isEmpty();
    assertThat(multiChannel.prefetchedRanges()).contains(nextChunk);
    bufferCache.invalidateAll();
    GcsObjectRange secondRead = rangeOf(nextChunk);

    assertThat(
            optimizer.readVectored(
                ImmutableList.of(secondRead), ByteBuffer::allocate, multiChannel))
        .containsExactly(secondRead);
    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(1L);
  }

  @Test
  void readVectored_multipleForegroundRanges_waitsForLastRangeToFinish() throws IOException {
    FakeChannel multiChannel = openFilteredMultiRowGroupFile();
    readDictionaries(multiChannel, 0, 1);
    GcsObjectRange first = rangeOf(multiRowGroupChunk(0, ParquetGoldenFiles.VALUE_COLUMN));
    GcsObjectRange second = rangeOf(multiRowGroupChunk(0, ParquetGoldenFiles.CATEGORY_COLUMN));
    Range<Long> nextChunk = multiRowGroupChunk(1, ParquetGoldenFiles.ID_COLUMN);
    List<GcsObjectRange> unserved =
        optimizer.readVectored(ImmutableList.of(first, second), ByteBuffer::allocate, multiChannel);
    assertThat(unserved).containsExactly(first, second);

    multiChannel.readVectored(ImmutableList.of(first), ByteBuffer::allocate);
    assertThat(multiChannel.prefetchedRanges().stream().anyMatch(r -> r.encloses(nextChunk)))
        .isFalse();

    multiChannel.readVectored(ImmutableList.of(second), ByteBuffer::allocate);
    assertThat(multiChannel.prefetchedRanges().stream().anyMatch(r -> r.encloses(nextChunk)))
        .isTrue();
  }

  @Test
  void readVectored_oneOfMultipleForegroundRangesFails_doesNotPrefetchNextRowGroup()
      throws IOException {
    FakeChannel multiChannel = openFilteredMultiRowGroupFile();
    readDictionaries(multiChannel, 0, 1);
    GcsObjectRange first = rangeOf(multiRowGroupChunk(0, ParquetGoldenFiles.VALUE_COLUMN));
    GcsObjectRange second = rangeOf(multiRowGroupChunk(0, ParquetGoldenFiles.CATEGORY_COLUMN));
    List<GcsObjectRange> unserved =
        optimizer.readVectored(ImmutableList.of(first, second), ByteBuffer::allocate, multiChannel);
    assertThat(unserved).containsExactly(first, second);

    multiChannel.readVectored(ImmutableList.of(first), ByteBuffer::allocate);
    second.getByteBufferFuture().completeExceptionally(new IOException("read failed"));

    Range<Long> nextChunk = multiRowGroupChunk(1, ParquetGoldenFiles.ID_COLUMN);
    assertThat(
            multiChannel.prefetchedRanges().stream()
                .anyMatch(r -> r.isConnected(nextChunk) && !r.intersection(nextChunk).isEmpty()))
        .isFalse();
  }

  @Test
  void readVectored_tightCacheCapacity_prefetchesNextRowGroupInFreedRoom() throws IOException {
    byte[] multiBytes = ParquetGoldenFiles.read(ParquetGoldenFiles.MULTI_ROW_GROUP);
    FakeChannel sizedChannel = new FakeChannel(multiBytes);
    int rowGroupCount = parseLayout(multiBytes).getRowGroups().size();
    Range<Long> firstChunk = multiRowGroupChunk(0, ParquetGoldenFiles.ID_COLUMN);
    Range<Long> nextChunk = multiRowGroupChunk(1, ParquetGoldenFiles.ID_COLUMN);
    long reservedDictBytes = 0;
    for (int i = 1; i < rowGroupCount; i++) {
      reservedDictBytes += rangeOf(dictionaryPageOf(sizedChannel, i)).getLength();
    }
    long tightCapacity =
        reservedDictBytes
            + Math.max(
                firstChunk.upperEndpoint() - firstChunk.lowerEndpoint(),
                nextChunk.upperEndpoint() - nextChunk.lowerEndpoint());
    bufferCache = new PrefetchBufferCache(tightCapacity, 60, telemetry);
    optimizer = new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
    FakeChannel multiChannel = openFilteredMultiRowGroupFile();
    multiChannel.holdPrefetches();
    readDictionaries(multiChannel, 0, 1);
    assertThat(multiChannel.prefetchedRanges()).contains(firstChunk);
    GcsObjectRange firstRead = rangeOf(firstChunk);

    assertThat(
            optimizer.readVectored(ImmutableList.of(firstRead), ByteBuffer::allocate, multiChannel))
        .isEmpty();
    multiChannel.completeHeldPrefetch(firstChunk);

    assertThat(multiChannel.prefetchedRanges()).contains(nextChunk);
  }

  @Test
  void readVectored_readerReachesNextRowGroupWhileQueued_doesNotExpectItInCache()
      throws IOException {
    FakeChannel multiChannel = openFilteredMultiRowGroupFile();
    readDictionaries(multiChannel, 0, 1);
    List<GcsObjectRange> unserved = readUncachedChunkOfFirstRowGroup(multiChannel);
    Range<Long> nextChunk = multiRowGroupChunk(1, ParquetGoldenFiles.ID_COLUMN);
    multiChannel.holdPrefetches();
    multiChannel.onNextPrefetch(() -> readDataOf(multiChannel, 1));

    multiChannel.readVectored(unserved, ByteBuffer::allocate);
    bufferCache.invalidateAll();

    assertReadIsUncachedButNotAMiss(multiChannel, nextChunk);
  }

  @Test
  void readVectored_deferredPrefetchThrowsError_leavesForegroundReadIntactAndDropsRange()
      throws Exception {
    FakeChannel multiChannel = openFilteredMultiRowGroupFile();
    readDictionaries(multiChannel, 0, 1);
    List<GcsObjectRange> unserved = readUncachedChunkOfFirstRowGroup(multiChannel);
    Range<Long> nextChunk = multiRowGroupChunk(1, ParquetGoldenFiles.ID_COLUMN);
    multiChannel.holdPrefetches();
    multiChannel.onNextPrefetch(
        () -> {
          throw new AssertionError("boom");
        });

    multiChannel.readVectored(unserved, ByteBuffer::allocate);

    assertThat(unserved.get(0).getByteBufferFuture().get(5, TimeUnit.SECONDS).remaining())
        .isEqualTo(unserved.get(0).getLength());
    assertReadIsUncachedButNotAMiss(multiChannel, nextChunk);
  }

  @Test
  void readVectored_passedAndClosedWhileScheduleInProgress_skipsPostCloseEviction()
      throws IOException {
    byte[] multiBytes = ParquetGoldenFiles.read(ParquetGoldenFiles.MULTI_ROW_GROUP);
    long fingerprint = parseLayout(multiBytes).getSchemaFingerprint();
    accessHistory.recordDataAccess(fingerprint, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDictionaryAccess(fingerprint, ParquetGoldenFiles.CATEGORY_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, multiBytes);
    GcsItemInfo generationInfo =
        GcsItemInfo.builder().setItemId(GENERATION_ITEM_ID).setSize(multiBytes.length).build();
    AtomicReference<Runnable> onCoverageCheck = new AtomicReference<>(() -> {});
    try (PrefetchBufferCache.RegisteredStream sibling =
        bufferCache.registerStream(GENERATION_ITEM_ID)) {
      Range<Long> siblingChunk = multiRowGroupChunk(1, ParquetGoldenFiles.VALUE_COLUMN);
      int siblingLength = (int) (siblingChunk.upperEndpoint() - siblingChunk.lowerEndpoint());
      sibling.registerRange(
          siblingChunk.lowerEndpoint(),
          siblingLength,
          CompletableFuture.completedFuture(ByteBuffer.allocate(siblingLength)),
          () -> {});
      optimizer =
          new PredictivePrefetchOptimizer(
              cacheRunningOnCoverageCheck(onCoverageCheck), accessHistory, MAX_MERGE_BYTES);
      FakeChannel multiChannel = new FakeChannel(multiBytes);
      multiChannel.setItemInfo(generationInfo);
      optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
      readDictionaries(multiChannel, 0, 1);
      List<GcsObjectRange> unserved = readUncachedChunkOfFirstRowGroup(multiChannel);
      Range<Long> nextChunk = multiRowGroupChunk(1, ParquetGoldenFiles.ID_COLUMN);
      AtomicBoolean advanced = new AtomicBoolean();
      onCoverageCheck.set(
          () -> {
            if (advanced.compareAndSet(false, true)) {
              readDataOf(multiChannel, 2);
            }
          });
      multiChannel.onNextPrefetch(optimizer::onClose);

      multiChannel.readVectored(unserved, ByteBuffer::allocate);

      assertThat(
              bufferCache.isCovered(
                  GENERATION_ITEM_ID,
                  nextChunk.lowerEndpoint(),
                  (int) (nextChunk.upperEndpoint() - nextChunk.lowerEndpoint())))
          .isTrue();
      assertThat(
              bufferCache.isCovered(
                  GENERATION_ITEM_ID, siblingChunk.lowerEndpoint(), siblingLength))
          .isTrue();
    }
  }

  /** Returns a cache whose streams run {@code action} on each check for a cached range. */
  private PrefetchBufferCache cacheRunningOnCoverageCheck(AtomicReference<Runnable> action) {
    PrefetchBufferCache cache = spy(bufferCache);
    doAnswer(
            registration ->
                wrapWithCoverageCheck(
                    (PrefetchBufferCache.RegisteredStream) registration.callRealMethod(), action))
        .when(cache)
        .registerPrivateStream();
    doAnswer(
            registration ->
                wrapWithCoverageCheck(
                    (PrefetchBufferCache.RegisteredStream) registration.callRealMethod(), action))
        .when(cache)
        .registerStream(any());
    return cache;
  }

  private static PrefetchBufferCache.RegisteredStream wrapWithCoverageCheck(
      PrefetchBufferCache.RegisteredStream realStream, AtomicReference<Runnable> action) {
    PrefetchBufferCache.RegisteredStream stream = spy(realStream);
    doAnswer(
            check -> {
              action.get().run();
              return check.callRealMethod();
            })
        .when(stream)
        .isCovered(anyLong(), anyInt());
    return stream;
  }

  private List<GcsObjectRange> readUncachedChunkOfFirstRowGroup(FakeChannel multiChannel)
      throws IOException {
    GcsObjectRange uncachedRead = rangeOf(multiRowGroupChunk(0, ParquetGoldenFiles.VALUE_COLUMN));
    List<GcsObjectRange> unserved =
        optimizer.readVectored(ImmutableList.of(uncachedRead), ByteBuffer::allocate, multiChannel);
    assertThat(unserved).containsExactly(uncachedRead);
    return unserved;
  }

  private void readDataOf(FakeChannel multiChannel, int rowGroupIndex) {
    long dataStart =
        parseLayout(multiChannel.content)
            .getRowGroups()
            .get(rowGroupIndex)
            .getColumnChunk(ParquetGoldenFiles.ID_COLUMN)
            .orElseThrow()
            .getDataPageOffset();
    optimizer.afterRead(dataStart, 16, multiChannel);
  }

  private void assertReadIsUncachedButNotAMiss(FakeChannel multiChannel, Range<Long> chunk) {
    assertThat(optimizer.read(chunk.lowerEndpoint(), ByteBuffer.allocate(16), multiChannel))
        .isEqualTo(0);
    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
  }

  /**
   * Opens the multi-row-group file with {@code id} learned as data and {@code category} as filter.
   */
  private FakeChannel openFilteredMultiRowGroupFile() throws IOException {
    byte[] multiBytes = ParquetGoldenFiles.read(ParquetGoldenFiles.MULTI_ROW_GROUP);
    long fingerprint = parseLayout(multiBytes).getSchemaFingerprint();
    accessHistory.recordDataAccess(fingerprint, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDictionaryAccess(fingerprint, ParquetGoldenFiles.CATEGORY_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, multiBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    return new FakeChannel(multiBytes);
  }

  private void readDictionaries(FakeChannel multiChannel, int... rowGroupIndices) {
    for (int rowGroupIndex : rowGroupIndices) {
      Range<Long> dictionaryPage = dictionaryPageOf(multiChannel, rowGroupIndex);
      optimizer.afterRead(
          dictionaryPage.lowerEndpoint(), rangeOf(dictionaryPage).getLength(), multiChannel);
    }
  }

  private static Range<Long> dictionaryPageOf(FakeChannel multiChannel, int rowGroupIndex) {
    return parseLayout(multiChannel.content)
        .getRowGroups()
        .get(rowGroupIndex)
        .getColumnChunk(ParquetGoldenFiles.CATEGORY_COLUMN)
        .orElseThrow()
        .getDictionaryPageRange()
        .orElseThrow();
  }

  private static Range<Long> multiRowGroupChunk(int rowGroupIndex, String columnPath)
      throws IOException {
    return parseLayout(ParquetGoldenFiles.read(ParquetGoldenFiles.MULTI_ROW_GROUP))
        .getRowGroups()
        .get(rowGroupIndex)
        .getColumnChunk(columnPath)
        .orElseThrow()
        .getByteRange();
  }

  private Range<Long> learnCategoryAsDictionaryAndDataColumn() {
    long fingerprint = singleRowGroupLayout.getSchemaFingerprint();
    accessHistory.recordDataAccess(fingerprint, ParquetGoldenFiles.CATEGORY_COLUMN);
    accessHistory.recordDictionaryAccess(fingerprint, ParquetGoldenFiles.CATEGORY_COLUMN);
    return columnChunk(singleRowGroupLayout, ParquetGoldenFiles.CATEGORY_COLUMN).getByteRange();
  }

  private void readFooterOnMainStream() throws IOException {
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
  }

  /** Returns the range of the chunk that the dictionary read scheduled and that then failed. */
  private Range<Long> readCachedDictionaryThenFailItsChunk() throws IOException {
    Range<Long> chunkRange = learnCategoryAsDictionaryAndDataColumn();
    Range<Long> categoryDict = ParquetGoldenFiles.SINGLE_ROW_GROUP_CATEGORY_DICTIONARY_PAGE;
    int dictLength = (int) (categoryDict.upperEndpoint() - categoryDict.lowerEndpoint());
    readFooterOnMainStream();
    channel.holdPrefetches();
    int served =
        optimizer.read(categoryDict.lowerEndpoint(), ByteBuffer.allocate(dictLength), channel);
    assertThat(served).isEqualTo(dictLength);
    assertThat(channel.isHeld(chunkRange)).isTrue();
    channel.failHeldPrefetches(new IOException("prefetch failed"));
    return chunkRange;
  }

  private void failTracking() {
    IllegalStateException failure = new IllegalStateException("tracking failed");
    doThrow(failure).when(accessHistory).getDictionaryColumns(anyLong());
    doThrow(failure).when(accessHistory).recordDataAccess(anyLong(), anyString());
  }

  private void waitForPrefetchOf(Range<Long> range) throws InterruptedException {
    long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (!channel.isHeld(range) && System.nanoTime() < deadlineNanos) {
      Thread.sleep(5);
    }
    assertThat(channel.isHeld(range)).isTrue();
  }

  private void closeFooterGate(long fingerprint) {
    for (GcsItemId rejectedItemId :
        ImmutableList.of(SECOND_GENERATION_ITEM_ID, THIRD_GENERATION_ITEM_ID)) {
      accessHistory.recordFileOutcome(
          fingerprint, rejectedItemId, SchemaAccessHistory.FileFilterOutcome.FOOTER_REJECTED);
    }
  }

  private void openOnGeneration(
      PredictivePrefetchOptimizer generationOptimizer,
      FakeChannel generationChannel,
      long generation,
      byte[] bytes)
      throws IOException {
    GcsItemId generationId =
        GcsItemId.builder()
            .setBucketName("bucket")
            .setObjectName("data.parquet")
            .setContentGeneration(generation)
            .build();
    cacheFooter(generationId, bytes);
    generationChannel.setItemInfo(
        GcsItemInfo.builder().setItemId(generationId).setSize(bytes.length).build());
    generationOptimizer.onOpen(ITEM_ID, cacheManager);
  }

  private PrefetchScheduler newPreloader() {
    return new PrefetchScheduler(
        bufferCache.registerStream(GENERATION_ITEM_ID),
        bufferCache.getMaxSizeBytes(),
        MAX_MERGE_BYTES);
  }

  private void prefetchIdChunkOnFooterRead() throws IOException {
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    cacheFooter(GENERATION_ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(GENERATION_ITEM_ID, cacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
  }

  private void cacheFooter(GcsItemId id, byte[] bytes) throws IOException {
    cacheManager.getFooter(id, ignored -> ByteBuffer.wrap(bytes));
  }

  private static ParquetFileLayout parseLayout(byte[] bytes) {
    return ParquetFooterParser.parse(ByteBuffer.wrap(bytes), bytes.length).orElseThrow();
  }

  private static ParquetColumnChunk columnChunk(ParquetFileLayout layout, String columnPath) {
    return layout.getRowGroups().get(0).getColumnChunk(columnPath).orElseThrow();
  }

  private static GcsObjectRange range(long offset, int length) {
    return GcsObjectRange.builder()
        .setOffset(offset)
        .setLength(length)
        .setByteBufferFuture(new CompletableFuture<>())
        .build();
  }

  private static GcsObjectRange rangeOf(Range<Long> byteRange) {
    return range(
        byteRange.lowerEndpoint(), (int) (byteRange.upperEndpoint() - byteRange.lowerEndpoint()));
  }

  private static byte[] slice(byte[] source, long offset, int length) {
    return Arrays.copyOfRange(source, (int) offset, (int) offset + length);
  }

  private static byte[] toBytes(ByteBuffer buffer) {
    ByteBuffer duplicate = buffer.duplicate();
    byte[] bytes = new byte[duplicate.remaining()];
    duplicate.get(bytes);
    return bytes;
  }

  private static final class FakeChannel implements VectoredSeekableByteChannel {

    private final byte[] content;
    private final List<Range<Long>> prefetchedRanges =
        Collections.synchronizedList(new ArrayList<>());
    private final List<GcsObjectRange> heldPrefetches =
        Collections.synchronizedList(new ArrayList<>());
    private boolean holdPrefetches;
    private boolean failOnSizeCall;
    @Nullable private IOException readVectoredFailure;
    @Nullable private Runnable onNextPrefetch;
    @Nullable private GcsItemInfo itemInfo;
    private long position;
    private boolean open = true;

    private FakeChannel(byte[] content) {
      this.content = content;
      this.itemInfo = GcsItemInfo.builder().setItemId(ITEM_ID).setSize(content.length).build();
    }

    void holdPrefetches() {
      this.holdPrefetches = true;
    }

    /** Runs {@code action} once, right after the next prefetch is submitted. */
    void onNextPrefetch(Runnable action) {
      this.onNextPrefetch = action;
    }

    void failOnSizeCall() {
      this.failOnSizeCall = true;
    }

    void failReadVectoredWith(IOException failure) {
      this.readVectoredFailure = failure;
    }

    void setItemInfo(@Nullable GcsItemInfo itemInfo) {
      this.itemInfo = itemInfo;
    }

    List<Range<Long>> prefetchedRanges() {
      synchronized (prefetchedRanges) {
        return ImmutableList.copyOf(prefetchedRanges);
      }
    }

    List<GcsObjectRange> heldPrefetches() {
      synchronized (heldPrefetches) {
        return ImmutableList.copyOf(heldPrefetches);
      }
    }

    void completeHeldPrefetches() {
      List<GcsObjectRange> snapshot;
      synchronized (heldPrefetches) {
        snapshot = new ArrayList<>(heldPrefetches);
      }
      for (GcsObjectRange range : snapshot) {
        if (!range.getByteBufferFuture().isDone()) {
          completeRange(range, ByteBuffer::allocate);
        }
      }
    }

    void completeHeldPrefetch(Range<Long> byteRange) {
      for (GcsObjectRange range : heldPrefetches()) {
        if (range.getOffset() == byteRange.lowerEndpoint()
            && range.getOffset() + range.getLength() == byteRange.upperEndpoint()) {
          completeRange(range, ByteBuffer::allocate);
        }
      }
    }

    /** Returns whether a prefetch of exactly {@code byteRange} was scheduled and is not done. */
    boolean isHeld(Range<Long> byteRange) {
      return heldPrefetches().stream()
          .anyMatch(
              range ->
                  range.getOffset() == byteRange.lowerEndpoint()
                      && range.getOffset() + range.getLength() == byteRange.upperEndpoint()
                      && !range.getByteBufferFuture().isDone());
    }

    void failHeldPrefetches(Throwable failure) {
      List<GcsObjectRange> snapshot;
      synchronized (heldPrefetches) {
        snapshot = new ArrayList<>(heldPrefetches);
      }
      for (GcsObjectRange range : snapshot) {
        range.getByteBufferFuture().completeExceptionally(failure);
      }
    }

    @Override
    public void prefetchVectored(List<GcsObjectRange> ranges, IntFunction<ByteBuffer> allocate) {
      for (GcsObjectRange range : ranges) {
        prefetchedRanges.add(
            Range.closedOpen(range.getOffset(), range.getOffset() + range.getLength()));
        if (holdPrefetches) {
          heldPrefetches.add(range);
        } else {
          completeRange(range, allocate);
        }
      }
      if (onNextPrefetch != null) {
        Runnable action = onNextPrefetch;
        onNextPrefetch = null;
        action.run();
      }
    }

    @Override
    public void readVectored(List<GcsObjectRange> ranges, IntFunction<ByteBuffer> allocate)
        throws IOException {
      if (readVectoredFailure != null) {
        throw readVectoredFailure;
      }
      for (GcsObjectRange range : ranges) {
        completeRange(range, allocate);
      }
    }

    private void completeRange(GcsObjectRange range, IntFunction<ByteBuffer> allocate) {
      ByteBuffer buffer = allocate.apply(range.getLength());
      buffer.put(content, (int) range.getOffset(), range.getLength());
      buffer.flip();
      range.getByteBufferFuture().complete(buffer);
    }

    @Override
    public int read(ByteBuffer dst) {
      if (position >= content.length) {
        return -1;
      }
      int length = (int) Math.min(dst.remaining(), content.length - position);
      dst.put(content, (int) position, length);
      position += length;
      return length;
    }

    @Override
    public int write(ByteBuffer src) {
      throw new UnsupportedOperationException();
    }

    @Override
    public long position() {
      return position;
    }

    @Override
    public VectoredSeekableByteChannel position(long newPosition) {
      this.position = newPosition;
      return this;
    }

    @Override
    public long size() throws IOException {
      if (failOnSizeCall) {
        throw new IOException("size() should not be called");
      }
      return content.length;
    }

    @Override
    public VectoredSeekableByteChannel truncate(long size) {
      throw new UnsupportedOperationException();
    }

    @Override
    @Nullable
    public GcsItemInfo getItemInfo() {
      return itemInfo;
    }

    @Override
    public boolean isOpen() {
      return open;
    }

    @Override
    public void close() {
      open = false;
    }
  }
}
