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
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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
    cacheFooter(ITEM_ID, singleRowGroupBytes);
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
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    channel.failOnSizeCall();
    channel.setItemInfo(null);
    optimizer.onOpen(ITEM_ID, cacheManager);

    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
    channel.setItemInfo(GcsItemInfo.builder().setItemId(ITEM_ID).build());
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
    assertThat(channel.prefetchedRanges()).isEmpty();

    channel.setItemInfo(
        GcsItemInfo.builder().setItemId(ITEM_ID).setSize(singleRowGroupBytes.length).build());
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    assertThat(channel.prefetchedRanges()).containsExactly(idChunk.getByteRange());
  }

  @Test
  void afterRead_fileSizeSmallerThanCachedFooter_skipsPrefetchWithoutThrowing() throws IOException {
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    channel.setItemInfo(GcsItemInfo.builder().setItemId(ITEM_ID).setSize(0L).build());
    optimizer.onOpen(ITEM_ID, cacheManager);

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
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(ITEM_ID, cacheManager);

    // Cold file: footer read triggers nothing; data read teaches the column.
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);
    assertThat(channel.prefetchedRanges()).isEmpty();
    assertThat(optimizer.read(idChunk.getDataPageOffset(), ByteBuffer.allocate(16), channel))
        .isEqualTo(0);
    optimizer.afterRead(idChunk.getDataPageOffset(), 16, channel);
    optimizer.onClose();

    // Warm file: footer read prefetches the learned column and subsequent read hits cache.
    FakeChannel warmChannel = new FakeChannel(singleRowGroupBytes);
    cacheFooter(SECOND_ITEM_ID, singleRowGroupBytes);
    PredictivePrefetchOptimizer warmOptimizer =
        new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
    warmOptimizer.onOpen(SECOND_ITEM_ID, cacheManager);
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
    cacheFooter(ITEM_ID, multiBytes);
    optimizer.onOpen(ITEM_ID, cacheManager);

    optimizer.afterRead(multiBytes.length - 8L, 8, multiChannel);

    assertThat(multiChannel.prefetchedRanges()).isEmpty();
  }

  @Test
  void afterRead_filteredWarmSchema_doesNotPrefetchDataAtFooter() throws IOException {
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDictionaryAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.CATEGORY_COLUMN);
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(ITEM_ID, cacheManager);

    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    assertThat(channel.prefetchedRanges()).isEmpty();
  }

  @Test
  void afterRead_differentSchema_doesNotPrefetchColumnsFromOtherSchema() throws IOException {
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    byte[] alternateBytes = ParquetGoldenFiles.read(ParquetGoldenFiles.ALTERNATE_SCHEMA);
    FakeChannel alternateChannel = new FakeChannel(alternateBytes);
    cacheFooter(ITEM_ID, alternateBytes);
    optimizer.onOpen(ITEM_ID, cacheManager);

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
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(ITEM_ID, cacheManager);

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
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    PredictivePrefetchOptimizer noMergeOptimizer =
        new PredictivePrefetchOptimizer(bufferCache, accessHistory, maxMergeBytes);
    try {
      noMergeOptimizer.onOpen(ITEM_ID, cacheManager);

      noMergeOptimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

      assertThat(channel.prefetchedRanges())
          .containsExactly(idChunk.getByteRange(), categoryChunk.getByteRange());
    } finally {
      noMergeOptimizer.onClose();
    }
  }

  @Test
  void read_withoutCachedFooter_doesNotRecordMiss() throws IOException {
    optimizer.onOpen(ITEM_ID, cacheManager);

    int served = optimizer.read(4L, ByteBuffer.allocate(16), channel);

    assertThat(served).isEqualTo(0);
    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
  }

  @Test
  void afterRead_unparseableCachedFooter_looksUpTheFooterOnce() throws IOException {
    AnalyticsCacheManager countingCacheManager = spy(cacheManager);
    cacheFooter(ITEM_ID, new byte[] {1, 2, 3, 4});
    optimizer.onOpen(ITEM_ID, countingCacheManager);
    optimizer.afterRead(4L, 16, channel);

    optimizer.afterRead(20L, 16, channel);

    verify(countingCacheManager, times(1)).getFooter(any(GcsItemId.class));
  }

  @Test
  void read_cacheMiss_doesNotLookUpTheFooter() throws IOException {
    AnalyticsCacheManager countingCacheManager = spy(cacheManager);
    optimizer.onOpen(ITEM_ID, countingCacheManager);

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
    optimizer.onOpen(ITEM_ID, countingCacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 8L, 4, channel);

    optimizer.afterRead(4L, 16, channel);

    verify(countingCacheManager, times(1)).getFooter(any(GcsItemId.class));
  }

  @Test
  void afterRead_footerCachedAfterAnEarlierRead_loadsLayoutAndPrefetches() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    optimizer.onOpen(ITEM_ID, cacheManager);
    optimizer.afterRead(0L, 4, channel);
    cacheFooter(ITEM_ID, singleRowGroupBytes);

    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    assertThat(channel.prefetchedRanges()).containsExactly(idChunk.getByteRange());
  }

  @Test
  void afterRead_footerCachedAfterReadEndingWhereTheTrailerStarts_loadsLayoutAndPrefetches()
      throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    optimizer.onOpen(ITEM_ID, cacheManager);
    optimizer.afterRead(singleRowGroupBytes.length - 16L, 8, channel);
    cacheFooter(ITEM_ID, singleRowGroupBytes);

    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    assertThat(channel.prefetchedRanges()).containsExactly(idChunk.getByteRange());
  }

  @Test
  void afterRead_footerCachedAfterVectoredTrailerRead_loadsLayoutAndPrefetches()
      throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    accessHistory.recordDataAccess(
        singleRowGroupLayout.getSchemaFingerprint(), ParquetGoldenFiles.ID_COLUMN);
    optimizer.onOpen(ITEM_ID, cacheManager);
    optimizer.readVectored(
        ImmutableList.of(range(singleRowGroupBytes.length - 8L, 8)), ByteBuffer::allocate, channel);
    cacheFooter(ITEM_ID, singleRowGroupBytes);

    optimizer.afterRead(singleRowGroupBytes.length - 8L, 8, channel);

    assertThat(channel.prefetchedRanges()).containsExactly(idChunk.getByteRange());
  }

  @Test
  void read_coldFileWithLoadedLayout_doesNotRecordMiss() throws IOException {
    ParquetColumnChunk idChunk = columnChunk(singleRowGroupLayout, ParquetGoldenFiles.ID_COLUMN);
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(ITEM_ID, cacheManager);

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
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    smallCacheOptimizer.onOpen(ITEM_ID, cacheManager);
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
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(ITEM_ID, cacheManager);
    GcsObjectRange coldRange = range(idChunk.getStartOffset(), (int) idChunk.getCompressedSize());

    List<GcsObjectRange> unservedCold =
        optimizer.readVectored(ImmutableList.of(coldRange), ByteBuffer::allocate, channel);

    assertThat(unservedCold).containsExactly(coldRange);
    assertThat(metricListener.getTotal(Metric.PREFETCH_CACHE_MISS)).isEqualTo(0L);
    optimizer.onClose();

    // Warm file: footer read prefetches the learned column; vectored read serves it from cache.
    FakeChannel warmChannel = new FakeChannel(singleRowGroupBytes);
    cacheFooter(SECOND_ITEM_ID, singleRowGroupBytes);
    PredictivePrefetchOptimizer warmOptimizer =
        new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
    warmOptimizer.onOpen(SECOND_ITEM_ID, cacheManager);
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
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    channel.holdPrefetches();
    optimizer.onOpen(ITEM_ID, cacheManager);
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
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    channel.holdPrefetches();
    channel.failReadVectoredWith(new IOException("fallback failed"));
    optimizer.onOpen(ITEM_ID, cacheManager);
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
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(ITEM_ID, cacheManager);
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
        new PredictivePrefetchOptimizer(oneChunkCache, accessHistory, MAX_MERGE_BYTES);
    PredictivePrefetchOptimizer secondOptimizer =
        new PredictivePrefetchOptimizer(oneChunkCache, accessHistory, MAX_MERGE_BYTES);
    FakeChannel secondChannel = new FakeChannel(singleRowGroupBytes);
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    cacheFooter(SECOND_ITEM_ID, singleRowGroupBytes);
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
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    channel.holdPrefetches();
    optimizer.onOpen(ITEM_ID, cacheManager);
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
    PredictivePrefetchOptimizer overwrittenOptimizer =
        new PredictivePrefetchOptimizer(bufferCache, accessHistory, MAX_MERGE_BYTES);
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(ITEM_ID, cacheManager);
    overwrittenOptimizer.onOpen(ITEM_ID, cacheManager);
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
    try (SmartReadChannel smartChannel =
        SmartReadChannel.builder()
            .setDelegate(channel)
            .setItemId(ITEM_ID)
            .setFileInfo(fileInfo)
            .setCacheManager(cacheManager)
            .addOptimizer(new GcsFooterOptimizer(readOptions, telemetry))
            .addOptimizer(optimizer)
            .build()) {
      smartChannel.position(singleRowGroupBytes.length - 8L);

      smartChannel.read(ByteBuffer.allocate(8));

      assertThat(channel.prefetchedRanges()).containsExactly(idChunk.getByteRange());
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
    cacheFooter(ITEM_ID, singleRowGroupBytes);
    optimizer.onOpen(ITEM_ID, cacheManager);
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
    private final List<Range<Long>> prefetchedRanges = new ArrayList<>();
    private final List<GcsObjectRange> heldPrefetches = new ArrayList<>();
    private boolean holdPrefetches;
    private boolean failOnSizeCall;
    @Nullable private IOException readVectoredFailure;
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
      return prefetchedRanges;
    }

    List<GcsObjectRange> heldPrefetches() {
      return heldPrefetches;
    }

    void failHeldPrefetches(Throwable failure) {
      for (GcsObjectRange range : heldPrefetches) {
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
