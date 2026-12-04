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
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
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
import com.google.cloud.gcs.analyticscore.client.GcsReadOptions;
import com.google.cloud.gcs.analyticscore.client.VectoredSeekableByteChannel;
import com.google.cloud.gcs.analyticscore.common.GcsAnalyticsCoreTelemetryConstants.Metric;
import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import com.google.cloud.storage.BlobInfo;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class GcsFooterOptimizerTest {

  private static final long MB = 1024L * 1024;
  private static final long GB = 1024L * MB;

  private static final GcsItemId ITEM_ID =
      GcsItemId.builder().setBucketName("b").setObjectName("test.parquet").build();
  private static final GcsItemInfo ITEM_INFO =
      GcsItemInfo.builder().setItemId(ITEM_ID).setSize(1000).build();
  private static final GcsFileInfo FILE_INFO =
      GcsFileInfo.builder()
          .setItemInfo(ITEM_INFO)
          .setUri(URI.create("gs://b/test.parquet"))
          .setAttributes(ImmutableMap.of())
          .build();
  private static final GcsItemId PINNED_ITEM_ID =
      GcsItemId.builder()
          .setBucketName("b")
          .setObjectName("test.parquet")
          .setContentGeneration(7L)
          .build();
  private static final GcsItemInfo PINNED_ITEM_INFO =
      GcsItemInfo.builder()
          .setItemId(PINNED_ITEM_ID)
          .setSize(1000)
          .setContentGeneration(7L)
          .build();
  private static final GcsFileInfo PINNED_FILE_INFO =
      FILE_INFO.toBuilder().setItemInfo(PINNED_ITEM_INFO).build();

  private GcsReadOptions readOptions;
  private Telemetry telemetry;
  private AnalyticsCacheManager mockCacheManager;
  private VectoredSeekableByteChannel realSource;
  private GcsFooterOptimizer optimizer;
  private byte[] testData;

  @BeforeEach
  void initializeOptimizerAndFakeStorage() throws IOException {
    readOptions =
        GcsReadOptions.builder()
            .setFooterPrefetchEnabled(true)
            .setFooterPrefetchSizeSmallFile(100)
            .setFooterPrefetchSizeLargeFile(500)
            .build();

    telemetry = spy(new Telemetry(ImmutableList.of()));
    mockCacheManager = mock(AnalyticsCacheManager.class);
    optimizer = new GcsFooterOptimizer(readOptions, telemetry);

    GcsClientOptions clientOptions =
        GcsClientOptions.builder().setGcsReadOptions(readOptions).build();
    GcsFileSystemOptions fileSystemOptions =
        GcsFileSystemOptions.builder()
            .setGcsClientOptions(clientOptions)
            .setGcsCacheOptions(GcsCacheOptions.builder().build())
            .build();
    FakeGcsFileSystemImpl fakeFileSystem = new FakeGcsFileSystemImpl(fileSystemOptions);

    testData = new byte[1000];
    for (int i = 0; i < 1000; i++) {
      testData[i] = (byte) (i % 256);
    }
    FakeGcsClientImpl.storage.create(
        BlobInfo.newBuilder(ITEM_ID.getBucketName(), ITEM_ID.getObjectName().get(), 1L).build(),
        testData);

    realSource = fakeFileSystem.open(FILE_INFO, readOptions);
  }

  @Test
  void isApplicable_footerPrefetchEnabled_returnsTrue() {
    assertThat(optimizer.isApplicable(ITEM_ID)).isTrue();
  }

  @Test
  void isApplicable_orcFile_returnsTrue() {
    GcsItemId orcItemId = GcsItemId.builder().setBucketName("b").setObjectName("test.orc").build();
    assertThat(optimizer.isApplicable(orcItemId)).isTrue();
  }

  @Test
  void isApplicable_additionalFooterFormats_returnTrue() {
    for (String ext :
        ImmutableList.of(".hudi", ".hfile", ".lance", ".vortex", ".feather", ".arrow")) {
      GcsItemId itemId =
          GcsItemId.builder().setBucketName("b").setObjectName("part-0" + ext).build();
      assertThat(optimizer.isApplicable(itemId)).isTrue();
    }
  }

  @Test
  void isApplicable_nonParquetFile_returnsFalse() {
    GcsItemId csvItemId = GcsItemId.builder().setBucketName("b").setObjectName("test.csv").build();
    assertThat(optimizer.isApplicable(csvItemId)).isFalse();
  }

  @Test
  public void isApplicable_fileInfo_footerPrefetchEnabled_returnsTrue() {
    assertThat(optimizer.isApplicable(FILE_INFO)).isTrue();
  }

  @Test
  public void isApplicable_fileInfo_nonParquetFile_returnsFalse() {
    GcsItemId csvItemId = GcsItemId.builder().setBucketName("b").setObjectName("test.csv").build();
    GcsItemInfo csvInfo = GcsItemInfo.builder().setItemId(csvItemId).setSize(1000).build();
    GcsFileInfo csvFileInfo = FILE_INFO.toBuilder().setItemInfo(csvInfo).build();
    assertThat(optimizer.isApplicable(csvFileInfo)).isFalse();
  }

  @Test
  public void isApplicable_fileInfo_footerPrefetchDisabled_returnsFalse() {
    readOptions = GcsReadOptions.builder().setFooterPrefetchEnabled(false).build();
    optimizer = new GcsFooterOptimizer(readOptions, telemetry);
    assertThat(optimizer.isApplicable(FILE_INFO)).isFalse();
  }

  @Test
  void isApplicable_caseInsensitiveExtensions_returnTrue() {
    GcsItemId uppercaseParquet =
        GcsItemId.builder().setBucketName("b").setObjectName("test.PARQUET").build();
    GcsItemId mixedcaseParquet =
        GcsItemId.builder().setBucketName("b").setObjectName("test.Parquet").build();
    GcsItemId uppercaseOrc =
        GcsItemId.builder().setBucketName("b").setObjectName("test.ORC").build();

    assertThat(optimizer.isApplicable(uppercaseParquet)).isTrue();
    assertThat(optimizer.isApplicable(mixedcaseParquet)).isTrue();
    assertThat(optimizer.isApplicable(uppercaseOrc)).isTrue();
  }

  @Test
  void isApplicable_exactLengthExtensions_returnTrue() {
    GcsItemId exactParquet =
        GcsItemId.builder().setBucketName("b").setObjectName(".parquet").build();
    GcsItemId exactOrc = GcsItemId.builder().setBucketName("b").setObjectName(".ORC").build();

    assertThat(optimizer.isApplicable(exactParquet)).isTrue();
    assertThat(optimizer.isApplicable(exactOrc)).isTrue();
  }

  @Test
  void isApplicable_shortOrMismatchNames_returnFalse() {
    assertThat(
            optimizer.isApplicable(
                GcsItemId.builder().setBucketName("b").setObjectName("").build()))
        .isFalse();
    assertThat(
            optimizer.isApplicable(
                GcsItemId.builder().setBucketName("b").setObjectName("a").build()))
        .isFalse();
    assertThat(
            optimizer.isApplicable(
                GcsItemId.builder().setBucketName("b").setObjectName("orc").build()))
        .isFalse();
    assertThat(
            optimizer.isApplicable(
                GcsItemId.builder().setBucketName("b").setObjectName("parquet").build()))
        .isFalse();
    assertThat(
            optimizer.isApplicable(
                GcsItemId.builder().setBucketName("b").setObjectName("test.parquet.bak").build()))
        .isFalse();
  }

  @Test
  void isApplicable_turkishLocaleUppercase_returnsTrue() {
    Locale defaultLocale = Locale.getDefault();
    try {
      Locale.setDefault(Locale.forLanguageTag("tr-TR"));
      assertThat(
              optimizer.isApplicable(
                  GcsItemId.builder()
                      .setBucketName("b")
                      .setObjectName("DIR_ID=1/PART.PARQUET")
                      .build()))
          .isTrue();
    } finally {
      Locale.setDefault(defaultLocale);
    }
  }

  @Test
  void isApplicable_missingObjectName_returnsFalse() {
    assertThat(optimizer.isApplicable(GcsItemId.builder().setBucketName("b").build())).isFalse();
  }

  @Test
  void isApplicable_footerPrefetchDisabled_returnsFalse() {
    readOptions = GcsReadOptions.builder().setFooterPrefetchEnabled(false).build();
    optimizer = new GcsFooterOptimizer(readOptions, telemetry);
    assertThat(optimizer.isApplicable(ITEM_ID)).isFalse();
  }

  @Test
  void onOpen_withFileInfo_initializesState() throws IOException {
    optimizer.onOpen(PINNED_FILE_INFO, mockCacheManager);
    ByteBuffer dst = ByteBuffer.allocate(10);
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any()))
        .thenReturn(ByteBuffer.allocate(100));

    int bytesRead = optimizer.read(990, dst, realSource);

    assertThat(bytesRead).isEqualTo(10);
    verify(mockCacheManager).getFooter(eq(PINNED_ITEM_ID), any());
  }

  @Test
  void onOpen_withItemId_initializesState() throws IOException {
    optimizer.onOpen(PINNED_ITEM_ID, mockCacheManager);
    ByteBuffer dst = ByteBuffer.allocate(10);
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any()))
        .thenReturn(ByteBuffer.allocate(100));

    int bytesRead = optimizer.read(990, dst, realSource);

    assertThat(bytesRead).isEqualTo(10);
    verify(mockCacheManager).getFooter(eq(PINNED_ITEM_ID), any());
  }

  @Test
  void read_footerHit_servesFromCache() throws IOException {
    optimizer.onOpen(PINNED_FILE_INFO, mockCacheManager);
    ByteBuffer cachedFooter = ByteBuffer.wrap(new byte[100]);
    cachedFooter.put(0, (byte) 42); // position 900
    cachedFooter.put(90, (byte) 99); // position 990
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any())).thenReturn(cachedFooter);
    ByteBuffer dst = ByteBuffer.allocate(10);

    int bytesRead = optimizer.read(990, dst, realSource);

    assertThat(bytesRead).isEqualTo(10);
    assertThat(dst.array()[0]).isEqualTo((byte) 99);
  }

  @Test
  void read_outsideFooterRange_returnsZero() throws IOException {
    optimizer.onOpen(FILE_INFO, mockCacheManager);
    ByteBuffer dst = ByteBuffer.allocate(10);
    int bytesRead = optimizer.read(0, dst, realSource);
    assertThat(bytesRead).isEqualTo(0);
  }

  @Test
  void read_pastEOF_returnsMinusOne() throws IOException {
    optimizer.onOpen(FILE_INFO, mockCacheManager);
    ByteBuffer dst = ByteBuffer.allocate(10);

    int bytesReadEof = optimizer.read(1000, dst, realSource);

    assertThat(bytesReadEof).isEqualTo(-1);
    int bytesReadPastEof = optimizer.read(1010, dst, realSource);
    assertThat(bytesReadPastEof).isEqualTo(-1);
  }

  @Test
  void read_footerMiss_callsLoaderAndCaches() throws IOException {
    optimizer.onOpen(PINNED_FILE_INFO, mockCacheManager);
    realSource.position(500L);
    // Let the loader actually execute to hit the real source
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any()))
        .thenAnswer(
            invocation -> {
              AnalyticsCacheManager.FooterLoader loader = invocation.getArgument(1);
              return loader.load(PINNED_ITEM_ID);
            });
    ByteBuffer dst = ByteBuffer.allocate(10);

    int bytesRead = optimizer.read(990, dst, realSource);

    assertThat(bytesRead).isEqualTo(10);
    assertThat(dst.array()[0]).isEqualTo(testData[990]);
    assertThat(realSource.position()).isEqualTo(500L); // Position should be restored
  }

  @Test
  void read_loaderEncountersUnexpectedEof_throwsIOException() throws IOException {
    optimizer.onOpen(PINNED_FILE_INFO, mockCacheManager);
    // Overwrite with a smaller file to force EOF during prefetch
    FakeGcsClientImpl.storage.create(
        BlobInfo.newBuilder(ITEM_ID.getBucketName(), ITEM_ID.getObjectName().get(), 1L).build(),
        new byte[50]);
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any()))
        .thenAnswer(
            invocation -> {
              AnalyticsCacheManager.FooterLoader loader = invocation.getArgument(1);
              return loader.load(PINNED_ITEM_ID);
            });
    ByteBuffer dst = ByteBuffer.allocate(10);

    assertThrows(IOException.class, () -> optimizer.read(990, dst, realSource));
  }

  @Test
  void read_largeFile_usesLargeFilePrefetchSize() throws IOException {
    long largeSize = 2 * GB;
    GcsItemInfo largeInfo =
        GcsItemInfo.builder()
            .setItemId(PINNED_ITEM_ID)
            .setSize(largeSize)
            .setContentGeneration(7L)
            .build();
    GcsFileInfo largeFile = PINNED_FILE_INFO.toBuilder().setItemInfo(largeInfo).build();
    // Have to create the file in Fake Storage or else lazy sizing might fail, but wait, lazy sizing
    // is only used if size is -1.
    // If the file is not really 2GB, reading from it will fail if it tries to read that far.
    // We only need to check the Cache Manager call!
    optimizer.onOpen(largeFile, mockCacheManager);
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any()))
        .thenReturn(ByteBuffer.allocate(500));
    ByteBuffer dst = ByteBuffer.allocate(10);

    int bytesRead = optimizer.read(largeSize - 500, dst, realSource);

    assertThat(bytesRead).isEqualTo(10);
    verify(mockCacheManager).getFooter(eq(PINNED_ITEM_ID), any());
  }

  @Test
  void read_lazyInitFileSize_whenOnOpenWithItemIdUsed() throws IOException {
    optimizer.onOpen(PINNED_ITEM_ID, mockCacheManager);
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any()))
        .thenReturn(ByteBuffer.allocate(100));
    ByteBuffer dst = ByteBuffer.allocate(10);

    int bytesRead = optimizer.read(990, dst, realSource);

    assertThat(bytesRead).isEqualTo(10);
  }

  @Test
  void read_footerPrefetchDisabled_returnsZeroAndDoesNotCache() throws IOException {
    readOptions = GcsReadOptions.builder().setFooterPrefetchEnabled(false).build();
    optimizer = new GcsFooterOptimizer(readOptions, telemetry);
    optimizer.onOpen(FILE_INFO, mockCacheManager);
    ByteBuffer dst = ByteBuffer.allocate(10);

    int bytesRead = optimizer.read(990, dst, realSource);

    assertThat(bytesRead).isEqualTo(0);
  }

  @Test
  void calculatePrefetchSize_largeFile_isCappedByFileSize() {
    long largeSize = 1400 * MB;
    readOptions =
        GcsReadOptions.builder()
            .setFooterPrefetchEnabled(true)
            .setFooterPrefetchSizeLargeFile((int) (1500 * MB))
            .build();

    long prefetchSize = GcsFooterOptimizer.calculatePrefetchSize(largeSize, readOptions);

    assertThat(prefetchSize).isEqualTo(largeSize);
  }

  @Test
  void read_smallFile_prefetchSizeIsCappedByFileSize_servesWholeObjectFromFooter()
      throws IOException {
    GcsItemInfo smallInfo =
        GcsItemInfo.builder()
            .setItemId(PINNED_ITEM_ID)
            .setSize(50)
            .setContentGeneration(7L)
            .build();
    optimizer.onOpen(PINNED_FILE_INFO.toBuilder().setItemInfo(smallInfo).build(), mockCacheManager);
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any()))
        .thenAnswer(
            invocation ->
                invocation
                    .getArgument(1, AnalyticsCacheManager.FooterLoader.class)
                    .load(PINNED_ITEM_ID));
    VectoredSeekableByteChannel mockSource = fakeChannel(50, new AtomicInteger(0), smallInfo);
    ByteBuffer dst = ByteBuffer.allocate(10);

    int bytesRead = optimizer.read(0, dst, mockSource);

    assertThat(bytesRead).isEqualTo(10);
    assertThat(dst.array()).isEqualTo(Arrays.copyOfRange(testData, 0, 10));
  }

  @Test
  void read_multipleReads_usesLocalBufferAndRecordsTelemetry() throws IOException {
    optimizer.onOpen(PINNED_FILE_INFO, mockCacheManager);
    realSource.position(500L);
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any()))
        .thenAnswer(
            invocation -> {
              AnalyticsCacheManager.FooterLoader loader = invocation.getArgument(1);
              return loader.load(PINNED_ITEM_ID);
            });
    ByteBuffer dst1 = ByteBuffer.allocate(10);
    ByteBuffer dst2 = ByteBuffer.allocate(10);

    int bytesRead1 = optimizer.read(990, dst1, realSource);
    int bytesRead2 = optimizer.read(980, dst2, realSource);

    assertThat(bytesRead1).isEqualTo(10);
    assertThat(dst1.array()[0]).isEqualTo(testData[990]);
    assertThat(bytesRead2).isEqualTo(10);
    assertThat(dst2.array()[0]).isEqualTo(testData[980]);
    verify(mockCacheManager, times(1)).getFooter(eq(PINNED_ITEM_ID), any());
    verify(telemetry, times(1)).recordMetric(eq(Metric.FOOTER_CACHE_MISS), eq(1L), any());
    verify(telemetry, times(1)).recordMetric(eq(Metric.FOOTER_PREFETCH_HIT), eq(1L), any());
  }

  @Test
  void read_fileSizeUninitialized_sourceGetItemInfoReturnsNull_returnsZero() throws IOException {
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    VectoredSeekableByteChannel mockSource = mock(VectoredSeekableByteChannel.class);
    when(mockSource.getItemInfo()).thenReturn(null);
    ByteBuffer dst = ByteBuffer.allocate(10);

    int bytesRead = optimizer.read(990, dst, mockSource);

    assertThat(bytesRead).isEqualTo(0);
  }

  @Test
  void read_fileSizeUninitialized_usesChannelItemInfo_doesNotCallSize() throws IOException {
    optimizer.onOpen(PINNED_ITEM_ID, mockCacheManager);
    VectoredSeekableByteChannel mockSource = mock(VectoredSeekableByteChannel.class);
    when(mockSource.getItemInfo()).thenReturn(PINNED_ITEM_INFO);
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any()))
        .thenReturn(ByteBuffer.allocate(100));
    ByteBuffer dst = ByteBuffer.allocate(10);

    int bytesRead = optimizer.read(990, dst, mockSource);

    assertThat(bytesRead).isEqualTo(10);
    verify(mockSource, times(0)).size();
  }

  @Test
  void read_fileSizeUnknown_speculativeFooterRead_prefetchesFooterAndResolvesSizeWithoutSizeCall()
      throws IOException {
    optimizer.onOpen(PINNED_ITEM_ID, mockCacheManager);
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any()))
        .thenAnswer(
            invocation ->
                invocation
                    .getArgument(1, AnalyticsCacheManager.FooterLoader.class)
                    .load(PINNED_ITEM_ID));
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource = lazyMetadataChannel(dataReadCount);
    ByteBuffer dst = ByteBuffer.allocate(8);

    int bytesRead = optimizer.read(992, dst, mockSource);

    assertThat(bytesRead).isEqualTo(8);
    assertThat(dst.array()).isEqualTo(Arrays.copyOfRange(testData, 992, 1000));
    assertThat(dataReadCount.get()).isEqualTo(1);
    verify(mockSource, times(0)).size();
    verify(mockCacheManager).getFooter(eq(PINNED_ITEM_ID), any());
    assertThat(mockSource.position()).isEqualTo(0);

    ByteBuffer footerStartDst = ByteBuffer.allocate(4);
    int footerStartBytesRead = optimizer.read(900, footerStartDst, mockSource);

    assertThat(footerStartBytesRead).isEqualTo(4);
    assertThat(footerStartDst.array()).isEqualTo(Arrays.copyOfRange(testData, 900, 904));
    assertThat(dataReadCount.get()).isEqualTo(1);
  }

  @Test
  void read_fileSizeUnknown_warmCache_doesNotRecordFooterCacheHit() throws IOException {
    optimizer.onOpen(PINNED_ITEM_ID, mockCacheManager);
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any()))
        .thenReturn(ByteBuffer.wrap(Arrays.copyOfRange(testData, 900, 1000)));
    VectoredSeekableByteChannel mockSource = lazyMetadataChannel(new AtomicInteger(0));

    int unused = optimizer.read(992, ByteBuffer.allocate(8), mockSource);

    verify(mockCacheManager).getFooter(eq(PINNED_ITEM_ID), any());
    verify(telemetry, times(0)).recordMetric(eq(Metric.FOOTER_CACHE_HIT), anyLong(), any());
  }

  @Test
  void read_fileSizeUnknown_readTooLargeForFooter_passesThroughToDelegate() throws IOException {
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource = lazyMetadataChannel(dataReadCount);
    ByteBuffer dst = ByteBuffer.allocate(600);

    int bytesRead = optimizer.read(200, dst, mockSource);

    assertThat(bytesRead).isEqualTo(0);
    assertThat(dataReadCount.get()).isEqualTo(0);
    verify(mockSource, times(0)).size();
  }

  @Test
  void read_fileSizeUnknown_readAtStartOfObject_passesThroughToDelegate() throws IOException {
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource = lazyMetadataChannel(dataReadCount);
    ByteBuffer dst = ByteBuffer.allocate(8);

    int bytesRead = optimizer.read(0, dst, mockSource);

    assertThat(bytesRead).isEqualTo(0);
    assertThat(dataReadCount.get()).isEqualTo(0);
    verify(mockSource, times(0)).size();
  }

  @Test
  void read_metadataNeverResolves_fallsBackToChannelSize_andReusesPrefetchedBytes()
      throws IOException {
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource =
        fakeChannel(testData.length, dataReadCount, /* itemInfo= */ null);
    when(mockSource.size()).thenReturn((long) testData.length);

    int firstBytesRead = optimizer.read(992, ByteBuffer.allocate(8), mockSource);
    int secondBytesRead = optimizer.read(992, ByteBuffer.allocate(8), mockSource);
    int thirdBytesRead = optimizer.read(992, ByteBuffer.allocate(8), mockSource);

    assertThat(firstBytesRead).isEqualTo(8);
    assertThat(secondBytesRead).isEqualTo(8);
    assertThat(thirdBytesRead).isEqualTo(8);
    assertThat(dataReadCount.get()).isEqualTo(1);
    verify(mockSource, times(1)).size();
  }

  @Test
  void read_speculativeWindowNotAtEndOfObject_laterFooterReadIsNotShort() throws IOException {
    GcsItemInfo largeItemInfo =
        GcsItemInfo.builder()
            .setItemId(PINNED_ITEM_ID)
            .setSize(5000)
            .setContentGeneration(7L)
            .build();
    optimizer.onOpen(PINNED_ITEM_ID, mockCacheManager);
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any()))
        .thenAnswer(
            invocation ->
                invocation
                    .getArgument(1, AnalyticsCacheManager.FooterLoader.class)
                    .load(PINNED_ITEM_ID));
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource = fakeChannel(5000, dataReadCount, largeItemInfo);
    int unused = optimizer.read(4450, ByteBuffer.allocate(8), mockSource);

    ByteBuffer dst = ByteBuffer.allocate(100);
    int bytesRead = optimizer.read(4900, dst, mockSource);

    assertThat(bytesRead).isEqualTo(100);
    assertThat(dst.array()).isEqualTo(bytesAt(4900, 100));
    assertThat(dataReadCount.get()).isEqualTo(2);
  }

  @Test
  void read_fileSizeUnknown_objectLargerThanSpeculativeWindow_servesReadFromPrefetchedBytes()
      throws IOException {
    GcsItemInfo largeItemInfo =
        GcsItemInfo.builder()
            .setItemId(PINNED_ITEM_ID)
            .setSize(5000)
            .setContentGeneration(7L)
            .build();
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource = fakeChannel(5000, dataReadCount, largeItemInfo);
    ByteBuffer dst = ByteBuffer.allocate(8);

    int bytesRead = optimizer.read(4450, dst, mockSource);

    assertThat(bytesRead).isEqualTo(8);
    assertThat(dst.array()).isEqualTo(bytesAt(4450, 8));
    verify(mockCacheManager, never()).getFooter(any(), any());
  }

  @Test
  void read_fileSizeUnknown_largeFile_retainsPrefetchedTailWhenPrefetchSizeExceedsWindow()
      throws IOException {
    long largeSize = 2 * GB;
    GcsItemInfo largeItemInfo =
        GcsItemInfo.builder()
            .setItemId(PINNED_ITEM_ID)
            .setSize(largeSize)
            .setContentGeneration(7L)
            .build();
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource = fakeChannel(largeSize, dataReadCount, largeItemInfo);
    int unused = optimizer.read(largeSize - 8, ByteBuffer.allocate(8), mockSource);

    ByteBuffer dst = ByteBuffer.allocate(40);
    int bytesRead = optimizer.read(largeSize - 48, dst, mockSource);

    assertThat(bytesRead).isEqualTo(40);
    assertThat(dst.array()).isEqualTo(bytesAt(largeSize - 48, 40));
    assertThat(dataReadCount.get()).isEqualTo(1);
    verify(mockCacheManager, never()).getFooter(any(), any());
  }

  @Test
  void read_fileSizeUnknown_resolvedItemInfoWithoutGeneration_keepsFooterLocal()
      throws IOException {
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource = fakeChannel(testData.length, dataReadCount, ITEM_INFO);

    int bytesRead = optimizer.read(992, ByteBuffer.allocate(8), mockSource);
    int secondBytesRead = optimizer.read(900, ByteBuffer.allocate(4), mockSource);

    assertThat(bytesRead).isEqualTo(8);
    assertThat(secondBytesRead).isEqualTo(4);
    assertThat(dataReadCount.get()).isEqualTo(1);
    verify(mockCacheManager, never()).getFooter(any(), any());
  }

  @Test
  void read_fileSizeUnknown_speculativeWindow_isSizedBySmallFilePrefetchSize() throws IOException {
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    VectoredSeekableByteChannel mockSource = lazyMetadataChannel(new AtomicInteger(0));

    int unused = optimizer.read(992, ByteBuffer.allocate(8), mockSource);

    verify(mockSource).position(892L);
    verify(mockCacheManager, never()).getFooter(any(), any());
  }

  @Test
  void read_cachedFooterShorterThanPrefetchSize_servesFromTheCorrectOffset() throws IOException {
    optimizer.onOpen(PINNED_FILE_INFO, mockCacheManager);
    ByteBuffer cachedFooter = ByteBuffer.wrap(Arrays.copyOfRange(testData, 960, 1000));
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any())).thenReturn(cachedFooter);
    VectoredSeekableByteChannel mockSource = mock(VectoredSeekableByteChannel.class);
    ByteBuffer dst = ByteBuffer.allocate(8);

    int bytesRead = optimizer.read(992, dst, mockSource);

    assertThat(bytesRead).isEqualTo(8);
    assertThat(dst.array()).isEqualTo(Arrays.copyOfRange(testData, 992, 1000));
  }

  @Test
  void read_cachedFooterDoesNotCoverPosition_passesThroughToDelegate() throws IOException {
    optimizer.onOpen(PINNED_FILE_INFO, mockCacheManager);
    ByteBuffer cachedFooter = ByteBuffer.wrap(Arrays.copyOfRange(testData, 960, 1000));
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any())).thenReturn(cachedFooter);
    VectoredSeekableByteChannel mockSource = mock(VectoredSeekableByteChannel.class);
    ByteBuffer dst = ByteBuffer.allocate(8);

    int bytesRead = optimizer.read(920, dst, mockSource);

    assertThat(bytesRead).isEqualTo(0);
  }

  @Test
  void read_cachedFooterDoesNotCoverPosition_doesNotRecordFooterCacheHit() throws IOException {
    optimizer.onOpen(PINNED_FILE_INFO, mockCacheManager);
    ByteBuffer cachedFooter = ByteBuffer.wrap(Arrays.copyOfRange(testData, 960, 1000));
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any())).thenReturn(cachedFooter);
    VectoredSeekableByteChannel mockSource = mock(VectoredSeekableByteChannel.class);

    int unused = optimizer.read(920, ByteBuffer.allocate(8), mockSource);

    verify(telemetry, never()).recordMetric(eq(Metric.FOOTER_CACHE_HIT), anyLong(), any());
  }

  @Test
  void read_fileSizeUnknown_positionBeyondEndOfObject_resolvesSizeAndReturnsMinusOne()
      throws IOException {
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource = lazyMetadataChannel(dataReadCount);
    ByteBuffer dst = ByteBuffer.allocate(8);

    int bytesRead = optimizer.read(1050, dst, mockSource);

    assertThat(bytesRead).isEqualTo(-1);
    assertThat(dataReadCount.get()).isEqualTo(1);
  }

  @Test
  void read_fileSizeUnknown_readAtEndOfObject_returnsMinusOneAndKeepsFooterForLaterReads()
      throws IOException {
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource = lazyMetadataChannel(dataReadCount);

    int eofBytesRead = optimizer.read(1000, ByteBuffer.allocate(8), mockSource);
    int footerBytesRead = optimizer.read(990, ByteBuffer.allocate(10), mockSource);

    assertThat(eofBytesRead).isEqualTo(-1);
    assertThat(footerBytesRead).isEqualTo(10);
    assertThat(dataReadCount.get()).isEqualTo(1);
    verify(mockCacheManager, never()).getFooter(any(), any());
  }

  @Test
  void read_fileSizeUnknown_speculativeReadBeyondEndOfObject_metadataUnresolved_passesThrough()
      throws IOException {
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource =
        fakeChannel(testData.length, dataReadCount, /* itemInfo= */ null);
    ByteBuffer dst = ByteBuffer.allocate(8);

    int bytesRead = optimizer.read(1200, dst, mockSource);

    assertThat(bytesRead).isEqualTo(0);
    assertThat(dataReadCount.get()).isEqualTo(0);
  }

  @Test
  void read_itemInfoResolvedBySizeCall_keepsSpeculativeFooterLocal() throws IOException {
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    AtomicBoolean sizeCalled = new AtomicBoolean(false);
    VectoredSeekableByteChannel mockSource =
        fakeChannel(testData.length, new AtomicInteger(0), /* itemInfo= */ null);
    when(mockSource.size())
        .thenAnswer(
            invocation -> {
              sizeCalled.set(true);
              return (long) testData.length;
            });
    when(mockSource.getItemInfo())
        .thenAnswer(invocation -> sizeCalled.get() ? PINNED_ITEM_INFO : null);
    ByteBuffer firstDst = ByteBuffer.allocate(8);
    int firstBytesRead = optimizer.read(992, firstDst, mockSource);

    ByteBuffer secondDst = ByteBuffer.allocate(8);
    int secondBytesRead = optimizer.read(992, secondDst, mockSource);

    assertThat(firstBytesRead).isEqualTo(8);
    assertThat(firstDst.array()).isEqualTo(bytesAt(992, 8));
    assertThat(secondBytesRead).isEqualTo(8);
    assertThat(secondDst.array()).isEqualTo(bytesAt(992, 8));
    verify(mockCacheManager, never()).getFooter(any(), any());
    verify(telemetry, times(1)).recordMetric(eq(Metric.FOOTER_PREFETCH_HIT), eq(1L), any());
  }

  @Test
  void read_footerLoadHitsEofBeforePrefetchSize_throwsIOException() throws IOException {
    optimizer.onOpen(PINNED_FILE_INFO, mockCacheManager);
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any()))
        .thenAnswer(
            invocation ->
                invocation
                    .getArgument(1, AnalyticsCacheManager.FooterLoader.class)
                    .load(PINNED_ITEM_ID));
    VectoredSeekableByteChannel mockSource = mock(VectoredSeekableByteChannel.class);
    when(mockSource.read(any(ByteBuffer.class))).thenReturn(-1);
    ByteBuffer dst = ByteBuffer.allocate(10);

    IOException e = assertThrows(IOException.class, () -> optimizer.read(990, dst, mockSource));

    assertThat(e).hasMessageThat().contains("Unexpected EOF");
  }

  @Test
  void read_footerPrefetchDisabled_fileSizeUnknown_doesNotSpeculativelyRead() throws IOException {
    readOptions = GcsReadOptions.builder().setFooterPrefetchEnabled(false).build();
    optimizer = new GcsFooterOptimizer(readOptions, telemetry);
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource = lazyMetadataChannel(dataReadCount);

    int bytesRead = optimizer.read(992, ByteBuffer.allocate(8), mockSource);

    assertThat(bytesRead).isEqualTo(0);
    assertThat(dataReadCount.get()).isEqualTo(0);
  }

  @Test
  void read_fileSizeUnknown_emptyBuffer_doesNotSpeculativelyRead() throws IOException {
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource = lazyMetadataChannel(dataReadCount);

    int bytesRead = optimizer.read(992, ByteBuffer.allocate(0), mockSource);

    assertThat(bytesRead).isEqualTo(0);
    assertThat(dataReadCount.get()).isEqualTo(0);
  }

  @Test
  void read_fileSizeUnknown_beyondEofWithResolvedMetadata_returnsMinusOne() throws IOException {
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    VectoredSeekableByteChannel mockSource = mock(VectoredSeekableByteChannel.class);
    AtomicBoolean readAttempted = new AtomicBoolean(false);
    when(mockSource.read(any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              readAttempted.set(true);
              return -1;
            });
    when(mockSource.getItemInfo())
        .thenAnswer(invocation -> readAttempted.get() ? PINNED_ITEM_INFO : null);

    int bytesRead = optimizer.read(1200, ByteBuffer.allocate(8), mockSource);

    assertThat(bytesRead).isEqualTo(-1);
    assertThat(readAttempted.get()).isTrue();
  }

  @Test
  void read_fileSizeUnknown_zeroByteSpeculativeReadWithMetadata_returnsZero() throws IOException {
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    VectoredSeekableByteChannel mockSource = mock(VectoredSeekableByteChannel.class);
    AtomicBoolean readAttempted = new AtomicBoolean(false);
    when(mockSource.read(any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              readAttempted.set(true);
              return 0;
            });
    when(mockSource.getItemInfo())
        .thenAnswer(invocation -> readAttempted.get() ? PINNED_ITEM_INFO : null);

    int bytesRead = optimizer.read(992, ByteBuffer.allocate(8), mockSource);

    assertThat(bytesRead).isEqualTo(0);
    assertThat(readAttempted.get()).isTrue();
  }

  @Test
  void read_fileSizeUnknown_resolvesToLargeFileWithZeroPrefetch_servesSpeculativeRead()
      throws IOException {
    readOptions =
        GcsReadOptions.builder()
            .setFooterPrefetchEnabled(true)
            .setFooterPrefetchSizeSmallFile(100)
            .setFooterPrefetchSizeLargeFile(0)
            .build();
    optimizer = new GcsFooterOptimizer(readOptions, telemetry);
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    GcsItemInfo largeItemInfo =
        GcsItemInfo.builder()
            .setItemId(PINNED_ITEM_ID)
            .setSize(2 * GB)
            .setContentGeneration(7L)
            .build();
    VectoredSeekableByteChannel mockSource = fakeChannel(2 * GB, dataReadCount, largeItemInfo);
    ByteBuffer dst = ByteBuffer.allocate(8);

    int bytesRead = optimizer.read(2 * GB - 8, dst, mockSource);

    assertThat(bytesRead).isEqualTo(8);
    assertThat(dst.array()).isEqualTo(bytesAt(2 * GB - 8, 8));
    assertThat(dataReadCount.get()).isEqualTo(1);
    verify(mockCacheManager, never()).getFooter(any(), any());
  }

  @Test
  void read_fileSizeUnknown_speculativeBufferShorterThanOffset_returnsZero() throws IOException {
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource =
        fakeChannel(testData.length, dataReadCount, /* itemInfo= */ null);

    int bytesRead = optimizer.read(1050, ByteBuffer.allocate(8), mockSource);

    assertThat(bytesRead).isEqualTo(0);
    assertThat(dataReadCount.get()).isEqualTo(1);
  }

  @Test
  void read_fileSizeUnknown_itemInfoWithNegativeSize_keepsFileSizeUnresolved() throws IOException {
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    GcsItemInfo negativeSizeItemInfo =
        GcsItemInfo.builder().setItemId(ITEM_ID).setSize(-1L).build();
    VectoredSeekableByteChannel mockSource =
        fakeChannel(testData.length, dataReadCount, negativeSizeItemInfo);
    ByteBuffer dst = ByteBuffer.allocate(8);

    int bytesRead = optimizer.read(992, dst, mockSource);

    assertThat(bytesRead).isEqualTo(8);
    assertThat(dst.array()).isEqualTo(bytesAt(992, 8));
    assertThat(dataReadCount.get()).isEqualTo(1);
    verify(mockCacheManager, never()).getFooter(any(), any());
  }

  @Test
  void read_knownFileSizeWithoutGeneration_bypassesSharedFooterCache() throws IOException {
    AnalyticsCacheManager realCacheManager =
        new AnalyticsCacheManager(GcsCacheOptions.builder().setFooterCacheEnabled(true).build());
    byte[] prePopulatedFooter = new byte[100];
    Arrays.fill(prePopulatedFooter, (byte) 0x55);
    realCacheManager.getFooter(ITEM_ID, id -> ByteBuffer.wrap(prePopulatedFooter));

    byte[] v1Data = testData;
    byte[] v2Data = new byte[1000];
    for (int i = 0; i < v2Data.length; i++) {
      v2Data[i] = (byte) ((i + 77) % 256);
    }

    GcsFooterOptimizer firstStreamOptimizer = new GcsFooterOptimizer(readOptions, telemetry);
    firstStreamOptimizer.onOpen(FILE_INFO, realCacheManager);
    VectoredSeekableByteChannel v1Source =
        fakeChannelWithData(v1Data, new AtomicInteger(0), ITEM_INFO);
    ByteBuffer v1Dst = ByteBuffer.allocate(10);
    int v1BytesRead = firstStreamOptimizer.read(990, v1Dst, v1Source);
    assertThat(v1BytesRead).isEqualTo(10);
    assertThat(v1Dst.array()).isEqualTo(Arrays.copyOfRange(v1Data, 990, 1000));

    GcsFooterOptimizer secondStreamOptimizer = new GcsFooterOptimizer(readOptions, telemetry);
    secondStreamOptimizer.onOpen(FILE_INFO, realCacheManager);
    AtomicInteger v2ReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel v2Source = fakeChannelWithData(v2Data, v2ReadCount, ITEM_INFO);

    ByteBuffer v2Dst1 = ByteBuffer.allocate(10);
    int v2BytesRead1 = secondStreamOptimizer.read(990, v2Dst1, v2Source);
    ByteBuffer v2Dst2 = ByteBuffer.allocate(10);
    int v2BytesRead2 = secondStreamOptimizer.read(950, v2Dst2, v2Source);

    assertThat(v2BytesRead1).isEqualTo(10);
    assertThat(v2Dst1.array()).isEqualTo(Arrays.copyOfRange(v2Data, 990, 1000));
    assertThat(v2BytesRead2).isEqualTo(10);
    assertThat(v2Dst2.array()).isEqualTo(Arrays.copyOfRange(v2Data, 950, 960));
    assertThat(v2ReadCount.get()).isEqualTo(1);
    verify(telemetry, never()).recordMetric(eq(Metric.FOOTER_CACHE_HIT), anyLong(), any());
    verify(telemetry, times(1)).recordMetric(eq(Metric.FOOTER_PREFETCH_HIT), eq(1L), any());
  }

  @Test
  void read_knownFileSizeWithZeroGeneration_bypassesSharedFooterCache() throws IOException {
    GcsItemId zeroGenItemId =
        GcsItemId.builder()
            .setBucketName("b")
            .setObjectName("test.parquet")
            .setContentGeneration(0L)
            .build();
    GcsItemInfo zeroGenItemInfo =
        GcsItemInfo.builder()
            .setItemId(zeroGenItemId)
            .setSize(1000)
            .setContentGeneration(0L)
            .build();
    GcsFileInfo zeroGenFileInfo = FILE_INFO.toBuilder().setItemInfo(zeroGenItemInfo).build();
    optimizer.onOpen(zeroGenFileInfo, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource =
        fakeChannel(testData.length, dataReadCount, zeroGenItemInfo);

    ByteBuffer dst1 = ByteBuffer.allocate(10);
    int bytesRead1 = optimizer.read(990, dst1, mockSource);
    ByteBuffer dst2 = ByteBuffer.allocate(10);
    int bytesRead2 = optimizer.read(950, dst2, mockSource);

    assertThat(bytesRead1).isEqualTo(10);
    assertThat(dst1.array()).isEqualTo(Arrays.copyOfRange(testData, 990, 1000));
    assertThat(bytesRead2).isEqualTo(10);
    assertThat(dst2.array()).isEqualTo(Arrays.copyOfRange(testData, 950, 960));
    assertThat(dataReadCount.get()).isEqualTo(1);
    verify(mockCacheManager, never()).getFooter(any(), any());
    verify(telemetry, never()).recordMetric(eq(Metric.FOOTER_CACHE_HIT), anyLong(), any());
    verify(telemetry, times(1)).recordMetric(eq(Metric.FOOTER_PREFETCH_HIT), eq(1L), any());
  }

  @Test
  void read_fileSizeUnknown_resolvedItemInfoWithZeroGeneration_keepsFooterLocal()
      throws IOException {
    GcsItemId zeroGenItemId =
        GcsItemId.builder()
            .setBucketName("b")
            .setObjectName("test.parquet")
            .setContentGeneration(0L)
            .build();
    GcsItemInfo zeroGenItemInfo =
        GcsItemInfo.builder()
            .setItemId(zeroGenItemId)
            .setSize(testData.length)
            .setContentGeneration(0L)
            .build();
    optimizer.onOpen(zeroGenItemId, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource =
        fakeChannel(testData.length, dataReadCount, zeroGenItemInfo);

    int bytesRead = optimizer.read(992, ByteBuffer.allocate(8), mockSource);
    int secondBytesRead = optimizer.read(900, ByteBuffer.allocate(4), mockSource);

    assertThat(bytesRead).isEqualTo(8);
    assertThat(secondBytesRead).isEqualTo(4);
    assertThat(dataReadCount.get()).isEqualTo(1);
    verify(mockCacheManager, never()).getFooter(any(), any());
  }

  @Test
  void read_fileSizeUnknown_pinnedIdWithResolvedZeroGeneration_preservesPinnedKey()
      throws IOException {
    GcsItemId zeroGenItemId =
        GcsItemId.builder()
            .setBucketName("b")
            .setObjectName("test.parquet")
            .setContentGeneration(0L)
            .build();
    GcsItemInfo zeroGenItemInfo =
        GcsItemInfo.builder()
            .setItemId(zeroGenItemId)
            .setSize(testData.length)
            .setContentGeneration(0L)
            .build();
    optimizer.onOpen(PINNED_ITEM_ID, mockCacheManager);
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any()))
        .thenAnswer(
            invocation ->
                invocation
                    .getArgument(1, AnalyticsCacheManager.FooterLoader.class)
                    .load(PINNED_ITEM_ID));
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource =
        fakeChannel(testData.length, dataReadCount, zeroGenItemInfo);

    int bytesRead = optimizer.read(992, ByteBuffer.allocate(8), mockSource);

    assertThat(bytesRead).isEqualTo(8);
    assertThat(dataReadCount.get()).isEqualTo(1);
    verify(mockCacheManager).getFooter(eq(PINNED_ITEM_ID), any());
  }

  @Test
  void read_cachedFooterLargerThanFileSize_doesNotAdoptOrRecordFooterCacheHit() throws IOException {
    optimizer.onOpen(PINNED_FILE_INFO, mockCacheManager);
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any()))
        .thenReturn(ByteBuffer.wrap(new byte[1500]));
    VectoredSeekableByteChannel mockSource = mock(VectoredSeekableByteChannel.class);

    int bytesRead = optimizer.read(990, ByteBuffer.allocate(10), mockSource);

    assertThat(bytesRead).isEqualTo(0);
    verify(telemetry, never()).recordMetric(eq(Metric.FOOTER_CACHE_HIT), anyLong(), any());
  }

  @Test
  void read_fileSizeUnknown_itemInfoResolvedBySizeCall_doesNotPopulateSharedFooterCache()
      throws IOException {
    AnalyticsCacheManager realCacheManager =
        new AnalyticsCacheManager(GcsCacheOptions.builder().setFooterCacheEnabled(true).build());
    byte[] v1Data = testData;
    byte[] v2Data = new byte[1000];
    for (int i = 0; i < v2Data.length; i++) {
      v2Data[i] = (byte) ((i + 77) % 256);
    }

    GcsFooterOptimizer firstStreamOptimizer = new GcsFooterOptimizer(readOptions, telemetry);
    firstStreamOptimizer.onOpen(ITEM_ID, realCacheManager);
    AtomicBoolean sizeCalled = new AtomicBoolean(false);
    AtomicInteger v1ReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel v1Source =
        fakeChannelWithData(v1Data, v1ReadCount, /* itemInfo= */ null);
    when(v1Source.size())
        .thenAnswer(
            invocation -> {
              sizeCalled.set(true);
              return (long) v1Data.length;
            });
    when(v1Source.getItemInfo())
        .thenAnswer(invocation -> sizeCalled.get() ? PINNED_ITEM_INFO : null);

    ByteBuffer v1Dst1 = ByteBuffer.allocate(8);
    int v1BytesRead1 = firstStreamOptimizer.read(992, v1Dst1, v1Source);
    ByteBuffer v1Dst2 = ByteBuffer.allocate(10);
    int v1BytesRead2 = firstStreamOptimizer.read(950, v1Dst2, v1Source);

    assertThat(v1BytesRead1).isEqualTo(8);
    assertThat(v1Dst1.array()).isEqualTo(Arrays.copyOfRange(v1Data, 992, 1000));
    assertThat(v1BytesRead2).isEqualTo(10);
    assertThat(v1Dst2.array()).isEqualTo(Arrays.copyOfRange(v1Data, 950, 960));
    assertThat(v1ReadCount.get()).isEqualTo(1);

    GcsFooterOptimizer secondStreamOptimizer = new GcsFooterOptimizer(readOptions, telemetry);
    secondStreamOptimizer.onOpen(PINNED_FILE_INFO, realCacheManager);
    AtomicInteger v2ReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel v2Source =
        fakeChannelWithData(v2Data, v2ReadCount, PINNED_ITEM_INFO);

    ByteBuffer v2Dst = ByteBuffer.allocate(10);
    int v2BytesRead = secondStreamOptimizer.read(990, v2Dst, v2Source);

    assertThat(v2BytesRead).isEqualTo(10);
    assertThat(v2Dst.array()).isEqualTo(Arrays.copyOfRange(v2Data, 990, 1000));
    assertThat(v2ReadCount.get()).isEqualTo(1);
    verify(telemetry, never()).recordMetric(eq(Metric.FOOTER_CACHE_HIT), anyLong(), any());
    verify(telemetry, times(1)).recordMetric(eq(Metric.FOOTER_PREFETCH_HIT), eq(1L), any());
  }

  @Test
  void read_fileSizeUnknown_prePinnedIdResolvedBySizeCall_sharesFooterUnderPinnedId()
      throws IOException {
    optimizer.onOpen(PINNED_ITEM_ID, mockCacheManager);
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any()))
        .thenAnswer(
            invocation ->
                invocation
                    .getArgument(1, AnalyticsCacheManager.FooterLoader.class)
                    .load(PINNED_ITEM_ID));
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource =
        fakeChannel(testData.length, dataReadCount, /* itemInfo= */ null);
    when(mockSource.size()).thenReturn((long) testData.length);

    ByteBuffer dst1 = ByteBuffer.allocate(8);
    int bytesRead1 = optimizer.read(992, dst1, mockSource);
    ByteBuffer dst2 = ByteBuffer.allocate(10);
    int bytesRead2 = optimizer.read(950, dst2, mockSource);

    assertThat(bytesRead1).isEqualTo(8);
    assertThat(dst1.array()).isEqualTo(bytesAt(992, 8));
    assertThat(bytesRead2).isEqualTo(10);
    assertThat(dst2.array()).isEqualTo(bytesAt(950, 10));
    assertThat(dataReadCount.get()).isEqualTo(1);
    verify(mockCacheManager, times(1)).getFooter(eq(PINNED_ITEM_ID), any());
    verify(telemetry, times(1)).recordMetric(eq(Metric.FOOTER_PREFETCH_HIT), eq(1L), any());
  }

  @Test
  void read_fileSizeUnknown_pinnedIdWithConflictingResolvedGeneration_throwsIOException()
      throws IOException {
    optimizer.onOpen(PINNED_ITEM_ID, mockCacheManager);
    GcsItemId conflictingItemId =
        GcsItemId.builder()
            .setBucketName("b")
            .setObjectName("test.parquet")
            .setContentGeneration(8L)
            .build();
    GcsItemInfo conflictingItemInfo =
        GcsItemInfo.builder()
            .setItemId(conflictingItemId)
            .setSize(testData.length)
            .setContentGeneration(8L)
            .build();
    VectoredSeekableByteChannel mockSource = mock(VectoredSeekableByteChannel.class);
    when(mockSource.getItemInfo()).thenReturn(conflictingItemInfo);

    IOException thrown =
        assertThrows(
            IOException.class, () -> optimizer.read(992, ByteBuffer.allocate(8), mockSource));

    assertThat(thrown).hasMessageThat().contains("does not match pinned generation");
    verify(mockCacheManager, never()).getFooter(any(), any());
  }

  @Test
  void onOpen_negativeSentinelFileSize_triggersSizeResolution() throws IOException {
    GcsItemInfo negativeSizeItemInfo =
        GcsItemInfo.builder()
            .setItemId(PINNED_ITEM_ID)
            .setSize(-2L)
            .setContentGeneration(7L)
            .build();
    GcsFileInfo negativeSizeFileInfo =
        PINNED_FILE_INFO.toBuilder().setItemInfo(negativeSizeItemInfo).build();
    optimizer.onOpen(negativeSizeFileInfo, mockCacheManager);
    when(mockCacheManager.getFooter(eq(PINNED_ITEM_ID), any()))
        .thenAnswer(
            invocation ->
                invocation
                    .getArgument(1, AnalyticsCacheManager.FooterLoader.class)
                    .load(PINNED_ITEM_ID));
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource = lazyMetadataChannel(dataReadCount);

    ByteBuffer dst1 = ByteBuffer.allocate(8);
    int bytesRead1 = optimizer.read(992, dst1, mockSource);
    ByteBuffer dst2 = ByteBuffer.allocate(4);
    int bytesRead2 = optimizer.read(900, dst2, mockSource);

    assertThat(bytesRead1).isEqualTo(8);
    assertThat(dst1.array()).isEqualTo(bytesAt(992, 8));
    assertThat(bytesRead2).isEqualTo(4);
    assertThat(dst2.array()).isEqualTo(bytesAt(900, 4));
    assertThat(dataReadCount.get()).isEqualTo(1);
    verify(mockCacheManager).getFooter(eq(PINNED_ITEM_ID), any());
  }

  @Test
  void read_fileSizeUnknown_nonEofSpeculativeReadAndSizeCall_doesNotPopulateSharedFooterCache()
      throws IOException {
    AnalyticsCacheManager realCacheManager =
        new AnalyticsCacheManager(GcsCacheOptions.builder().setFooterCacheEnabled(true).build());
    byte[] v1Data = bytesAt(0, 5000);
    byte[] v2Data = new byte[5000];
    for (int i = 0; i < v2Data.length; i++) {
      v2Data[i] = (byte) ((i + 77) % 256);
    }
    GcsItemInfo pinned5000ItemInfo =
        GcsItemInfo.builder()
            .setItemId(PINNED_ITEM_ID)
            .setSize(5000L)
            .setContentGeneration(7L)
            .build();
    GcsFileInfo pinned5000FileInfo =
        PINNED_FILE_INFO.toBuilder().setItemInfo(pinned5000ItemInfo).build();

    GcsFooterOptimizer firstStreamOptimizer = new GcsFooterOptimizer(readOptions, telemetry);
    firstStreamOptimizer.onOpen(ITEM_ID, realCacheManager);
    AtomicBoolean sizeCalled = new AtomicBoolean(false);
    AtomicInteger v1ReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel v1Source =
        fakeChannelWithData(v1Data, v1ReadCount, /* itemInfo= */ null);
    when(v1Source.size())
        .thenAnswer(
            invocation -> {
              sizeCalled.set(true);
              return (long) v1Data.length;
            });
    when(v1Source.getItemInfo())
        .thenAnswer(invocation -> sizeCalled.get() ? pinned5000ItemInfo : null);

    ByteBuffer v1Dst1 = ByteBuffer.allocate(8);
    int v1BytesRead1 = firstStreamOptimizer.read(4450, v1Dst1, v1Source);
    ByteBuffer v1Dst2 = ByteBuffer.allocate(10);
    int v1BytesRead2 = firstStreamOptimizer.read(4950, v1Dst2, v1Source);
    ByteBuffer v1Dst3 = ByteBuffer.allocate(10);
    int v1BytesRead3 = firstStreamOptimizer.read(4960, v1Dst3, v1Source);

    assertThat(v1BytesRead1).isEqualTo(8);
    assertThat(v1Dst1.array()).isEqualTo(Arrays.copyOfRange(v1Data, 4450, 4458));
    assertThat(v1BytesRead2).isEqualTo(10);
    assertThat(v1Dst2.array()).isEqualTo(Arrays.copyOfRange(v1Data, 4950, 4960));
    assertThat(v1BytesRead3).isEqualTo(10);
    assertThat(v1Dst3.array()).isEqualTo(Arrays.copyOfRange(v1Data, 4960, 4970));
    assertThat(v1ReadCount.get()).isEqualTo(2);
    verify(v1Source, times(1)).size();

    GcsFooterOptimizer secondStreamOptimizer = new GcsFooterOptimizer(readOptions, telemetry);
    secondStreamOptimizer.onOpen(pinned5000FileInfo, realCacheManager);
    AtomicInteger v2ReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel v2Source =
        fakeChannelWithData(v2Data, v2ReadCount, pinned5000ItemInfo);

    ByteBuffer v2Dst = ByteBuffer.allocate(10);
    int v2BytesRead = secondStreamOptimizer.read(4900, v2Dst, v2Source);

    assertThat(v2BytesRead).isEqualTo(10);
    assertThat(v2Dst.array()).isEqualTo(Arrays.copyOfRange(v2Data, 4900, 4910));
    assertThat(v2ReadCount.get()).isEqualTo(1);
    verify(telemetry, never()).recordMetric(eq(Metric.FOOTER_CACHE_HIT), anyLong(), any());
    verify(telemetry, times(1)).recordMetric(eq(Metric.FOOTER_PREFETCH_HIT), eq(1L), any());
  }

  @Test
  void read_knownFileSizeWithNegativeGeneration_bypassesSharedFooterCache() throws IOException {
    GcsItemId negativeGenItemId =
        GcsItemId.builder()
            .setBucketName("b")
            .setObjectName("test.parquet")
            .setContentGeneration(-1L)
            .build();
    GcsItemInfo negativeGenItemInfo =
        GcsItemInfo.builder()
            .setItemId(negativeGenItemId)
            .setSize(testData.length)
            .setContentGeneration(-1L)
            .build();
    GcsFileInfo negativeGenFileInfo =
        FILE_INFO.toBuilder().setItemInfo(negativeGenItemInfo).build();
    optimizer.onOpen(negativeGenFileInfo, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource =
        fakeChannel(testData.length, dataReadCount, negativeGenItemInfo);

    ByteBuffer dst1 = ByteBuffer.allocate(10);
    int bytesRead1 = optimizer.read(990, dst1, mockSource);
    ByteBuffer dst2 = ByteBuffer.allocate(10);
    int bytesRead2 = optimizer.read(950, dst2, mockSource);

    assertThat(bytesRead1).isEqualTo(10);
    assertThat(dst1.array()).isEqualTo(Arrays.copyOfRange(testData, 990, 1000));
    assertThat(bytesRead2).isEqualTo(10);
    assertThat(dst2.array()).isEqualTo(Arrays.copyOfRange(testData, 950, 960));
    assertThat(dataReadCount.get()).isEqualTo(1);
    verify(mockCacheManager, never()).getFooter(any(), any());
    verify(telemetry, never()).recordMetric(eq(Metric.FOOTER_CACHE_HIT), anyLong(), any());
    verify(telemetry, times(1)).recordMetric(eq(Metric.FOOTER_PREFETCH_HIT), eq(1L), any());
  }

  @Test
  void read_fileSizeUnknown_speculativeReadResolvesConflictingPinnedGeneration_throwsIOException()
      throws IOException {
    optimizer.onOpen(PINNED_ITEM_ID, mockCacheManager);
    GcsItemId conflictingItemId =
        GcsItemId.builder()
            .setBucketName("b")
            .setObjectName("test.parquet")
            .setContentGeneration(8L)
            .build();
    GcsItemInfo conflictingItemInfo =
        GcsItemInfo.builder()
            .setItemId(conflictingItemId)
            .setSize(testData.length)
            .setContentGeneration(8L)
            .build();
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource =
        fakeChannel(testData.length, dataReadCount, conflictingItemInfo);

    IOException thrown =
        assertThrows(
            IOException.class, () -> optimizer.read(992, ByteBuffer.allocate(8), mockSource));

    assertThat(thrown).hasMessageThat().contains("does not match pinned generation");
    assertThat(dataReadCount.get()).isEqualTo(1);
    verify(mockCacheManager, never()).getFooter(any(), any());
  }

  @Test
  void read_fileSizeUnknown_negativeItemInfoSizeWithConflictingPinnedGeneration_throwsIOException()
      throws IOException {
    optimizer.onOpen(PINNED_ITEM_ID, mockCacheManager);
    GcsItemId conflictingItemId =
        GcsItemId.builder()
            .setBucketName("b")
            .setObjectName("test.parquet")
            .setContentGeneration(8L)
            .build();
    GcsItemInfo conflictingNegativeSizeItemInfo =
        GcsItemInfo.builder()
            .setItemId(conflictingItemId)
            .setSize(-2L)
            .setContentGeneration(8L)
            .build();
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource =
        fakeChannel(testData.length, dataReadCount, conflictingNegativeSizeItemInfo);

    IOException thrown =
        assertThrows(
            IOException.class, () -> optimizer.read(992, ByteBuffer.allocate(8), mockSource));

    assertThat(thrown).hasMessageThat().contains("does not match pinned generation");
    assertThat(dataReadCount.get()).isEqualTo(1);
    verify(mockCacheManager, never()).getFooter(any(), any());
  }

  @Test
  void read_negativeSourceSizeAfterSpeculativeRead_passesThroughInsteadOfReturningEof()
      throws IOException {
    optimizer.onOpen(ITEM_ID, mockCacheManager);
    AtomicInteger dataReadCount = new AtomicInteger(0);
    VectoredSeekableByteChannel mockSource =
        fakeChannel(testData.length, dataReadCount, /* itemInfo= */ null);
    when(mockSource.size()).thenReturn(-1L);

    int firstBytesRead = optimizer.read(992, ByteBuffer.allocate(8), mockSource);
    int secondBytesRead = optimizer.read(900, ByteBuffer.allocate(10), mockSource);

    assertThat(firstBytesRead).isEqualTo(8);
    assertThat(secondBytesRead).isEqualTo(0);
    verify(mockSource, times(1)).size();
    verify(mockCacheManager, never()).getFooter(any(), any());
  }

  private VectoredSeekableByteChannel lazyMetadataChannel(AtomicInteger dataReadCount)
      throws IOException {
    return fakeChannel(testData.length, dataReadCount, PINNED_ITEM_INFO);
  }

  private VectoredSeekableByteChannel fakeChannel(
      long size, AtomicInteger dataReadCount, GcsItemInfo itemInfo) throws IOException {
    long[] channelPosition = {0};
    VectoredSeekableByteChannel mockSource = mock(VectoredSeekableByteChannel.class);
    when(mockSource.position()).thenAnswer(invocation -> channelPosition[0]);
    when(mockSource.position(anyLong()))
        .thenAnswer(
            invocation -> {
              channelPosition[0] = invocation.getArgument(0);
              return mockSource;
            });
    when(mockSource.getItemInfo())
        .thenAnswer(invocation -> dataReadCount.get() > 0 ? itemInfo : null);
    when(mockSource.read(any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              ByteBuffer dst = invocation.getArgument(0);
              long startPosition = channelPosition[0];
              int length = (int) Math.min(dst.remaining(), size - startPosition);
              if (length <= 0) {
                return -1;
              }
              dataReadCount.incrementAndGet();
              dst.put(bytesAt(startPosition, length));
              channelPosition[0] = startPosition + length;
              return length;
            });

    return mockSource;
  }

  private VectoredSeekableByteChannel fakeChannelWithData(
      byte[] data, AtomicInteger dataReadCount, GcsItemInfo itemInfo) throws IOException {
    long[] channelPosition = {0};
    VectoredSeekableByteChannel mockSource = mock(VectoredSeekableByteChannel.class);
    when(mockSource.position()).thenAnswer(invocation -> channelPosition[0]);
    when(mockSource.position(anyLong()))
        .thenAnswer(
            invocation -> {
              channelPosition[0] = invocation.getArgument(0);
              return mockSource;
            });
    when(mockSource.getItemInfo()).thenReturn(itemInfo);
    when(mockSource.read(any(ByteBuffer.class)))
        .thenAnswer(
            invocation -> {
              ByteBuffer dst = invocation.getArgument(0);
              int startPosition = Math.toIntExact(channelPosition[0]);
              int length = Math.min(dst.remaining(), data.length - startPosition);
              if (length <= 0) {
                return -1;
              }
              dataReadCount.incrementAndGet();
              dst.put(data, startPosition, length);
              channelPosition[0] = startPosition + length;
              return length;
            });

    return mockSource;
  }

  private static byte[] bytesAt(long position, int length) {
    byte[] bytes = new byte[length];
    for (int i = 0; i < length; i++) {
      bytes[i] = (byte) ((position + i) % 256);
    }
    return bytes;
  }
}
