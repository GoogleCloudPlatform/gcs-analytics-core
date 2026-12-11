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

package com.google.cloud.gcs.analyticscore.client;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import com.google.common.collect.ImmutableList;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class AnalyticsCacheManagerTest {

  private static final String BUCKET_NAME = "test-bucket";
  private static final GcsItemId ITEM_ID =
      GcsItemId.builder().setBucketName(BUCKET_NAME).setObjectName("o").build();
  private static final ByteBuffer FOOTER = ByteBuffer.wrap(new byte[] {1, 2, 3});
  private static final long PREFETCH_CACHE_MAX_SIZE_BYTES = 1024;

  private AnalyticsCacheManager manager;

  @BeforeEach
  void setUp() {
    manager =
        new AnalyticsCacheManager(GcsCacheOptions.builder().setFooterCacheEnabled(true).build());
  }

  @Test
  void getFooter_notPresent_computesAndCachesValue() throws IOException {
    AtomicInteger callCount = new AtomicInteger(0);

    ByteBuffer footer =
        manager.getFooter(
            ITEM_ID,
            itemId -> {
              callCount.incrementAndGet();
              return FOOTER.duplicate();
            });
    ByteBuffer secondFooter =
        manager.getFooter(
            ITEM_ID,
            itemId -> {
              callCount.incrementAndGet();
              return ByteBuffer.wrap(new byte[] {4, 5, 6});
            });

    assertThat(footer).isEqualTo(FOOTER);
    assertThat(callCount.get()).isEqualTo(1);
    assertThat(secondFooter).isEqualTo(FOOTER);
    assertThat(secondFooter).isNotSameInstanceAs(FOOTER);
    assertThat(secondFooter.isReadOnly()).isTrue();
  }

  @Test
  void getFooter_loaderThrowsIOException_rethrowsIOException() {
    assertThrows(
        IOException.class,
        () ->
            manager.getFooter(
                ITEM_ID,
                itemId -> {
                  throw new IOException("test-io-exception");
                }));
  }

  @Test
  void getFooter_cacheDisabled_anyKey_callsLoaderEveryTime() throws IOException {
    manager =
        new AnalyticsCacheManager(GcsCacheOptions.builder().setFooterCacheEnabled(false).build());
    AtomicInteger callCount = new AtomicInteger(0);
    AnalyticsCacheManager.FooterLoader loader =
        itemId -> {
          callCount.incrementAndGet();
          return FOOTER.duplicate();
        };

    manager.getFooter(ITEM_ID, loader);
    manager.getFooter(ITEM_ID, loader);

    assertThat(callCount.get()).isEqualTo(2);
  }

  @Test
  void invalidateFooter_cacheDisabled_anyKey_succeeds() {
    manager =
        new AnalyticsCacheManager(GcsCacheOptions.builder().setFooterCacheEnabled(false).build());

    manager.invalidateFooter(ITEM_ID);
  }

  @Test
  void invalidateAll_cacheDisabled_anyKey_succeeds() {
    manager =
        new AnalyticsCacheManager(GcsCacheOptions.builder().setFooterCacheEnabled(false).build());

    manager.invalidateAll();
  }

  @Test
  void invalidateSmallObject_present_removesEntry() throws IOException {
    GcsCacheOptions cacheOptions =
        GcsCacheOptions.builder()
            .setSmallObjectCacheEnabled(true)
            .setSmallObjectCacheMaxSizeBytes(200)
            .build();
    manager = new AnalyticsCacheManager(cacheOptions);
    manager.getSmallObject(ITEM_ID, itemId -> FOOTER.duplicate());

    manager.invalidateSmallObject(ITEM_ID);

    AtomicInteger callCount = new AtomicInteger(0);
    manager.getSmallObject(
        ITEM_ID,
        itemId -> {
          callCount.incrementAndGet();
          return FOOTER.duplicate();
        });

    assertThat(callCount.get()).isEqualTo(1);
  }

  @Test
  void invalidateFooter_present_removesEntry() throws IOException {
    AtomicInteger callCount = new AtomicInteger(0);
    manager.getFooter(ITEM_ID, itemId -> FOOTER.duplicate());

    manager.invalidateFooter(ITEM_ID);

    manager.getFooter(
        ITEM_ID,
        itemId -> {
          callCount.incrementAndGet();
          return FOOTER.duplicate();
        });
    assertThat(callCount.get()).isEqualTo(1);
  }

  @Test
  void invalidateAll_withEntries_clearsCache() throws IOException {
    GcsItemId itemId2 = GcsItemId.builder().setBucketName(BUCKET_NAME).setObjectName("o2").build();
    manager.getFooter(ITEM_ID, itemId -> FOOTER.duplicate());
    manager.getFooter(itemId2, itemId -> ByteBuffer.wrap(new byte[] {2}));
    manager.getBucketProperties(BUCKET_NAME, bucketName -> BucketProperties.create(true, false));
    AtomicInteger callCount = new AtomicInteger(0);

    manager.invalidateAll();

    manager.getFooter(
        ITEM_ID,
        itemId -> {
          callCount.incrementAndGet();
          return FOOTER.duplicate();
        });
    manager.getFooter(
        itemId2,
        itemId -> {
          callCount.incrementAndGet();
          return FOOTER.duplicate();
        });
    manager.getBucketProperties(
        BUCKET_NAME,
        bucketName -> {
          callCount.incrementAndGet();
          return BucketProperties.create(true, false);
        });
    assertThat(callCount.get()).isEqualTo(3);
  }

  @Test
  void getBucketProperties_notPresent_computesAndCachesValue() throws IOException {
    AtomicInteger callCount = new AtomicInteger(0);
    BucketProperties bucketProperties = BucketProperties.create(true, false);

    BucketProperties result1 =
        manager.getBucketProperties(
            BUCKET_NAME,
            bucketName -> {
              callCount.incrementAndGet();
              return bucketProperties;
            });
    BucketProperties result2 =
        manager.getBucketProperties(
            BUCKET_NAME,
            bucketName -> {
              callCount.incrementAndGet();
              return BucketProperties.create(false, false);
            });

    assertThat(result1).isEqualTo(bucketProperties);
    assertThat(result2).isEqualTo(bucketProperties);
    assertThat(callCount.get()).isEqualTo(1);
  }

  @Test
  void getBucketProperties_loaderThrowsIOException_rethrowsIOException() {
    assertThrows(
        IOException.class,
        () ->
            manager.getBucketProperties(
                BUCKET_NAME,
                bucketName -> {
                  throw new IOException("test-io-exception");
                }));
  }

  @Test
  void invalidateBucketProperties_present_removesEntry() throws IOException {
    AtomicInteger callCount = new AtomicInteger(0);
    manager.getBucketProperties(BUCKET_NAME, bucketName -> BucketProperties.create(true, false));

    manager.invalidateBucketProperties(BUCKET_NAME);
    manager.getBucketProperties(
        BUCKET_NAME,
        bucketName -> {
          callCount.incrementAndGet();
          return BucketProperties.create(true, false);
        });

    assertThat(callCount.get()).isEqualTo(1);
  }

  @Test
  void getFooter_notCached_returnsEmpty() {
    assertThat(manager.getFooter(ITEM_ID)).isEmpty();
  }

  @Test
  void getFooter_cached_returnsReadOnlyBuffer() throws IOException {
    manager.getFooter(ITEM_ID, itemId -> FOOTER.duplicate());

    Optional<ByteBuffer> cached = manager.getFooter(ITEM_ID);

    assertThat(cached).isPresent();
    assertThat(cached.get()).isEqualTo(FOOTER);
    assertThat(cached.get().isReadOnly()).isTrue();
  }

  @Test
  void getFooter_cacheDisabled_returnsEmpty() throws IOException {
    manager =
        new AnalyticsCacheManager(GcsCacheOptions.builder().setFooterCacheEnabled(false).build());
    manager.getFooter(ITEM_ID, itemId -> FOOTER.duplicate());

    assertThat(manager.getFooter(ITEM_ID)).isEmpty();
  }

  @Test
  void getFooter_nullItemId_throwsNullPointerException() {
    assertThrows(NullPointerException.class, () -> manager.getFooter(null));
  }

  @Test
  void getPrefetchBufferCache_prefetchDisabled_returnsEmpty() {
    Optional<PrefetchBufferCache> bufferCache = manager.getPrefetchBufferCache();

    assertThat(bufferCache).isEmpty();
  }

  @Test
  void getSchemaAccessHistory_prefetchDisabled_returnsEmpty() {
    Optional<SchemaAccessHistory> accessHistory = manager.getSchemaAccessHistory();

    assertThat(accessHistory).isEmpty();
  }

  @Test
  void getPrefetchBufferCache_prefetchEnabled_returnsCacheWithConfiguredSize() {
    AnalyticsCacheManager prefetchManager = newPrefetchEnabledManager();

    long maxSizeBytes = prefetchManager.getPrefetchBufferCache().get().getMaxSizeBytes();

    assertThat(maxSizeBytes).isEqualTo(PREFETCH_CACHE_MAX_SIZE_BYTES);
  }

  @Test
  void getSchemaAccessHistory_prefetchEnabled_returnsHistory() {
    AnalyticsCacheManager prefetchManager = newPrefetchEnabledManager();

    Optional<SchemaAccessHistory> accessHistory = prefetchManager.getSchemaAccessHistory();

    assertThat(accessHistory).isPresent();
  }

  @Test
  void getFooter_prefetchEnabledAndFooterCacheDisabled_cachesFooter() throws IOException {
    AnalyticsCacheManager prefetchManager = newPrefetchEnabledManager();
    ByteBuffer unusedFooter = prefetchManager.getFooter(ITEM_ID, itemId -> FOOTER.duplicate());

    Optional<ByteBuffer> cachedFooter = prefetchManager.getFooter(ITEM_ID);

    assertThat(cachedFooter).hasValue(FOOTER);
  }

  @Test
  void constructor_prefetchEnabledWithZeroFooterCacheSize_throwsIllegalArgumentException() {
    GcsCacheOptions cacheOptions =
        GcsCacheOptions.builder()
            .setFooterCacheEnabled(false)
            .setFooterCacheMaxSizeBytes(0)
            .build();
    GcsPrefetchOptions prefetchOptions = GcsPrefetchOptions.builder().setEnabled(true).build();
    Telemetry telemetry = new Telemetry(ImmutableList.of());

    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () -> new AnalyticsCacheManager(cacheOptions, prefetchOptions, telemetry));

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("footerCacheMaxSizeBytes must be positive when prefetch is enabled");
  }

  @Test
  void invalidateAll_prefetchEnabled_clearsSchemaAccessHistory() {
    AnalyticsCacheManager prefetchManager = newPrefetchEnabledManager();
    SchemaAccessHistory accessHistory = prefetchManager.getSchemaAccessHistory().get();
    accessHistory.recordDataAccess(/* schemaFingerprint= */ 1L, "column");

    prefetchManager.invalidateAll();

    assertThat(accessHistory.getDataColumns(/* schemaFingerprint= */ 1L)).isEmpty();
  }

  @Test
  void invalidateAll_prefetchEnabled_clearsPrefetchedRanges() {
    AnalyticsCacheManager prefetchManager = newPrefetchEnabledManager();
    PrefetchBufferCache bufferCache = prefetchManager.getPrefetchBufferCache().get();
    PrefetchBufferCache.RegisteredStream stream = bufferCache.registerStream(ITEM_ID);
    boolean unusedRegistered =
        stream.registerRange(
            /* startOffset= */ 0, /* length= */ 4, new CompletableFuture<>(), () -> {});

    prefetchManager.invalidateAll();

    assertThat(stream.isCovered(/* offset= */ 0, /* length= */ 4)).isFalse();
  }

  private static AnalyticsCacheManager newPrefetchEnabledManager() {
    return new AnalyticsCacheManager(
        GcsCacheOptions.builder().setFooterCacheEnabled(false).build(),
        GcsPrefetchOptions.builder()
            .setEnabled(true)
            .setBufferCacheMaxSizeBytes(PREFETCH_CACHE_MAX_SIZE_BYTES)
            .build(),
        new Telemetry(ImmutableList.of()));
  }
}
