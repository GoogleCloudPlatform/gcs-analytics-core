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

import static com.google.common.base.Preconditions.checkNotNull;

import com.google.cloud.gcs.analyticscore.client.AnalyticsCacheManager;
import com.google.cloud.gcs.analyticscore.client.GcsCacheOptions;
import com.google.cloud.gcs.analyticscore.client.GcsFileInfo;
import com.google.cloud.gcs.analyticscore.client.GcsItemId;
import com.google.cloud.gcs.analyticscore.client.GcsItemInfo;
import com.google.cloud.gcs.analyticscore.client.GcsObjectRange;
import com.google.cloud.gcs.analyticscore.client.GcsReadOptions;
import com.google.cloud.gcs.analyticscore.client.VectoredSeekableByteChannel;
import com.google.cloud.gcs.analyticscore.common.GcsAnalyticsCoreTelemetryConstants.Metric;
import com.google.cloud.gcs.analyticscore.common.telemetry.Telemetry;
import com.google.common.collect.ImmutableList;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntFunction;
import javax.annotation.Nullable;

/**
 * A {@link FormatOptimizer} that caches and serves small objects in a private buffer.
 *
 * <p>Shared small-object caching applies only when the opened {@link GcsFileInfo} carries a
 * positive {@code contentGeneration} ({@code > 0L}) on its {@link GcsItemId}, a non-negative size
 * within the configured threshold, and a supported data file extension. Opens without a positive
 * {@code contentGeneration} (including caller-constructed {@link GcsFileInfo} instances without a
 * generation) bypass the shared cache and read directly through the delegate channel without
 * touching {@link AnalyticsCacheManager}.
 */
public class SmallObjectOptimizer implements FormatOptimizer {

  private static final ImmutableList<String> DATA_FILE_EXTENSIONS =
      ImmutableList.of(".parquet", ".orc");

  private final GcsCacheOptions cacheOptions;
  private final GcsReadOptions readOptions;
  private final Telemetry telemetry;

  private AnalyticsCacheManager cacheManager;
  private GcsItemId currentItemId;
  private long fileSize = -1;
  private ByteBuffer localCachedBuffer;
  private boolean cacheBypassed;

  public SmallObjectOptimizer(
      GcsCacheOptions cacheOptions, GcsReadOptions readOptions, Telemetry telemetry) {
    this.cacheOptions = checkNotNull(cacheOptions, "cacheOptions cannot be null");
    this.readOptions = checkNotNull(readOptions, "readOptions cannot be null");
    this.telemetry = checkNotNull(telemetry, "telemetry cannot be null");
  }

  @Override
  public boolean isApplicable(GcsItemId itemId) {
    return false; // File size is required to determine applicability
  }

  /**
   * Returns whether small-object caching applies to {@code fileInfo}. Requires small-object caching
   * to be enabled, a non-negative size within the configured threshold, a positive {@code
   * contentGeneration} ({@code > 0L}) on {@code fileInfo.getItemInfo().getItemId()}, and a
   * supported data file extension.
   */
  @Override
  public boolean isApplicable(GcsFileInfo fileInfo) {
    long size = fileInfo.getItemInfo().getSize();
    GcsItemId itemId = fileInfo.getItemInfo().getItemId();
    return cacheOptions.isSmallObjectCacheEnabled()
        && size >= 0
        && size <= readOptions.getSmallObjectCacheThresholdBytes()
        && hasPinnedGeneration(itemId)
        && DataFileExtensions.hasAnyExtension(itemId.getObjectName(), DATA_FILE_EXTENSIONS);
  }

  private static boolean hasPinnedGeneration(GcsItemId itemId) {
    return itemId.getContentGeneration().filter(gen -> gen > 0L).isPresent();
  }

  @Override
  public void onOpen(GcsItemId itemId, AnalyticsCacheManager cacheManager) {
    this.currentItemId = itemId;
    this.cacheManager = cacheManager;
    this.fileSize = -1;
    this.localCachedBuffer = null;
    this.cacheBypassed = false;
  }

  @Override
  public void onOpen(GcsFileInfo fileInfo, AnalyticsCacheManager cacheManager) {
    this.currentItemId = fileInfo.getItemInfo().getItemId();
    this.cacheManager = cacheManager;
    this.fileSize = fileInfo.getItemInfo().getSize();
    this.localCachedBuffer = null;
    this.cacheBypassed = false;
  }

  @Override
  public int read(long position, ByteBuffer dst, VectoredSeekableByteChannel source)
      throws IOException {
    if (cacheBypassed
        || fileSize < 0
        || fileSize > readOptions.getSmallObjectCacheThresholdBytes()
        || !hasPinnedGeneration(currentItemId)) {
      return 0;
    }

    if (position >= fileSize) {
      return -1;
    }

    if (localCachedBuffer == null) {
      AtomicBoolean isMiss = new AtomicBoolean(false);
      ByteBuffer candidate;
      try {
        candidate =
            cacheManager.getSmallObject(
                currentItemId,
                itemId -> {
                  isMiss.set(true);
                  return ensureCached(source);
                });
      } catch (SourceMetadataMismatchException e) {
        cacheBypassed = true;
        return 0;
      }
      if (candidate.limit() != fileSize) {
        cacheBypassed = true;
        return 0;
      }
      localCachedBuffer = candidate;

      telemetry.recordMetric(
          isMiss.get() ? Metric.SMALL_OBJECT_CACHE_MISS : Metric.SMALL_OBJECT_CACHE_HIT,
          1L,
          Collections.emptyMap());
    }

    return serveFromCache(position, dst, localCachedBuffer);
  }

  @Override
  public List<GcsObjectRange> readVectored(
      List<GcsObjectRange> ranges, IntFunction<ByteBuffer> allocate) throws IOException {
    if (cacheBypassed
        || fileSize < 0
        || fileSize > readOptions.getSmallObjectCacheThresholdBytes()
        || !hasPinnedGeneration(currentItemId)) {
      return ranges;
    }

    ByteBuffer cachedBuffer;
    try {
      cachedBuffer =
          cacheManager.getSmallObject(
              currentItemId,
              id -> {
                throw new IOException("Cache miss during vectored read");
              });
    } catch (IOException e) {
      return ranges; // Cannot satisfy yet
    }

    if (cachedBuffer.limit() != fileSize) {
      cacheBypassed = true;
      return ranges;
    }

    telemetry.recordMetric(Metric.SMALL_OBJECT_CACHE_HIT, ranges.size(), Collections.emptyMap());
    for (GcsObjectRange range : ranges) {
      if (range.getOffset() < 0) {
        range
            .getByteBufferFuture()
            .completeExceptionally(
                new EOFException(
                    String.format(
                        "Invalid seek offset: position value (%d) must be >= 0 for '%s'",
                        range.getOffset(), currentItemId)));
        continue;
      }
      if (range.getLength() < 0) {
        range
            .getByteBufferFuture()
            .completeExceptionally(
                new IllegalArgumentException(
                    String.format(
                        "Invalid range length: length value (%d) must be >= 0 for '%s'",
                        range.getLength(), currentItemId)));
        continue;
      }
      if (range.getLength() == 0) {
        range.getByteBufferFuture().complete(ByteBuffer.allocate(0));
        continue;
      }
      ByteBuffer dest = allocate.apply(range.getLength());
      if (dest == null) {
        range
            .getByteBufferFuture()
            .completeExceptionally(
                new IllegalArgumentException(
                    String.format("Buffer allocation returned null for range: %s", range)));
        continue;
      }
      int bytesRead = serveFromCache(range.getOffset(), dest, cachedBuffer);
      if (bytesRead < range.getLength()) {
        range
            .getByteBufferFuture()
            .completeExceptionally(
                new EOFException(
                    String.format("Error while populating range: %s, unexpected EOF", range)));
      } else {
        dest.flip();
        range.getByteBufferFuture().complete(dest);
      }
    }
    return Collections.emptyList();
  }

  private ByteBuffer ensureCached(VectoredSeekableByteChannel source) throws IOException {
    if (!matchesCurrentItemInfo(source.getItemInfo())) {
      throw new SourceMetadataMismatchException();
    }
    ByteBuffer buffer = ByteBuffer.allocate((int) fileSize);
    long originalPosition = source.position();
    try {
      source.position(0);
      while (buffer.hasRemaining()) {
        if (source.read(buffer) == -1) {
          throw new IOException("Unexpected EOF encountered while reading small object.");
        }
      }
      buffer.flip();
      return buffer;
    } finally {
      source.position(originalPosition);
    }
  }

  private boolean matchesCurrentItemInfo(@Nullable GcsItemInfo sourceInfo) {
    return sourceInfo != null
        && sourceInfo.getSize() == fileSize
        && currentItemId.equals(sourceInfo.getItemId())
        && (sourceInfo.getContentGeneration().isEmpty()
            || sourceInfo.getContentGeneration().equals(currentItemId.getContentGeneration()));
  }

  private int serveFromCache(long currPosition, ByteBuffer buffer, ByteBuffer cachedBuffer) {
    if (currPosition >= fileSize) {
      return -1;
    }
    ByteBuffer cacheView = cachedBuffer.duplicate();
    cacheView.position(Math.toIntExact(currPosition));
    int bytesToRead = Math.min(buffer.remaining(), cacheView.remaining());
    cacheView.limit(cacheView.position() + bytesToRead);
    buffer.put(cacheView);
    return bytesToRead;
  }

  private static final class SourceMetadataMismatchException extends IOException {}
}
