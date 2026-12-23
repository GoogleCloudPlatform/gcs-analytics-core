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

/**
 * A {@link FormatOptimizer} that buffers small objects in memory to serve sequential and vectored
 * reads without extra requests.
 *
 * <p>Cross-stream caching in {@link AnalyticsCacheManager} requires a positive {@link
 * GcsItemId#getContentGeneration()} pinned when the channel is opened. Channels opened without a
 * positive content generation keep the buffered object local to that read channel.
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

  @Override
  public boolean isApplicable(GcsFileInfo fileInfo) {
    long size = fileInfo.getItemInfo().getSize();
    int threshold = readOptions.getSmallObjectCacheThresholdBytes();
    return cacheOptions.isSmallObjectCacheEnabled()
        && threshold > 0
        && size >= 0
        && size <= threshold
        && DataFileExtensions.hasAnyExtension(
            fileInfo.getItemInfo().getItemId().getObjectName(), DATA_FILE_EXTENSIONS);
  }

  private static boolean hasPinnedGeneration(GcsItemId itemId) {
    return itemId != null && itemId.getContentGeneration().filter(gen -> gen > 0L).isPresent();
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

  private boolean isDisabledForStream() {
    int threshold = readOptions.getSmallObjectCacheThresholdBytes();
    return cacheBypassed || threshold <= 0 || fileSize < 0 || fileSize > threshold;
  }

  @Override
  public int read(long position, ByteBuffer dst, VectoredSeekableByteChannel source)
      throws IOException {
    if (isDisabledForStream()) {
      return 0;
    }

    if (position < 0 || position >= fileSize) {
      return -1;
    }

    if (localCachedBuffer == null) {
      if (!hasPinnedGeneration(currentItemId)) {
        ByteBuffer candidate;
        try {
          candidate = ensureCached(source, /* requirePinnedSourceMatch= */ false);
        } catch (SourceMetadataMismatchException e) {
          cacheBypassed = true;
          return 0;
        }
        if (candidate.limit() != fileSize) {
          cacheBypassed = true;
          return 0;
        }
        localCachedBuffer = candidate.asReadOnlyBuffer();
        telemetry.recordMetric(Metric.SMALL_OBJECT_CACHE_MISS, 1L, Collections.emptyMap());
      } else {
        AtomicBoolean isMiss = new AtomicBoolean(false);
        ByteBuffer candidate;
        try {
          candidate =
              cacheManager.getSmallObject(
                  currentItemId,
                  itemId -> {
                    isMiss.set(true);
                    return ensureCached(source, /* requirePinnedSourceMatch= */ true);
                  });
        } catch (SourceMetadataMismatchException e) {
          cacheBypassed = true;
          return 0;
        }
        if (candidate == null || candidate.limit() != fileSize) {
          cacheBypassed = true;
          return 0;
        }
        localCachedBuffer = candidate;
        telemetry.recordMetric(
            isMiss.get() ? Metric.SMALL_OBJECT_CACHE_MISS : Metric.SMALL_OBJECT_CACHE_HIT,
            1L,
            Collections.emptyMap());
      }
    }

    return serveFromCache(position, dst, localCachedBuffer);
  }

  @Override
  public List<GcsObjectRange> readVectored(
      List<GcsObjectRange> ranges, IntFunction<ByteBuffer> allocate) throws IOException {
    if (isDisabledForStream()) {
      return ranges;
    }

    boolean pinned = hasPinnedGeneration(currentItemId);
    ByteBuffer cachedBuffer = localCachedBuffer;
    if (cachedBuffer == null) {
      if (!pinned) {
        return ranges;
      }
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
      if (cachedBuffer == null || cachedBuffer.limit() != fileSize) {
        cacheBypassed = true;
        return ranges;
      }
      localCachedBuffer = cachedBuffer;
    }

    if (pinned) {
      telemetry.recordMetric(Metric.SMALL_OBJECT_CACHE_HIT, ranges.size(), Collections.emptyMap());
    }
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
      if (dest.remaining() < range.getLength()) {
        range
            .getByteBufferFuture()
            .completeExceptionally(
                new IllegalArgumentException(
                    String.format(
                        "Allocated buffer has %d bytes remaining, but %d bytes are required for"
                            + " range: %s",
                        dest.remaining(), range.getLength(), range)));
        continue;
      }
      int startPosition = dest.position();
      dest.limit(startPosition + range.getLength());
      int bytesRead = serveFromCache(range.getOffset(), dest, cachedBuffer);
      if (bytesRead < range.getLength()) {
        range
            .getByteBufferFuture()
            .completeExceptionally(
                new EOFException(
                    String.format("Error while populating range: %s, unexpected EOF", range)));
      } else {
        dest.limit(startPosition + bytesRead);
        dest.position(startPosition);
        range.getByteBufferFuture().complete(dest);
      }
    }
    return Collections.emptyList();
  }

  private ByteBuffer ensureCached(
      VectoredSeekableByteChannel source, boolean requirePinnedSourceMatch) throws IOException {
    validateSourceMetadata(source, requirePinnedSourceMatch);
    ByteBuffer buffer = ByteBuffer.allocate(Math.toIntExact(fileSize));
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

  private void validateSourceMetadata(
      VectoredSeekableByteChannel source, boolean requirePinnedSourceMatch)
      throws SourceMetadataMismatchException {
    GcsItemInfo sourceInfo = source.getItemInfo();
    if (requirePinnedSourceMatch) {
      if (sourceInfo == null
          || !currentItemId.equals(sourceInfo.getItemId())
          || (sourceInfo.getContentGeneration().isPresent()
              && !currentItemId.getContentGeneration().equals(sourceInfo.getContentGeneration()))
          || sourceInfo.getSize() != fileSize) {
        throw new SourceMetadataMismatchException(
            String.format(
                "Source metadata mismatch for %s (expected size=%d, got itemInfo=%s)",
                currentItemId, fileSize, sourceInfo));
      }
      return;
    }
    if (sourceInfo != null) {
      if ((sourceInfo.getSize() >= 0 && sourceInfo.getSize() != fileSize)
          || !currentItemId.getBucketName().equals(sourceInfo.getItemId().getBucketName())
          || !currentItemId.getObjectName().equals(sourceInfo.getItemId().getObjectName())) {
        throw new SourceMetadataMismatchException(
            String.format(
                "Source metadata mismatch for %s (expected size=%d, got itemInfo=%s)",
                currentItemId, fileSize, sourceInfo));
      }
    }
  }

  private int serveFromCache(long currPosition, ByteBuffer buffer, ByteBuffer cachedBuffer) {
    if (currPosition < 0 || currPosition >= fileSize || currPosition >= cachedBuffer.limit()) {
      return -1;
    }
    ByteBuffer cacheView = cachedBuffer.duplicate();
    cacheView.position(Math.toIntExact(currPosition));
    int bytesToRead = Math.min(buffer.remaining(), cacheView.remaining());
    cacheView.limit(cacheView.position() + bytesToRead);
    buffer.put(cacheView);
    return bytesToRead;
  }

  private static final class SourceMetadataMismatchException extends IOException {
    SourceMetadataMismatchException(String message) {
      super(message);
    }
  }
}
