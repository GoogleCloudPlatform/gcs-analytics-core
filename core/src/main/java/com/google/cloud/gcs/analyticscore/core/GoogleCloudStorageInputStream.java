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
package com.google.cloud.gcs.analyticscore.core;

import static com.google.common.base.Preconditions.*;

import com.google.cloud.gcs.analyticscore.client.*;
import com.google.cloud.gcs.analyticscore.common.GcsAnalyticsCoreTelemetryConstants.Attribute;
import com.google.cloud.gcs.analyticscore.common.GcsAnalyticsCoreTelemetryConstants.Metric;
import com.google.cloud.gcs.analyticscore.common.GcsAnalyticsCoreTelemetryConstants.Operation;
import com.google.cloud.gcs.analyticscore.core.channel.SmartReadChannel;
import com.google.cloud.gcs.analyticscore.core.optimizer.GcsFooterOptimizer;
import com.google.cloud.gcs.analyticscore.core.optimizer.SmallObjectOptimizer;
import com.google.cloud.gcs.analyticscore.core.prefetch.PredictivePrefetchOptimizer;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import java.io.EOFException;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.function.IntFunction;
import javax.annotation.Nonnull;

/** This is a seekable input stream for GCS objects. It is backed by a GcsFileSystem instance. */
public class GoogleCloudStorageInputStream extends SeekableInputStream {
  private static final ImmutableMap<String, String> COMMON_ATTRIBUTES =
      ImmutableMap.of(Attribute.CLASS_NAME.name(), GoogleCloudStorageInputStream.class.getName());

  // Used for single-byte reads to avoid repeated allocation.
  private final ByteBuffer singleByteBuffer = ByteBuffer.wrap(new byte[1]);

  private final GcsFileSystem gcsFileSystem;
  private final VectoredSeekableByteChannel channel;
  private long position;
  private final URI gcsPath;

  private volatile boolean closed;

  private volatile GcsItemId gcsItemId;
  private volatile GcsFileInfo gcsFileInfo;

  public static GoogleCloudStorageInputStream create(
      GcsFileSystem gcsFileSystem, GcsFileInfo gcsFileInfo) throws IOException {
    checkState(gcsFileInfo != null, "GcsFileInfo shouldn't be null");
    VectoredSeekableByteChannel channel =
        openStreamChannel(gcsFileSystem, gcsFileInfo.getItemInfo().getItemId(), gcsFileInfo);
    return new GoogleCloudStorageInputStream(gcsFileSystem, channel, gcsFileInfo);
  }

  public static GoogleCloudStorageInputStream create(GcsFileSystem gcsFileSystem, URI path)
      throws IOException {
    checkState(gcsFileSystem != null, "GcsFileSystem shouldn't be null");
    GcsFileInfo fileInfo = gcsFileSystem.getFileInfoObject(path);
    return create(gcsFileSystem, fileInfo);
  }

  public static GoogleCloudStorageInputStream create(GcsFileSystem gcsFileSystem, GcsItemId itemId)
      throws IOException {
    checkState(gcsFileSystem != null, "GcsFileSystem shouldn't be null");
    VectoredSeekableByteChannel channel = openStreamChannel(gcsFileSystem, itemId, null);
    return new GoogleCloudStorageInputStream(gcsFileSystem, channel, itemId);
  }

  private GoogleCloudStorageInputStream(
      @Nonnull GcsFileSystem gcsFileSystem,
      @Nonnull VectoredSeekableByteChannel channel,
      @Nonnull GcsFileInfo gcsFileInfo) {
    this(gcsFileSystem, channel, gcsFileInfo.getUri(), gcsFileInfo.getItemInfo().getItemId());
    this.gcsFileInfo = gcsFileInfo;
  }

  private GoogleCloudStorageInputStream(
      @Nonnull GcsFileSystem gcsFileSystem,
      @Nonnull VectoredSeekableByteChannel channel,
      @Nonnull GcsItemId itemId) {
    this(gcsFileSystem, channel, itemId.toUri(), itemId);
  }

  private GoogleCloudStorageInputStream(
      @Nonnull GcsFileSystem gcsFileSystem,
      @Nonnull VectoredSeekableByteChannel channel,
      @Nonnull URI gcsPath,
      @Nonnull GcsItemId itemId) {
    this.gcsFileSystem = gcsFileSystem;
    this.channel = channel;
    this.gcsPath = checkNotNull(gcsPath, "gcsPath shouldn't be null");
    this.position = 0;
    this.gcsItemId = checkNotNull(itemId, "gcsItemId shouldn't be null");
  }

  @Override
  public long getPos() {
    return position;
  }

  @VisibleForTesting
  long size() throws IOException {
    checkNotClosed("Cannot get size: already closed");
    if (gcsFileInfo != null) {
      return gcsFileInfo.getItemInfo().getSize();
    }
    long size = channel.size();
    adoptResolvedItemInfo(channel);
    return size;
  }

  private void adoptResolvedItemInfo(VectoredSeekableByteChannel source) {
    if (gcsFileInfo != null) {
      return;
    }
    GcsItemInfo resolvedItemInfo = source.getItemInfo();
    if (resolvedItemInfo == null || resolvedItemInfo.getSize() < 0) {
      return;
    }
    synchronized (this) {
      if (gcsFileInfo != null) {
        return;
      }
      gcsItemId = resolvedItemInfo.getItemId();
      gcsFileInfo =
          GcsFileInfo.builder()
              .setItemInfo(resolvedItemInfo)
              .setUri(gcsPath)
              .setAttributes(ImmutableMap.of())
              .build();
    }
  }

  @Override
  public void seek(long newPos) throws IOException {
    gcsFileSystem
        .getTelemetry()
        .measure(
            Operation.SEEK.name(),
            Metric.SEEK_DURATION,
            COMMON_ATTRIBUTES,
            recorder -> {
              checkArgument(newPos >= 0, "position can't be negative: %s", newPos);
              checkNotClosed("Cannot seek: already closed");
              recorder.record(
                  Metric.SEEK_DISTANCE, Math.abs(newPos - position), Collections.emptyMap());
              position = newPos;
              channel.position(newPos);
              return null;
            });
  }

  @Override
  public int read() throws IOException {
    checkNotClosed("Cannot read: already closed");
    // Delegate to the byte array read method.
    int bytesRead = read(singleByteBuffer.array(), 0, 1);
    if (bytesRead == -1) {
      return -1;
    }

    return singleByteBuffer.array()[0] & 0xFF;
  }

  @Override
  public int read(ByteBuffer byteBuffer) throws IOException {
    return gcsFileSystem
        .getTelemetry()
        .measure(
            Operation.READ.name(),
            Metric.READ_DURATION,
            COMMON_ATTRIBUTES,
            recorder -> {
              checkNotClosed("Cannot read: already closed");
              long channelPosition = channel.position();
              checkState(
                  channelPosition == position,
                  "Channel position (%s) and stream position (%s) should be the same",
                  channelPosition,
                  position);

              int bytesRead = channel.read(byteBuffer);
              adoptResolvedItemInfo(channel);
              if (bytesRead > 0) {
                position += bytesRead;
                recorder.record(Metric.READ_BYTES, bytesRead, Collections.emptyMap());
              }
              return bytesRead;
            });
  }

  @Override
  public int read(@Nonnull byte[] buffer, int offset, int length) throws IOException {
    checkNotClosed("Cannot read: already closed");
    checkNotNull(buffer, "buffer must not be null");

    if (offset < 0 || length < 0 || length > buffer.length - offset) {
      throw new IndexOutOfBoundsException();
    }
    if (length == 0) {
      return 0;
    }
    return read(ByteBuffer.wrap(buffer, offset, length));
  }

  @Override
  public void close() throws IOException {
    gcsFileSystem
        .getTelemetry()
        .measure(
            Operation.READ_CLOSE.name(),
            Metric.READ_CLOSE_DURATION,
            COMMON_ATTRIBUTES,
            recorder -> {
              if (!closed) {
                closed = true;
                channel.close();
              }
              return null;
            });
  }

  private void checkNotClosed(String msg) throws IOException {
    if (closed) {
      throw new IOException(gcsPath + ": " + msg);
    }
  }

  @Override
  public void readFully(long position, byte[] buffer, int offset, int length) throws IOException {
    gcsFileSystem
        .getTelemetry()
        .measure(
            Operation.READ_FULLY.name(),
            Metric.READ_DURATION,
            COMMON_ATTRIBUTES,
            recorder -> {
              adoptResolvedItemInfo(channel);
              try (VectoredSeekableByteChannel byteChannel =
                  openPositionalChannel(gcsFileSystem, gcsItemId, gcsFileInfo)) {
                byteChannel.position(position);
                int numberOfBytesRead =
                    Math.max(
                        0, readUntilFull(byteChannel, ByteBuffer.wrap(buffer, offset, length)));
                adoptResolvedItemInfo(byteChannel);
                if (numberOfBytesRead < length) {
                  throw new EOFException(
                      "Reached the end of stream with "
                          + (length - numberOfBytesRead)
                          + " bytes left to read");
                }
                recorder.record(Metric.READ_BYTES, numberOfBytesRead, Collections.emptyMap());
              }
              return null;
            });
  }

  @Override
  public int readTail(byte[] buffer, int offset, int length) throws IOException {
    return gcsFileSystem
        .getTelemetry()
        .measure(
            Operation.READ_TAIL.name(),
            Metric.READ_DURATION,
            COMMON_ATTRIBUTES,
            recorder -> {
              long size = size();
              try (VectoredSeekableByteChannel byteChannel =
                  openPositionalChannel(gcsFileSystem, gcsItemId, gcsFileInfo)) {
                long startPosition = Math.max(0, size - length);
                byteChannel.position(startPosition);
                int bytesRead = readUntilFull(byteChannel, ByteBuffer.wrap(buffer, offset, length));
                if (bytesRead > 0) {
                  recorder.record(Metric.READ_BYTES, bytesRead, Collections.emptyMap());
                }
                return bytesRead;
              }
            });
  }

  @Override
  public void readVectored(List<GcsObjectRange> fileRanges, IntFunction<ByteBuffer> alloc)
      throws IOException {
    channel.readVectored(fileRanges, alloc);
  }

  /**
   * Reads until {@code dst} is full or the channel has no more bytes, because a channel may return
   * fewer bytes than asked.
   *
   * @return the number of bytes read, or -1 if the channel was at the end of the stream
   */
  private static int readUntilFull(VectoredSeekableByteChannel channel, ByteBuffer dst)
      throws IOException {
    int length = dst.remaining();
    int totalBytesRead = 0;
    while (totalBytesRead < length) {
      int bytesRead = channel.read(dst);
      if (bytesRead < 0) {
        return totalBytesRead == 0 ? bytesRead : totalBytesRead;
      }
      totalBytesRead += bytesRead;
    }
    return totalBytesRead;
  }

  private static VectoredSeekableByteChannel openStreamChannel(
      GcsFileSystem gcsFileSystem, GcsItemId gcsItemId, GcsFileInfo gcsFileInfo)
      throws IOException {
    GcsReadOptions readOptions =
        gcsFileSystem.getFileSystemOptions().getGcsClientOptions().getGcsReadOptions();
    Optional<PredictivePrefetchOptimizer> prefetchOptimizer =
        createPrefetchOptimizer(gcsFileSystem.getCacheManager(), readOptions);
    return openReadChannel(
        gcsFileSystem,
        gcsItemId,
        gcsFileInfo,
        readOptions,
        /* includeSmallObjectOptimizer= */ true,
        prefetchOptimizer);
  }

  /**
   * Opens a short-lived channel for {@link #readFully} and {@link #readTail} without predictive
   * prefetching, because closing the channel immediately cancels prefetches and would record a
   * single dictionary-page read as a dictionary filter in schema history. {@link
   * SmallObjectOptimizer} is also omitted when no positive {@code contentGeneration} is pinned so
   * one-shot positional reads do not download and discard the whole object.
   */
  private static VectoredSeekableByteChannel openPositionalChannel(
      GcsFileSystem gcsFileSystem, GcsItemId gcsItemId, GcsFileInfo gcsFileInfo)
      throws IOException {
    GcsReadOptions readOptions =
        gcsFileSystem.getFileSystemOptions().getGcsClientOptions().getGcsReadOptions();
    GcsItemId effectiveItemId =
        gcsFileInfo != null ? gcsFileInfo.getItemInfo().getItemId() : gcsItemId;
    return openReadChannel(
        gcsFileSystem,
        gcsItemId,
        gcsFileInfo,
        readOptions,
        hasPinnedGeneration(effectiveItemId),
        Optional.empty());
  }

  private static boolean hasPinnedGeneration(GcsItemId itemId) {
    Optional<Long> generation = itemId.getContentGeneration();
    return generation.isPresent() && generation.get() > 0L;
  }

  private static VectoredSeekableByteChannel openReadChannel(
      GcsFileSystem gcsFileSystem,
      GcsItemId gcsItemId,
      GcsFileInfo gcsFileInfo,
      GcsReadOptions readOptions,
      boolean includeSmallObjectOptimizer,
      Optional<PredictivePrefetchOptimizer> prefetchOptimizer)
      throws IOException {
    return gcsFileSystem
        .getTelemetry()
        .measure(
            Operation.OPEN.name(),
            Metric.OPEN_DURATION,
            COMMON_ATTRIBUTES,
            recorder -> {
              SmartReadChannel.Builder channelBuilder =
                  SmartReadChannel.builder()
                      .setItemId(gcsItemId)
                      .setFileInfo(gcsFileInfo)
                      .setCacheManager(gcsFileSystem.getCacheManager());
              if (includeSmallObjectOptimizer) {
                channelBuilder.addOptimizer(
                    new SmallObjectOptimizer(
                        gcsFileSystem.getFileSystemOptions().getGcsCacheOptions(),
                        readOptions,
                        gcsFileSystem.getTelemetry()));
              }
              channelBuilder.addOptimizer(
                  new GcsFooterOptimizer(readOptions, gcsFileSystem.getTelemetry()));
              // Runs after the footer optimizer, so footer reads it serves are not prefetch misses.
              prefetchOptimizer.ifPresent(channelBuilder::addOptimizer);
              VectoredSeekableByteChannel rawChannel =
                  gcsFileInfo != null
                      ? gcsFileSystem.open(gcsFileInfo, readOptions)
                      : gcsFileSystem.open(gcsItemId, readOptions);
              return channelBuilder.setDelegate(rawChannel).build();
            });
  }

  private static Optional<PredictivePrefetchOptimizer> createPrefetchOptimizer(
      AnalyticsCacheManager cacheManager, GcsReadOptions readOptions) {
    long maxMergeBytes = readOptions.getGcsVectoredReadOptions().getMaxMergeSize();
    return cacheManager
        .getPrefetchBufferCache()
        .flatMap(
            bufferCache ->
                cacheManager
                    .getSchemaAccessHistory()
                    .map(
                        accessHistory ->
                            new PredictivePrefetchOptimizer(
                                bufferCache, accessHistory, maxMergeBytes)));
  }
}
