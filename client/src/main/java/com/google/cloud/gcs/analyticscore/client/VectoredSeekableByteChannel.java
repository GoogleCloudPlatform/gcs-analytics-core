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
package com.google.cloud.gcs.analyticscore.client;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.util.List;
import java.util.Objects;
import java.util.function.IntFunction;
import javax.annotation.Nullable;

public interface VectoredSeekableByteChannel extends SeekableByteChannel {
  /**
   * Reads the list of provided ranges in parallel.
   *
   * @param ranges Ranges to be fetched in parallel
   * @param allocate the function to allocate ByteBuffer
   * @throws IOException on any IO failure
   */
  void readVectored(List<GcsObjectRange> ranges, IntFunction<ByteBuffer> allocate)
      throws IOException;

  /**
   * Fetches the provided ranges from the object in the background, ahead of the reads that ask for
   * them.
   *
   * <p>An implementation reads the bytes from the object. It does not serve them from a cache or
   * pass them through read optimizers, because the caller may have registered each range's future
   * in that cache, and a range served from the cache would then wait on its own future. It also
   * does not merge ranges, so no range's buffer holds bytes outside that range.
   *
   * <p>When this method returns, each range's future is done or a background read completes it
   * later. When this method throws, some futures may be left incomplete, and the caller must
   * complete them.
   *
   * <p>Implementations must be thread-safe and must not block on I/O or session initialization.
   * This method can run on another thread while the channel is being read or closed, including on a
   * thread completing another stream's read.
   *
   * @param ranges speculative ranges to fetch in the background
   * @param allocate function to allocate each range's {@link ByteBuffer}
   * @throws IOException on any IO failure
   * @throws UnsupportedOperationException if this channel does not support prefetching, which is
   *     the default
   */
  default void prefetchVectored(List<GcsObjectRange> ranges, IntFunction<ByteBuffer> allocate)
      throws IOException {
    throw new UnsupportedOperationException("This channel does not support prefetching");
  }

  /**
   * Requests foreground priority for a range previously submitted to {@link #prefetchVectored}.
   *
   * <p>Callers must pass the same {@link GcsObjectRange} instance, or a range carrying the same
   * {@link GcsObjectRange#getByteBufferFuture()}, that was submitted to {@link #prefetchVectored};
   * newly built ranges with matching offsets and lengths but different futures are ignored.
   *
   * <p>Promotion is a best-effort hint; implementations should not throw runtime exceptions for
   * valid ranges. Implementations must be idempotent, thread-safe, and cheap when called
   * repeatedly, and must do nothing for unknown, completed, or already-running ranges. Wrapper
   * channels that delegate {@link #prefetchVectored} should forward this method as well. The
   * default implementation validates that {@code range} is non-null and does nothing else.
   *
   * @param range a range previously submitted to {@link #prefetchVectored}
   * @throws NullPointerException if {@code range} is null
   */
  default void promotePrefetch(GcsObjectRange range) {
    Objects.requireNonNull(range, "range cannot be null");
  }

  /** Returns the item metadata info if available, or null. */
  @Nullable
  default GcsItemInfo getItemInfo() {
    return null;
  }
}
