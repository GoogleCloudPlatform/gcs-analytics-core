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

import static com.google.common.base.Preconditions.checkArgument;

import java.nio.ByteBuffer;

/**
 * Reusable in-memory read-ahead buffer for sequential reads.
 *
 * <p>Not thread-safe; callers must synchronize access externally.
 */
final class ReadAheadBuffer {

  private final byte[] data;
  private long startPos = -1L;
  private int length = 0;

  ReadAheadBuffer(int capacity) {
    checkArgument(capacity > 0, "capacity must be positive, but got: %s", capacity);
    this.data = new byte[capacity];
  }

  int capacity() {
    return data.length;
  }

  boolean contains(long position) {
    return length > 0 && position >= startPos && position < startPos + length;
  }

  /**
   * Copies buffered bytes starting at {@code position} into {@code dst}.
   *
   * @return number of bytes copied, or {@code 0} if {@code position} is outside the buffered window
   *     or {@code dst} has no remaining space.
   */
  int readInto(long position, ByteBuffer dst) {
    if (!contains(position) || !dst.hasRemaining()) {
      return 0;
    }
    int offset = (int) (position - startPos);
    int available = length - offset;
    int toCopy = Math.min(dst.remaining(), available);
    dst.put(data, offset, toCopy);
    return toCopy;
  }

  /**
   * Invalidates any previously buffered bytes and returns a writable {@link ByteBuffer} backed by
   * the internal array bounded to {@code maxBytes}.
   */
  ByteBuffer prepareForRefill(int maxBytes) {
    checkArgument(
        maxBytes > 0 && maxBytes <= data.length,
        "maxBytes must be in [1, %s], but got: %s",
        data.length,
        maxBytes);
    invalidate();
    return ByteBuffer.wrap(data, 0, maxBytes);
  }

  /** Publishes the bytes filled into the buffer returned by {@link #prepareForRefill(int)}. */
  void commitRefill(long newStartPos, int bytesRead) {
    if (bytesRead <= 0) {
      invalidate();
      return;
    }
    checkArgument(
        bytesRead <= data.length, "bytesRead (%s) exceeds capacity (%s)", bytesRead, data.length);
    this.startPos = newStartPos;
    this.length = bytesRead;
  }

  void invalidate() {
    this.startPos = -1L;
    this.length = 0;
  }
}
