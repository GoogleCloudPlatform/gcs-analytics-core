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
package com.google.cloud.gcs.analyticscore.client;

import static com.google.common.base.Preconditions.checkArgument;

import com.google.cloud.ReadChannel;
import com.google.cloud.storage.Storage;
import com.google.common.math.LongMath;
import java.io.IOException;

class RandomReadStrategy extends AbstractReadStrategy {
  private long currentLimit = -1;

  RandomReadStrategy(
      Storage storage, GcsItemId itemId, GcsReadOptions options, GcsItemInfo itemInfo) {
    super(storage, itemId, options, itemInfo);
  }

  @Override
  public ReadChannel getReadChannel(long requestedPosition, int bytesToRead) throws IOException {
    long requestedEndPosition = LongMath.saturatedAdd(requestedPosition, bytesToRead);
    if (canReuseChannel(requestedPosition, requestedEndPosition)
        && performPendingSeeks(requestedPosition)) {
      return channel;
    }

    long newLimit =
        LongMath.saturatedAdd(
            requestedPosition, Math.max(bytesToRead, options.getRandomReadMinRequestSize()));
    return openBoundedReadChannel(requestedPosition, newLimit);
  }

  /**
   * Returns a read channel bounded to the exact requested byte range, without expanding up to
   * {@link GcsReadOptions#getRandomReadMinRequestSize()}.
   */
  ReadChannel getReadChannelExact(long requestedPosition, int bytesToRead) throws IOException {
    checkArgument(bytesToRead > 0, "bytesToRead must be positive, but got: %s", bytesToRead);
    long requestedEndPosition = LongMath.saturatedAdd(requestedPosition, bytesToRead);
    if (canReuseChannel(requestedPosition, requestedEndPosition)
        && performPendingSeeks(requestedPosition)) {
      return channel;
    }

    return openBoundedReadChannel(requestedPosition, requestedEndPosition);
  }

  private boolean canReuseChannel(long requestedPosition, long requestedEndPosition) {
    return channel != null && requestedPosition >= position && requestedEndPosition <= currentLimit;
  }

  private ReadChannel openBoundedReadChannel(long requestedPosition, long newLimit)
      throws IOException {
    currentLimit = -1;
    close();

    ReadChannel newChannel = openSdkReadChannel();
    try {
      newChannel.setChunkSize(0);
      newChannel.limit(newLimit);
      newChannel.seek(requestedPosition);
    } catch (Throwable t) {
      closeSuppressed(newChannel, t);
      throw t;
    }

    channel = newChannel;
    currentLimit = newLimit;
    position = requestedPosition;
    return newChannel;
  }

  @Override
  public long getLimit() {
    return currentLimit;
  }
}
