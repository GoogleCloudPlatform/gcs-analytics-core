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

import com.google.cloud.ReadChannel;
import com.google.cloud.storage.Storage;
import java.io.IOException;
import java.util.Optional;

class SequentialReadStrategy extends AbstractReadStrategy {
  private boolean channelUsed = false;

  SequentialReadStrategy(
      Storage storage, GcsItemId itemId, GcsReadOptions options, GcsItemInfo itemInfo)
      throws IOException {
    super(storage, itemId, options, itemInfo);
    this.channel = openSdkReadChannel();
  }

  @Override
  public ReadChannel getReadChannel(long requestedPosition, int bytesToRead) throws IOException {
    if (channel == null) {
      openUnboundedReadChannel(requestedPosition);
    }
    channelUsed = true;
    // Reopen the channel if in-place seek fails.
    if (!performPendingSeeks(requestedPosition)) {
      openUnboundedReadChannel(requestedPosition);
    }

    return channel;
  }

  @Override
  public void updateItemInfo(GcsItemInfo itemInfo) {
    Optional<Long> previousGeneration = GcsReadChannel.validatePinnedGeneration(this.itemId);
    super.updateItemInfo(itemInfo);
    Optional<Long> updatedGeneration = GcsReadChannel.validatePinnedGeneration(this.itemId);
    if (!channelUsed && channel != null && !updatedGeneration.equals(previousGeneration)) {
      ReadChannel channelToClose = channel;
      channel = null;
      channelToClose.close();
    }
  }

  private void openUnboundedReadChannel(long requestedPosition) throws IOException {
    close();
    ReadChannel newChannel = openSdkReadChannel();
    try {
      newChannel.seek(requestedPosition);
    } catch (Throwable t) {
      closeSuppressed(newChannel, t);
      throw t;
    }
    channel = newChannel;
    position = requestedPosition;
  }

  @Override
  public long getLimit() {
    return Long.MAX_VALUE;
  }
}
