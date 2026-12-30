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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.cloud.ReadChannel;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.contrib.nio.testing.LocalStorageHelper;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;
import org.junit.jupiter.api.Test;

class RandomReadStrategyTest {

  private static final int KB = 1024;

  private static final Storage storage = LocalStorageHelper.getOptions().getService();
  private static final GcsItemId itemId =
      GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
  private static final GcsReadOptions options = GcsReadOptions.builder().build();
  private static final GcsItemInfo itemInfo =
      GcsItemInfo.builder().setItemId(itemId).setSize(1000).setContentGeneration(0L).build();

  @Test
  void constructor_doesNotOpenChannel() {
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, options, itemInfo);

    assertThat(strategy.channel).isNull();
  }

  @Test
  void getReadChannel_firstCall_createsChannelWithLimit() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, options, itemInfo);

    strategy.getReadChannel(10, 20);

    TrackingReadChannel trackingChannel = strategy.getCreatedChannels().get(0);
    assertThat(trackingChannel.getLastLimit()).isEqualTo(128 * KB + 10);
    assertThat(trackingChannel.getLastChunkSize()).isEqualTo(0);
    assertThat(trackingChannel.getSeekCalls()).isEqualTo(1);
  }

  @Test
  void getReadChannel_reuseChannel_whenWithinLimit() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    GcsReadOptions readOptions = GcsReadOptions.builder().setInplaceSeekLimit(100).build();
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, readOptions, itemInfo);
    strategy.getReadChannel(10, 50);

    strategy.getReadChannel(20, 10);

    TrackingReadChannel trackingChannel = strategy.getCreatedChannels().get(0);
    assertThat(trackingChannel.getSeekCalls()).isEqualTo(1);
    assertThat(trackingChannel.getReadCalls()).isGreaterThan(0);
  }

  @Test
  void getReadChannel_reuseChannel_failsPerformPendingSeeks_recreatesChannel() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(100));
    GcsReadOptions readOptions = GcsReadOptions.builder().setInplaceSeekLimit(100).build();
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, readOptions, itemInfo);
    strategy.getReadChannel(0, 20);
    TrackingReadChannel trackingChannel = strategy.getCreatedChannels().get(0);
    trackingChannel.setEofAtCall(1);

    strategy.getReadChannel(10, 5);

    assertThat(strategy.getCreatedChannels()).hasSize(2);
    assertThat(trackingChannel.getCloseCalls()).isEqualTo(1);
    TrackingReadChannel trackingChannel2 = strategy.getCreatedChannels().get(1);
    assertThat(trackingChannel2.getLastLimit()).isEqualTo(128 * KB + 10);
  }

  @Test
  void getReadChannel_channelOpen_notReusable_closesOldChannel() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(150000));
    GcsItemInfo localItemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(150000L).build();
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, options, localItemInfo);
    strategy.getReadChannel(0, 20);
    TrackingReadChannel trackingChannel = strategy.getCreatedChannels().get(0);

    strategy.getReadChannel(140000, 10);

    assertThat(strategy.getCreatedChannels()).hasSize(2);
    assertThat(trackingChannel.getCloseCalls()).isEqualTo(1);
  }

  @Test
  void getReadChannel_recreatesChannel_whenPastLimit() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(150000));
    GcsItemInfo localItemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(150000L).build();
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, options, localItemInfo);
    strategy.getReadChannel(10, 20);

    strategy.getReadChannel(140000, 10);

    assertThat(strategy.getCreatedChannels()).hasSize(2);
    TrackingReadChannel trackingChannel2 = strategy.getCreatedChannels().get(1);
    assertThat(trackingChannel2.getLastLimit()).isEqualTo(140000 + 128 * KB);
    assertThat(trackingChannel2.getSeekCalls()).isEqualTo(1);
  }

  @Test
  void getReadChannel_seekBeyondLimit_closesChannel() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(150000));
    GcsItemInfo localItemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(150000L).build();
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, options, localItemInfo);
    strategy.getReadChannel(0, 10);

    strategy.getReadChannel(140000, 5);

    TrackingReadChannel trackingChannel = strategy.getCreatedChannels().get(0);
    assertThat(trackingChannel.getCloseCalls()).isEqualTo(1);
  }

  @Test
  void getLimit_returnsCurrentLimit() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, options, itemInfo);
    strategy.getReadChannel(10, 20);

    long limit = strategy.getLimit();

    assertThat(limit).isEqualTo(128 * KB + 10);
  }

  @Test
  void getReadChannel_backwardSeek_recreatesChannel() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(100));
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, options, itemInfo);
    strategy.getReadChannel(0, 10);
    strategy.position(10);

    strategy.getReadChannel(2, 2);

    assertThat(strategy.getCreatedChannels()).hasSize(2);
    TrackingReadChannel trackingChannel1 = strategy.getCreatedChannels().get(0);
    TrackingReadChannel trackingChannel2 = strategy.getCreatedChannels().get(1);
    assertThat(trackingChannel1.getCloseCalls()).isEqualTo(1);
    assertThat(trackingChannel2.getSeekCalls()).isEqualTo(1);
  }

  @Test
  void getReadChannel_hitsLimit_opensNewChannel() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(150000));
    GcsItemInfo localItemInfo = GcsItemInfo.builder().setItemId(itemId).setSize(150000L).build();
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, options, localItemInfo);
    strategy.getReadChannel(0, 128 * KB);
    strategy.position(128 * KB);

    strategy.getReadChannel(128 * KB, 5);

    assertThat(strategy.getCreatedChannels()).hasSize(2);
    TrackingReadChannel trackingChannel1 = strategy.getCreatedChannels().get(0);
    assertThat(trackingChannel1.getCloseCalls()).isEqualTo(1);
  }

  @Test
  void getReadChannel_seekPastLimit_readsSuccessfully() throws IOException {
    String objectData = "abcdefghijklmnopqrstuvwxyz";
    StorageTestUtils.createBlobInStorage(storage, itemId, objectData);
    GcsReadOptions readOptions = GcsReadOptions.builder().setInplaceSeekLimit(0).build();
    RandomReadStrategy strategy = new RandomReadStrategy(storage, itemId, readOptions, itemInfo);
    strategy.getReadChannel(0, 5);

    ReadChannel channel = strategy.getReadChannel(10, 5);
    ByteBuffer buffer = ByteBuffer.allocate(5);
    int bytesRead = channel.read(buffer);

    assertThat(bytesRead).isEqualTo(5);
    assertThat(new String(buffer.array(), StandardCharsets.UTF_8)).isEqualTo("klmno");
  }

  @Test
  void getReadChannel_withMinRequestSize_createsChannelWithMinLimit() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    GcsReadOptions readOptions = GcsReadOptions.builder().setRandomReadMinRequestSize(100).build();
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, readOptions, itemInfo);

    strategy.getReadChannel(10, 20);

    TrackingReadChannel trackingChannel = strategy.getCreatedChannels().get(0);
    assertThat(trackingChannel.getLastLimit()).isEqualTo(110L);
    assertThat(trackingChannel.getLastChunkSize()).isEqualTo(0);
    assertThat(trackingChannel.getSeekCalls()).isEqualTo(1);
  }

  @Test
  void getReadChannel_reopenOldCloseThrows_clearsStateAndAllowsRetry() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(KB));
    GcsReadOptions readOptions = GcsReadOptions.builder().setRandomReadMinRequestSize(100).build();
    FaultyRandomReadStrategy strategy =
        new FaultyRandomReadStrategy(storage, itemId, readOptions, itemInfo);
    strategy.getReadChannel(0, 20);
    strategy.getFaultyChannel(0).setCloseException(new IllegalStateException("close failed"));

    IllegalStateException thrown =
        assertThrows(IllegalStateException.class, () -> strategy.getReadChannel(200, 10));

    assertThat(thrown).hasMessageThat().isEqualTo("close failed");
    assertThat(strategy.getSdkReadChannel()).isNull();
    assertThat(strategy.getLimit()).isEqualTo(-1L);

    ReadChannel retriedChannel = strategy.getReadChannel(200, 10);

    assertThat(strategy.getCreatedChannels()).hasSize(2);
    assertThat(strategy.getSdkReadChannel()).isSameInstanceAs(retriedChannel);
    assertThat(strategy.getLimit()).isEqualTo(300L);
  }

  @Test
  void getReadChannel_reopenOpenThrows_resetsStateAndRetryOpensNewChannel() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(KB));
    GcsReadOptions readOptions = GcsReadOptions.builder().setRandomReadMinRequestSize(100).build();
    FaultyRandomReadStrategy strategy =
        new FaultyRandomReadStrategy(storage, itemId, readOptions, itemInfo);
    strategy.getReadChannel(0, 20);
    TrackingReadChannel oldChannel = strategy.getCreatedChannels().get(0);
    strategy.failNextOpen(new IOException("open failed"));

    IOException thrown = assertThrows(IOException.class, () -> strategy.getReadChannel(200, 10));

    assertThat(thrown).hasMessageThat().isEqualTo("open failed");
    assertThat(oldChannel.getCloseCalls()).isEqualTo(1);
    assertThat(oldChannel.isOpen()).isFalse();
    assertThat(strategy.getSdkReadChannel()).isNull();
    assertThat(strategy.getLimit()).isEqualTo(-1L);

    ReadChannel retriedChannel = strategy.getReadChannel(200, 10);

    assertThat(strategy.getCreatedChannels()).hasSize(2);
    assertThat(retriedChannel).isSameInstanceAs(strategy.getFaultyChannel(1));
    assertThat(strategy.getSdkReadChannel()).isSameInstanceAs(retriedChannel);
    assertThat(strategy.getLimit()).isEqualTo(300L);
  }

  @Test
  void getReadChannel_reopenSeekThrows_closesNewChannelAndPreservesPosition() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(KB));
    GcsReadOptions readOptions = GcsReadOptions.builder().setRandomReadMinRequestSize(100).build();
    FaultyRandomReadStrategy strategy =
        new FaultyRandomReadStrategy(storage, itemId, readOptions, itemInfo);
    strategy.getReadChannel(10, 20);
    strategy.position(25);
    strategy.failNextChannelSeek(new IOException("seek failed"));

    IOException thrown = assertThrows(IOException.class, () -> strategy.getReadChannel(200, 10));

    TrackingReadChannel failedNewChannel = strategy.getCreatedChannels().get(1);
    assertThat(thrown).hasMessageThat().isEqualTo("seek failed");
    assertThat(failedNewChannel.getCloseCalls()).isEqualTo(1);
    assertThat(strategy.getSdkReadChannel()).isNull();
    assertThat(strategy.getLimit()).isEqualTo(-1L);
    assertThat(strategy.position).isEqualTo(25L);

    ReadChannel retriedChannel = strategy.getReadChannel(200, 10);

    assertThat(strategy.getCreatedChannels()).hasSize(3);
    assertThat(strategy.getSdkReadChannel()).isSameInstanceAs(retriedChannel);
    assertThat(strategy.getLimit()).isEqualTo(300L);
    assertThat(strategy.position).isEqualTo(200L);
  }

  @Test
  void getReadChannel_reopenLimitThrows_closesNewChannelAndAllowsRetry() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(KB));
    GcsReadOptions readOptions = GcsReadOptions.builder().setRandomReadMinRequestSize(100).build();
    FaultyRandomReadStrategy strategy =
        new FaultyRandomReadStrategy(storage, itemId, readOptions, itemInfo);
    strategy.failNextChannelLimit(new IllegalArgumentException("limit failed"));

    IllegalArgumentException thrown =
        assertThrows(IllegalArgumentException.class, () -> strategy.getReadChannel(200, 10));

    TrackingReadChannel failedNewChannel = strategy.getCreatedChannels().get(0);
    assertThat(thrown).hasMessageThat().isEqualTo("limit failed");
    assertThat(failedNewChannel.getCloseCalls()).isEqualTo(1);
    assertThat(strategy.getSdkReadChannel()).isNull();
    assertThat(strategy.getLimit()).isEqualTo(-1L);

    ReadChannel retriedChannel = strategy.getReadChannel(200, 10);

    assertThat(strategy.getCreatedChannels()).hasSize(2);
    assertThat(strategy.getSdkReadChannel()).isSameInstanceAs(retriedChannel);
    assertThat(strategy.getLimit()).isEqualTo(300L);
  }

  @Test
  void getReadChannel_reopenSeekAndCloseThrow_preservesPrimaryWithSuppressed() {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(KB));
    GcsReadOptions readOptions = GcsReadOptions.builder().setRandomReadMinRequestSize(100).build();
    FaultyRandomReadStrategy strategy =
        new FaultyRandomReadStrategy(storage, itemId, readOptions, itemInfo);
    strategy.failNextChannelSeek(new IOException("seek failed"));
    strategy.failNextChannelClose(new IllegalStateException("close failed"));

    IOException thrown = assertThrows(IOException.class, () -> strategy.getReadChannel(0, 20));

    assertThat(thrown).hasMessageThat().isEqualTo("seek failed");
    assertThat(thrown.getSuppressed()).hasLength(1);
    assertThat(thrown.getSuppressed()[0]).isInstanceOf(IllegalStateException.class);
    assertThat(thrown.getSuppressed()[0]).hasMessageThat().isEqualTo("close failed");
    assertThat(strategy.getSdkReadChannel()).isNull();
    assertThat(strategy.getLimit()).isEqualTo(-1L);
  }

  @Test
  void getReadChannel_positionNearLongMax_saturatesLimitToLongMax() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(KB));
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, options, itemInfo);

    strategy.getReadChannel(Long.MAX_VALUE - 10, 20);

    TrackingReadChannel trackingChannel = strategy.getCreatedChannels().get(0);
    assertThat(trackingChannel.getLastLimit()).isEqualTo(Long.MAX_VALUE);
    assertThat(strategy.getLimit()).isEqualTo(Long.MAX_VALUE);
  }

  @Test
  void getReadChannel_endPositionOverflows_doesNotReuseBoundedChannel() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(KB));
    GcsReadOptions readOptions = GcsReadOptions.builder().setRandomReadMinRequestSize(100).build();
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, readOptions, itemInfo);
    strategy.getReadChannel(0, 20);

    strategy.getReadChannel(Long.MAX_VALUE - 5, 10);

    assertThat(strategy.getCreatedChannels()).hasSize(2);
    TrackingReadChannel trackingChannel2 = strategy.getCreatedChannels().get(1);
    assertThat(trackingChannel2.getLastLimit()).isEqualTo(Long.MAX_VALUE);
    assertThat(strategy.getLimit()).isEqualTo(Long.MAX_VALUE);
  }

  @Test
  void getReadChannelExact_smallerThanMinRequestSize_boundsLimitToExactLength() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    GcsReadOptions readOptions = GcsReadOptions.builder().setRandomReadMinRequestSize(100).build();
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, readOptions, itemInfo);

    strategy.getReadChannelExact(10, 20);

    TrackingReadChannel trackingChannel = strategy.getCreatedChannels().get(0);
    assertThat(trackingChannel.getLastLimit()).isEqualTo(30L);
    assertThat(strategy.getLimit()).isEqualTo(30L);
    assertThat(trackingChannel.getLastChunkSize()).isEqualTo(0);
    assertThat(trackingChannel.getSeekCalls()).isEqualTo(1);
  }

  @Test
  void getReadChannelExact_largerThanMinRequestSize_boundsLimitToExactLength() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    GcsReadOptions readOptions = GcsReadOptions.builder().setRandomReadMinRequestSize(100).build();
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, readOptions, itemInfo);

    strategy.getReadChannelExact(10, 250);

    TrackingReadChannel trackingChannel = strategy.getCreatedChannels().get(0);
    assertThat(trackingChannel.getLastLimit()).isEqualTo(260L);
    assertThat(strategy.getLimit()).isEqualTo(260L);
  }

  @Test
  void getReadChannelExact_reusesOpenChannelWhenWithinLimit() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    GcsReadOptions readOptions =
        GcsReadOptions.builder().setRandomReadMinRequestSize(100).setInplaceSeekLimit(100).build();
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, readOptions, itemInfo);
    strategy.getReadChannel(10, 20); // opens [10, 110)

    strategy.getReadChannelExact(20, 15); // within [10, 110)

    assertThat(strategy.getCreatedChannels()).hasSize(1);
    TrackingReadChannel trackingChannel = strategy.getCreatedChannels().get(0);
    assertThat(trackingChannel.getSeekCalls()).isEqualTo(1);
    assertThat(trackingChannel.getReadCalls()).isGreaterThan(0);
  }

  @Test
  void getReadChannelExact_reuseChannel_failsPerformPendingSeeks_recreatesChannel()
      throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(100));
    GcsReadOptions readOptions =
        GcsReadOptions.builder().setRandomReadMinRequestSize(100).setInplaceSeekLimit(100).build();
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, readOptions, itemInfo);
    strategy.getReadChannel(0, 20);
    TrackingReadChannel trackingChannel = strategy.getCreatedChannels().get(0);
    trackingChannel.setEofAtCall(1);

    strategy.getReadChannelExact(10, 5);

    assertThat(strategy.getCreatedChannels()).hasSize(2);
    assertThat(trackingChannel.getCloseCalls()).isEqualTo(1);
    TrackingReadChannel trackingChannel2 = strategy.getCreatedChannels().get(1);
    assertThat(trackingChannel2.getLastLimit()).isEqualTo(15L);
  }

  @Test
  void getReadChannelExact_nonPositiveBytesToRead_throwsIllegalArgumentException() {
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, options, itemInfo);

    assertThrows(IllegalArgumentException.class, () -> strategy.getReadChannelExact(10, 0));
    assertThrows(IllegalArgumentException.class, () -> strategy.getReadChannelExact(10, -5));
    assertThat(strategy.getCreatedChannels()).isEmpty();
  }

  @Test
  void getReadChannelExact_positionNearLongMax_saturatesLimitToLongMax() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(KB));
    FakeRandomReadStrategy strategy =
        new FakeRandomReadStrategy(storage, itemId, options, itemInfo);

    strategy.getReadChannelExact(Long.MAX_VALUE - 10, 20);

    TrackingReadChannel trackingChannel = strategy.getCreatedChannels().get(0);
    assertThat(trackingChannel.getLastLimit()).isEqualTo(Long.MAX_VALUE);
    assertThat(strategy.getLimit()).isEqualTo(Long.MAX_VALUE);
  }

  private static final class FaultyRandomReadStrategy extends FakeRandomReadStrategy {
    private final List<FaultyTrackingReadChannel> faultyChannels = new ArrayList<>();
    @Nullable private IOException nextOpenException;
    @Nullable private RuntimeException nextLimitException;
    @Nullable private IOException nextSeekException;
    @Nullable private RuntimeException nextCloseException;

    FaultyRandomReadStrategy(
        Storage storage, GcsItemId itemId, GcsReadOptions options, GcsItemInfo itemInfo) {
      super(storage, itemId, options, itemInfo);
    }

    void failNextOpen(IOException exception) {
      this.nextOpenException = exception;
    }

    void failNextChannelLimit(RuntimeException exception) {
      this.nextLimitException = exception;
    }

    void failNextChannelSeek(IOException exception) {
      this.nextSeekException = exception;
    }

    void failNextChannelClose(RuntimeException exception) {
      this.nextCloseException = exception;
    }

    FaultyTrackingReadChannel getFaultyChannel(int index) {
      return faultyChannels.get(index);
    }

    @Override
    protected ReadChannel openSdkReadChannel() throws IOException {
      if (nextOpenException != null) {
        IOException exception = nextOpenException;
        nextOpenException = null;
        throw exception;
      }
      FaultyTrackingReadChannel channel = new FaultyTrackingReadChannel(super.openSdkReadChannel());
      if (nextLimitException != null) {
        channel.setLimitException(nextLimitException);
        nextLimitException = null;
      }
      if (nextSeekException != null) {
        channel.setSeekException(nextSeekException);
        nextSeekException = null;
      }
      if (nextCloseException != null) {
        channel.setCloseException(nextCloseException);
        nextCloseException = null;
      }
      faultyChannels.add(channel);
      return channel;
    }
  }

  private static final class FaultyTrackingReadChannel extends TrackingReadChannel {
    @Nullable private RuntimeException limitException;
    @Nullable private IOException seekException;
    @Nullable private RuntimeException closeException;

    FaultyTrackingReadChannel(ReadChannel delegate) {
      super(delegate);
    }

    void setLimitException(RuntimeException limitException) {
      this.limitException = limitException;
    }

    void setSeekException(IOException seekException) {
      this.seekException = seekException;
    }

    void setCloseException(RuntimeException closeException) {
      this.closeException = closeException;
    }

    @Override
    public ReadChannel limit(long limit) {
      if (limitException != null) {
        throw limitException;
      }
      return super.limit(limit);
    }

    @Override
    public void seek(long position) throws IOException {
      if (seekException != null) {
        throw seekException;
      }
      super.seek(position);
    }

    @Override
    public void close() {
      super.close();
      if (closeException != null) {
        throw closeException;
      }
    }
  }
}
