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
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.contrib.nio.testing.LocalStorageHelper;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import javax.annotation.Nullable;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class SequentialReadStrategyTest {

  private static final int KB = 1024;

  private final Storage storage = LocalStorageHelper.getOptions().getService();
  private final GcsItemId itemId =
      GcsItemId.builder().setBucketName("test-bucket").setObjectName("test-object").build();
  private final GcsReadOptions options = GcsReadOptions.builder().setInplaceSeekLimit(100).build();
  private final GcsItemInfo itemInfo =
      GcsItemInfo.builder().setItemId(itemId).setSize(1000).setContentGeneration(0L).build();

  @Test
  void constructor_opensSdkReadChannel() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));

    SequentialReadStrategy strategy =
        new SequentialReadStrategy(storage, itemId, options, itemInfo);

    assertThat(strategy.channel).isNotNull();
  }

  @Test
  void getReadChannel_returnsOpenChannel() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    SequentialReadStrategy strategy =
        new SequentialReadStrategy(storage, itemId, options, itemInfo);

    ReadChannel channel = strategy.getReadChannel(0, 10);

    assertThat(channel).isNotNull();
    assertThat(channel.isOpen()).isTrue();
  }

  @Test
  void getReadChannel_reopensIfNull() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    SequentialReadStrategy strategy =
        new SequentialReadStrategy(storage, itemId, options, itemInfo);
    strategy.channel = null;

    ReadChannel channel = strategy.getReadChannel(0, 10);

    assertThat(channel).isNotNull();
    assertThat(strategy.channel).isNotNull();
  }

  @Test
  void getLimit_returnsMaxValue() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    SequentialReadStrategy strategy =
        new SequentialReadStrategy(storage, itemId, options, itemInfo);

    long limit = strategy.getLimit();

    assertThat(limit).isEqualTo(Long.MAX_VALUE);
  }

  @Test
  void isEof_returnsTrueWhenPositionAtSize() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    SequentialReadStrategy strategy =
        new SequentialReadStrategy(storage, itemId, options, itemInfo);

    boolean eof = strategy.isEof(1000);

    assertThat(eof).isTrue();
  }

  @Test
  void isEof_returnsFalseWhenPositionBeforeSize() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    SequentialReadStrategy strategy =
        new SequentialReadStrategy(storage, itemId, options, itemInfo);

    boolean eof = strategy.isEof(999);

    assertThat(eof).isFalse();
  }

  @Test
  void close_closesChannel() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    SequentialReadStrategy strategy =
        new SequentialReadStrategy(storage, itemId, options, itemInfo);
    ReadChannel channel = strategy.channel;

    strategy.close();

    assertThat(channel.isOpen()).isFalse();
    assertThat(strategy.channel).isNull();
  }

  @Test
  void getReadChannel_smallForwardSeek_usesSkipInPlace() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    FakeSequentialReadStrategy strategy =
        new FakeSequentialReadStrategy(storage, itemId, options, itemInfo);

    strategy.getReadChannel(10, 10);

    TrackingReadChannel trackingChannel = strategy.getCreatedChannels().get(0);
    assertThat(trackingChannel.getSeekCalls()).isEqualTo(0);
    assertThat(trackingChannel.getReadCalls()).isGreaterThan(0);
    assertThat(trackingChannel.getLastChunkSize()).isNull();
    assertThat(trackingChannel.getLastLimit()).isNull();
  }

  @Test
  void getReadChannel_largeForwardSeek_usesChannelSeek() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    FakeSequentialReadStrategy strategy =
        new FakeSequentialReadStrategy(storage, itemId, options, itemInfo);

    strategy.getReadChannel(200, 10);

    TrackingReadChannel trackingChannel = strategy.getCreatedChannels().get(0);
    assertThat(trackingChannel.getSeekCalls()).isEqualTo(1);
  }

  @Test
  void getReadChannel_multipleSmallForwardSeeks_usesSkipInPlace() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    FakeSequentialReadStrategy strategy =
        new FakeSequentialReadStrategy(storage, itemId, options, itemInfo);

    strategy.getReadChannel(0, 5).read(ByteBuffer.allocate(5));
    strategy.getReadChannel(10, 5).read(ByteBuffer.allocate(5));
    strategy.getReadChannel(20, 5).read(ByteBuffer.allocate(5));

    TrackingReadChannel trackingChannel = strategy.getCreatedChannels().get(0);
    assertThat(trackingChannel.getSeekCalls()).isEqualTo(0);
  }

  @Test
  void getReadChannel_skipInPlaceHitsEof_fallsBackToHardSeek() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(100));
    FakeSequentialReadStrategy strategy =
        new FakeSequentialReadStrategy(storage, itemId, options, itemInfo);
    TrackingReadChannel channel1 = strategy.getCreatedChannels().get(0);
    channel1.setEofAtCall(2);

    strategy.getReadChannel(0, 5).read(ByteBuffer.allocate(5));
    strategy.getReadChannel(10, 5);

    assertThat(strategy.getCreatedChannels()).hasSize(2);
    TrackingReadChannel channel2 = strategy.getCreatedChannels().get(1);
    assertThat(channel1.getCloseCalls()).isEqualTo(1);
    assertThat(channel2.getSeekCalls()).isEqualTo(1);
  }

  @Test
  void getReadChannel_skipInPlaceLargerThanBufferSize_loopsAndReads() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(500 * 1024));
    GcsReadOptions customOptions = GcsReadOptions.builder().setInplaceSeekLimit(500 * 1024).build();
    FakeSequentialReadStrategy strategy =
        new FakeSequentialReadStrategy(storage, itemId, customOptions, itemInfo);

    strategy.getReadChannel(0, 5).read(ByteBuffer.allocate(5));
    strategy.getReadChannel(300 * 1024, 5);

    TrackingReadChannel trackingChannel = strategy.getCreatedChannels().get(0);
    assertThat(trackingChannel.getReadCalls()).isGreaterThan(2);
    assertThat(trackingChannel.getSeekCalls()).isEqualTo(0);
  }

  @Test
  void getReadChannel_backwardSeek_fallsBackToHardSeek() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(100));
    FakeSequentialReadStrategy strategy =
        new FakeSequentialReadStrategy(storage, itemId, options, itemInfo);

    strategy.getReadChannel(10, 5).read(ByteBuffer.allocate(5));
    strategy.getReadChannel(2, 5);

    assertThat(strategy.getCreatedChannels()).hasSize(1);
    TrackingReadChannel channel = strategy.getCreatedChannels().get(0);
    assertThat(channel.getSeekCalls()).isEqualTo(1);
  }

  @Test
  void getReadChannel_skipInPlaceFailsWithoutClosing_closesOldChannel() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    SequentialReadStrategy strategy =
        new SequentialReadStrategy(storage, itemId, options, itemInfo) {
          @Override
          protected boolean skipInPlace(long seekDistance) throws IOException {
            return false;
          }
        };
    ReadChannel oldChannel = strategy.channel;

    strategy.getReadChannel(10, 10);

    assertThat(oldChannel.isOpen()).isFalse();
    assertThat(strategy.channel).isNotNull();
    assertThat(strategy.channel).isNotEqualTo(oldChannel);
  }

  @Test
  void skipInPlace_reusesThreadLocalBufferAcrossInstancesAndReallocatesWhenCleared()
      throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "0123456789".repeat(100));
    AbstractReadStrategy.SKIP_BUFFER.remove();

    FakeSequentialReadStrategy strategy1 =
        new FakeSequentialReadStrategy(storage, itemId, options, itemInfo);
    ByteBuffer dst1 = ByteBuffer.allocate(5);
    assertThat(strategy1.getReadChannel(13, 5).read(dst1)).isEqualTo(5);
    assertThat(new String(dst1.array(), StandardCharsets.UTF_8)).isEqualTo("34567");
    ByteBuffer firstBuffer = AbstractReadStrategy.SKIP_BUFFER.get().get();
    assertThat(firstBuffer).isNotNull();
    assertThat(firstBuffer.capacity()).isEqualTo(128 * 1024);

    FakeSequentialReadStrategy strategy2 =
        new FakeSequentialReadStrategy(storage, itemId, options, itemInfo);
    ByteBuffer dst2 = ByteBuffer.allocate(5);
    assertThat(strategy2.getReadChannel(27, 5).read(dst2)).isEqualTo(5);
    assertThat(new String(dst2.array(), StandardCharsets.UTF_8)).isEqualTo("78901");
    ByteBuffer secondBuffer = AbstractReadStrategy.SKIP_BUFFER.get().get();
    assertThat(secondBuffer).isSameInstanceAs(firstBuffer);

    AbstractReadStrategy.SKIP_BUFFER.get().clear();
    FakeSequentialReadStrategy strategy3 =
        new FakeSequentialReadStrategy(storage, itemId, options, itemInfo);
    ByteBuffer dst3 = ByteBuffer.allocate(5);
    assertThat(strategy3.getReadChannel(34, 5).read(dst3)).isEqualTo(5);
    assertThat(new String(dst3.array(), StandardCharsets.UTF_8)).isEqualTo("45678");
    ByteBuffer thirdBuffer = AbstractReadStrategy.SKIP_BUFFER.get().get();
    assertThat(thirdBuffer).isNotNull();
    assertThat(thirdBuffer).isNotSameInstanceAs(firstBuffer);
  }

  @Test
  void skipInPlace_allocatesDistinctBufferPerThread() throws Exception {
    StorageTestUtils.createBlobInStorage(storage, itemId, "0123456789".repeat(100));
    FakeSequentialReadStrategy mainStrategy =
        new FakeSequentialReadStrategy(storage, itemId, options, itemInfo);
    ByteBuffer mainDst = ByteBuffer.allocate(5);
    assertThat(mainStrategy.getReadChannel(13, 5).read(mainDst)).isEqualTo(5);
    assertThat(new String(mainDst.array(), StandardCharsets.UTF_8)).isEqualTo("34567");
    ByteBuffer mainThreadBuffer = AbstractReadStrategy.SKIP_BUFFER.get().get();
    assertThat(mainThreadBuffer).isNotNull();

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      ByteBuffer workerThreadBuffer =
          executor
              .submit(
                  () -> {
                    FakeSequentialReadStrategy workerStrategy =
                        new FakeSequentialReadStrategy(storage, itemId, options, itemInfo);
                    ByteBuffer workerDst = ByteBuffer.allocate(5);
                    assertThat(workerStrategy.getReadChannel(27, 5).read(workerDst)).isEqualTo(5);
                    assertThat(new String(workerDst.array(), StandardCharsets.UTF_8))
                        .isEqualTo("78901");
                    return AbstractReadStrategy.SKIP_BUFFER.get().get();
                  })
              .get();
      assertThat(workerThreadBuffer).isNotNull();
      assertThat(workerThreadBuffer).isNotSameInstanceAs(mainThreadBuffer);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void getReadChannel_skipInPlaceEofOldCloseThrows_clearsChannelAndAllowsRetry()
      throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "0123456789".repeat(100));
    FaultySequentialReadStrategy strategy =
        new FaultySequentialReadStrategy(storage, itemId, options, itemInfo);
    strategy.position(25L);
    FaultyTrackingReadChannel oldChannel = strategy.getCreatedChannels().get(0);
    oldChannel.setEofAtCall(1);
    IllegalStateException closeFailure = new IllegalStateException("close failed");
    oldChannel.setCloseFailure(closeFailure);

    IllegalStateException thrown =
        assertThrows(IllegalStateException.class, () -> strategy.getReadChannel(30, 5));

    assertThat(thrown).isSameInstanceAs(closeFailure);
    assertThat(strategy.getSdkReadChannel()).isNull();
    assertThat(strategy.position).isEqualTo(25L);
    assertThat(oldChannel.getCloseAttempts()).isEqualTo(1);
    strategy.close();
    assertThat(oldChannel.getCloseAttempts()).isEqualTo(1);

    ReadChannel retriedChannel = strategy.getReadChannel(30, 5);
    assertThat(strategy.getCreatedChannels()).hasSize(2);
    assertThat(retriedChannel).isSameInstanceAs(strategy.getCreatedChannels().get(1));
    ByteBuffer actual = ByteBuffer.allocate(5);
    assertThat(retriedChannel.read(actual)).isEqualTo(5);
    assertThat(new String(actual.array(), StandardCharsets.UTF_8)).isEqualTo("01234");
  }

  @Test
  void getReadChannel_reopenOpenThrows_closesOldAndPreservesPosition() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(KB));
    FaultySequentialReadStrategy strategy =
        new FaultySequentialReadStrategy(storage, itemId, options, itemInfo) {
          @Override
          boolean skipInPlace(long seekDistance) {
            return false;
          }
        };
    strategy.position(25L);
    FaultyTrackingReadChannel oldChannel = strategy.getCreatedChannels().get(0);
    IOException openFailure = new IOException("open failed");
    strategy.failNextOpen(openFailure);

    IOException thrown = assertThrows(IOException.class, () -> strategy.getReadChannel(30, 5));

    assertThat(thrown).isSameInstanceAs(openFailure);
    assertThat(oldChannel.getCloseCalls()).isEqualTo(1);
    assertThat(oldChannel.isOpen()).isFalse();
    assertThat(strategy.getSdkReadChannel()).isNull();
    assertThat(strategy.position).isEqualTo(25L);

    ReadChannel retriedChannel = strategy.getReadChannel(25, 5);
    assertThat(strategy.getCreatedChannels()).hasSize(2);
    assertThat(retriedChannel).isSameInstanceAs(strategy.getCreatedChannels().get(1));
  }

  @Test
  void getReadChannel_skipInPlaceEofThenOpenThrows_closesOldChannelOnce() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(KB));
    FaultySequentialReadStrategy strategy =
        new FaultySequentialReadStrategy(storage, itemId, options, itemInfo);
    FaultyTrackingReadChannel oldChannel = strategy.getCreatedChannels().get(0);
    oldChannel.setEofAtCall(2);
    strategy.getReadChannel(0, 5).read(ByteBuffer.allocate(5));
    IOException openFailure = new IOException("open failed");
    strategy.failNextOpen(openFailure);

    IOException thrown = assertThrows(IOException.class, () -> strategy.getReadChannel(10, 5));

    assertThat(thrown).isSameInstanceAs(openFailure);
    assertThat(oldChannel.getCloseCalls()).isEqualTo(1);
    assertThat(strategy.getSdkReadChannel()).isNull();
  }

  @Test
  void getReadChannel_reopenSeekThrowsAfterEof_retryReadsExactBytes() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "0123456789".repeat(100));
    FaultySequentialReadStrategy strategy =
        new FaultySequentialReadStrategy(storage, itemId, options, itemInfo);
    FaultyTrackingReadChannel channel0 = strategy.getCreatedChannels().get(0);
    strategy.getReadChannel(0, 5).read(ByteBuffer.allocate(5));
    strategy.position(5);
    channel0.setEofAtCall(2);
    IOException seekFailure = new IOException("seek failed");
    strategy.failNextChannelSeek(seekFailure);

    IOException thrown = assertThrows(IOException.class, () -> strategy.getReadChannel(13, 5));

    assertThat(thrown).isSameInstanceAs(seekFailure);
    FaultyTrackingReadChannel channel1 = strategy.getCreatedChannels().get(1);
    assertThat(channel1.getCloseCalls()).isEqualTo(1);
    assertThat(channel1.isOpen()).isFalse();
    assertThat(strategy.getSdkReadChannel()).isNull();
    assertThat(strategy.position).isEqualTo(5L);

    ByteBuffer actual = ByteBuffer.allocate(5);
    assertThat(strategy.getReadChannel(13, 5).read(actual)).isEqualTo(5);
    assertThat(new String(actual.array(), StandardCharsets.UTF_8)).isEqualTo("34567");
  }

  @Test
  void getReadChannel_reopenSeekAndCloseThrow_preservesSuppressed() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(KB));
    FaultySequentialReadStrategy strategy =
        new FaultySequentialReadStrategy(storage, itemId, options, itemInfo);
    strategy.close();
    strategy.position(25L);
    IOException seekFailure = new IOException("seek failed");
    RuntimeException closeFailure = new IllegalStateException("close failed");
    strategy.failNextChannelSeek(seekFailure);
    strategy.failNextChannelClose(closeFailure);

    IOException thrown = assertThrows(IOException.class, () -> strategy.getReadChannel(200, 10));

    assertThat(thrown).isSameInstanceAs(seekFailure);
    assertThat(thrown.getSuppressed()).hasLength(1);
    assertThat(thrown.getSuppressed()[0]).isSameInstanceAs(closeFailure);
    assertThat(strategy.getSdkReadChannel()).isNull();
    assertThat(strategy.position).isEqualTo(25L);
  }

  @Test
  void getReadChannel_reopenSeekThrowsError_closesNewChannelAndRethrows() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(KB));
    FaultySequentialReadStrategy strategy =
        new FaultySequentialReadStrategy(storage, itemId, options, itemInfo);
    strategy.close();
    strategy.position(25L);
    OutOfMemoryError seekError = new OutOfMemoryError("oom");
    strategy.failNextChannelSeek(seekError);

    OutOfMemoryError thrown =
        assertThrows(OutOfMemoryError.class, () -> strategy.getReadChannel(200, 10));

    assertThat(thrown).isSameInstanceAs(seekError);
    FaultyTrackingReadChannel newChannel = strategy.getCreatedChannels().get(1);
    assertThat(newChannel.getCloseCalls()).isEqualTo(1);
    assertThat(newChannel.isOpen()).isFalse();
    assertThat(strategy.getSdkReadChannel()).isNull();
    assertThat(strategy.position).isEqualTo(25L);
  }

  @Test
  void getReadChannel_reopenSeekCloseSameError_noSelfSuppression() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(KB));
    FaultySequentialReadStrategy strategy =
        new FaultySequentialReadStrategy(storage, itemId, options, itemInfo);
    strategy.close();
    strategy.position(25L);
    OutOfMemoryError sameError = new OutOfMemoryError("oom");
    strategy.failNextChannelSeek(sameError);
    strategy.failNextChannelClose(sameError);

    OutOfMemoryError thrown =
        assertThrows(OutOfMemoryError.class, () -> strategy.getReadChannel(200, 10));

    assertThat(thrown).isSameInstanceAs(sameError);
    assertThat(thrown.getSuppressed()).isEmpty();
    assertThat(strategy.getCreatedChannels().get(1).getCloseAttempts()).isEqualTo(1);
    assertThat(strategy.getSdkReadChannel()).isNull();
  }

  @Test
  void updateItemInfo_genTransitionAfterReopenFailure_reopensNewGen() throws IOException {
    StorageTestUtils.createBlobInStorage(storage, itemId, "a".repeat(1000));
    Storage spyStorage = Mockito.spy(storage);
    FaultySequentialReadStrategy strategy =
        new FaultySequentialReadStrategy(spyStorage, itemId, options, itemInfo);
    FaultyTrackingReadChannel channel0 = strategy.getCreatedChannels().get(0);
    GcsItemId pinnedId1 =
        GcsItemId.builder()
            .setBucketName(itemId.getBucketName())
            .setObjectName(itemId.getObjectName().get())
            .setContentGeneration(1L)
            .build();
    GcsItemInfo gen1Info =
        GcsItemInfo.builder().setItemId(pinnedId1).setSize(1000).setContentGeneration(1L).build();
    strategy.updateItemInfo(gen1Info);
    assertThat(channel0.getCloseCalls()).isEqualTo(1);
    assertThat(strategy.getSdkReadChannel()).isNull();
    IOException seekFailure = new IOException("seek failed");
    strategy.failNextChannelSeek(seekFailure);

    IOException thrown = assertThrows(IOException.class, () -> strategy.getReadChannel(0, 5));

    assertThat(thrown).isSameInstanceAs(seekFailure);
    assertThat(channel0.getCloseCalls()).isEqualTo(1);
    assertThat(strategy.getSdkReadChannel()).isNull();

    GcsItemId pinnedId2 =
        GcsItemId.builder()
            .setBucketName(itemId.getBucketName())
            .setObjectName(itemId.getObjectName().get())
            .setContentGeneration(2L)
            .build();
    GcsItemInfo gen2Info =
        GcsItemInfo.builder().setItemId(pinnedId2).setSize(1000).setContentGeneration(2L).build();
    strategy.updateItemInfo(gen2Info);

    ReadChannel retriedChannel = strategy.getReadChannel(0, 5);

    assertThat(retriedChannel.isOpen()).isTrue();
    assertThat(strategy.getSdkReadChannel()).isSameInstanceAs(retriedChannel);
    Mockito.verify(spyStorage)
        .reader(BlobId.of(itemId.getBucketName(), itemId.getObjectName().get(), 2L));
  }

  private static class FaultySequentialReadStrategy extends SequentialReadStrategy {
    private List<FaultyTrackingReadChannel> createdChannels;
    @Nullable private IOException nextOpenFailure;
    @Nullable private Throwable nextSeekFailure;
    @Nullable private Throwable nextCloseFailure;

    FaultySequentialReadStrategy(
        Storage storage, GcsItemId itemId, GcsReadOptions options, GcsItemInfo itemInfo)
        throws IOException {
      super(storage, itemId, options, itemInfo);
    }

    void failNextOpen(IOException failure) {
      this.nextOpenFailure = failure;
    }

    void failNextChannelSeek(Throwable failure) {
      this.nextSeekFailure = failure;
    }

    void failNextChannelClose(Throwable failure) {
      this.nextCloseFailure = failure;
    }

    List<FaultyTrackingReadChannel> getCreatedChannels() {
      if (createdChannels == null) {
        createdChannels = new ArrayList<>();
      }
      return createdChannels;
    }

    @Override
    protected ReadChannel openSdkReadChannel() throws IOException {
      if (nextOpenFailure != null) {
        IOException failure = nextOpenFailure;
        nextOpenFailure = null;
        throw failure;
      }
      FaultyTrackingReadChannel trackingChannel =
          new FaultyTrackingReadChannel(super.openSdkReadChannel());
      if (nextSeekFailure != null) {
        trackingChannel.setSeekFailure(nextSeekFailure);
        nextSeekFailure = null;
      }
      if (nextCloseFailure != null) {
        trackingChannel.setCloseFailure(nextCloseFailure);
        nextCloseFailure = null;
      }
      getCreatedChannels().add(trackingChannel);
      return trackingChannel;
    }
  }

  private static final class FaultyTrackingReadChannel extends TrackingReadChannel {
    @Nullable private Throwable seekFailure;
    @Nullable private Throwable closeFailure;
    private int closeAttempts = 0;

    FaultyTrackingReadChannel(ReadChannel delegate) {
      super(delegate);
    }

    void setSeekFailure(Throwable seekFailure) {
      this.seekFailure = seekFailure;
    }

    void setCloseFailure(Throwable closeFailure) {
      this.closeFailure = closeFailure;
    }

    int getCloseAttempts() {
      return closeAttempts;
    }

    @Override
    public void seek(long position) throws IOException {
      if (seekFailure != null) {
        rethrow(seekFailure);
      }
      super.seek(position);
    }

    @Override
    public void close() {
      closeAttempts++;
      if (closeFailure != null) {
        if (closeFailure instanceof RuntimeException) {
          throw (RuntimeException) closeFailure;
        }
        if (closeFailure instanceof Error) {
          throw (Error) closeFailure;
        }
        throw new AssertionError("Unexpected closeFailure type", closeFailure);
      }
      super.close();
    }

    private static void rethrow(Throwable failure) throws IOException {
      if (failure instanceof IOException) {
        throw (IOException) failure;
      }
      if (failure instanceof RuntimeException) {
        throw (RuntimeException) failure;
      }
      if (failure instanceof Error) {
        throw (Error) failure;
      }
      throw new AssertionError("Unexpected seekFailure type", failure);
    }
  }
}
