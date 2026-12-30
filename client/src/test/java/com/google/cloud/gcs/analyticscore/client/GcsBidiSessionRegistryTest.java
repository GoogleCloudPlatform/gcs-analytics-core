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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.google.api.core.ApiFutures;
import com.google.api.core.SettableApiFuture;
import com.google.cloud.gcs.analyticscore.client.GcsBidiSessionRegistry.Lease;
import com.google.cloud.gcs.analyticscore.client.GcsBidiSessionRegistry.SessionKey;
import com.google.cloud.storage.BlobReadSession;
import com.google.common.util.concurrent.MoreExecutors;
import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class GcsBidiSessionRegistryTest {

  private static final SessionKey KEY_A = new SessionKey("bucket", "obj-a", 100L, null);
  private static final SessionKey KEY_A_GEN2 = new SessionKey("bucket", "obj-a", 200L, null);
  private static final SessionKey KEY_A_PROJECT = new SessionKey("bucket", "obj-a", 100L, "proj-1");
  private static final SessionKey KEY_B = new SessionKey("bucket", "obj-b", 100L, null);

  @Test
  void sessionKey_rejectsNonPositiveGenerationAndDistinguishesProjectAndGeneration() {
    assertThrows(IllegalArgumentException.class, () -> new SessionKey("b", "o", 0L, null));
    assertThrows(IllegalArgumentException.class, () -> new SessionKey("b", "o", -5L, null));
    assertThat(KEY_A).isNotEqualTo(KEY_A_GEN2);
    assertThat(KEY_A).isNotEqualTo(KEY_A_PROJECT);
    assertThat(KEY_A).isEqualTo(new SessionKey("bucket", "obj-a", 100L, null));
  }

  @Test
  void acquire_concurrentOpenersShareSingleFlightSessionAndMultiplex() throws Exception {
    AtomicLong clock = new AtomicLong(0L);
    BlobReadSession session = mock(BlobReadSession.class);
    SettableApiFuture<BlobReadSession> pending = SettableApiFuture.create();
    AtomicInteger openCalls = new AtomicInteger(0);

    try (GcsBidiSessionRegistry registry =
        new GcsBidiSessionRegistry(
            Duration.ofSeconds(60),
            64,
            Duration.ofMinutes(10),
            clock::get,
            MoreExecutors.newDirectExecutorService(),
            null)) {
      Lease l1 =
          registry.acquire(
              KEY_A,
              () -> {
                openCalls.incrementAndGet();
                return pending;
              });
      Lease l2 =
          registry.acquire(
              KEY_A,
              () -> {
                openCalls.incrementAndGet();
                return ApiFutures.immediateFuture(mock(BlobReadSession.class));
              });

      assertThat(openCalls.get()).isEqualTo(1);
      assertThat(l1.isFromIdle()).isFalse();
      assertThat(l2.isFromIdle()).isFalse();
      pending.set(session);
      assertThat(l1.getSessionFuture().get()).isSameInstanceAs(session);
      assertThat(l2.getSessionFuture().get()).isSameInstanceAs(session);

      l1.close();
      verify(session, never()).close();
      l2.close();
      // Idle linger keeps session open.
      verify(session, never()).close();
      assertThat(registry.getIdleCount()).isEqualTo(1);
    }
    // Registry close closes idle sessions.
    verify(session, times(1)).close();
  }

  @Test
  void acquire_fromIdleSetsFromIdleFlagAndEvictionClosesExpiredSession() throws Exception {
    AtomicLong clock = new AtomicLong(1_000L);
    BlobReadSession session = mock(BlobReadSession.class);
    AtomicInteger openCalls = new AtomicInteger(0);

    try (GcsBidiSessionRegistry registry =
        new GcsBidiSessionRegistry(
            Duration.ofSeconds(60),
            64,
            Duration.ofMinutes(10),
            clock::get,
            MoreExecutors.newDirectExecutorService(),
            null)) {
      Lease l1 =
          registry.acquire(
              KEY_A,
              () -> {
                openCalls.incrementAndGet();
                return ApiFutures.immediateFuture(session);
              });
      l1.close();
      assertThat(registry.getIdleCount()).isEqualTo(1);

      clock.addAndGet(Duration.ofSeconds(30).toNanos());
      Lease l2 =
          registry.acquire(
              KEY_A,
              () -> {
                openCalls.incrementAndGet();
                return ApiFutures.immediateFuture(mock(BlobReadSession.class));
              });
      assertThat(openCalls.get()).isEqualTo(1);
      assertThat(l2.isFromIdle()).isTrue();
      assertThat(registry.getIdleCount()).isEqualTo(0);
      l2.close();
      assertThat(registry.getIdleCount()).isEqualTo(1);

      // Advance past 60s idle timeout and sweep.
      clock.addAndGet(Duration.ofSeconds(61).toNanos());
      registry.evictExpiredIdleSessions();

      verify(session, times(1)).close();
      assertThat(registry.getIdleCount()).isEqualTo(0);
      assertThat(registry.getActiveMapSize()).isEqualTo(0);
    }
  }

  @Test
  void release_globalMaxIdleCapClosesOverflowSessionImmediately() throws Exception {
    AtomicLong clock = new AtomicLong(0L);
    BlobReadSession s1 = mock(BlobReadSession.class);
    BlobReadSession s2 = mock(BlobReadSession.class);

    try (GcsBidiSessionRegistry registry =
        new GcsBidiSessionRegistry(
            Duration.ofSeconds(60),
            /* maxIdleCount= */ 1,
            Duration.ofMinutes(10),
            clock::get,
            MoreExecutors.newDirectExecutorService(),
            null)) {
      Lease l1 = registry.acquire(KEY_A, () -> ApiFutures.immediateFuture(s1));
      Lease l2 = registry.acquire(KEY_B, () -> ApiFutures.immediateFuture(s2));
      l1.close();
      assertThat(registry.getIdleCount()).isEqualTo(1);
      verify(s1, never()).close();

      l2.close();
      // Idle cap is 1, so s2 is closed immediately instead of lingering.
      assertThat(registry.getIdleCount()).isEqualTo(1);
      verify(s2, times(1)).close();
    }
    verify(s1, times(1)).close();
  }

  @Test
  void retire_stopsNewLeasesButKeepsSessionOpenUntilChildLeaseCompletes() throws Exception {
    AtomicLong clock = new AtomicLong(0L);
    BlobReadSession s1 = mock(BlobReadSession.class);
    BlobReadSession s2 = mock(BlobReadSession.class);

    try (GcsBidiSessionRegistry registry =
        new GcsBidiSessionRegistry(
            Duration.ofSeconds(60),
            64,
            Duration.ofMinutes(10),
            clock::get,
            MoreExecutors.newDirectExecutorService(),
            null)) {
      Lease channelLease = registry.acquire(KEY_A, () -> ApiFutures.immediateFuture(s1));
      Lease readLease = channelLease.acquireChildLease();
      assertThat(readLease).isNotNull();

      channelLease.retire();
      // New opener gets a fresh session immediately.
      Lease freshLease = registry.acquire(KEY_A, () -> ApiFutures.immediateFuture(s2));
      assertThat(freshLease.getSessionFuture().get()).isSameInstanceAs(s2);

      // Closing channel lease leaves s1 open while in-flight readLease holds a ref.
      channelLease.close();
      verify(s1, never()).close();

      // Releasing last read lease closes retired s1 without lingering.
      readLease.close();
      verify(s1, times(1)).close();
      freshLease.close();
    }
    verify(s2, times(1)).close();
  }

  @Test
  void maxSessionAge_evictsAgedSessionAndOpensFreshOne() throws Exception {
    AtomicLong clock = new AtomicLong(0L);
    BlobReadSession s1 = mock(BlobReadSession.class);
    BlobReadSession s2 = mock(BlobReadSession.class);

    try (GcsBidiSessionRegistry registry =
        new GcsBidiSessionRegistry(
            Duration.ofMinutes(5),
            64,
            /* maxSessionAge= */ Duration.ofMinutes(2),
            clock::get,
            MoreExecutors.newDirectExecutorService(),
            null)) {
      Lease l1 = registry.acquire(KEY_A, () -> ApiFutures.immediateFuture(s1));
      l1.close();

      clock.addAndGet(Duration.ofMinutes(3).toNanos());
      Lease l2 = registry.acquire(KEY_A, () -> ApiFutures.immediateFuture(s2));
      assertThat(l2.getSessionFuture().get()).isSameInstanceAs(s2);
      assertThat(l2.isFromIdle()).isFalse();
      verify(s1, times(1)).close();
      l2.close();
    }
  }

  @Test
  void acquire_openerFailureRemovesEntryAndAllowsSubsequentSuccess() throws Exception {
    AtomicLong clock = new AtomicLong(0L);
    BlobReadSession s2 = mock(BlobReadSession.class);

    try (GcsBidiSessionRegistry registry =
        new GcsBidiSessionRegistry(
            Duration.ofSeconds(60),
            64,
            Duration.ofMinutes(10),
            clock::get,
            MoreExecutors.newDirectExecutorService(),
            null)) {
      Lease failed =
          registry.acquire(
              KEY_A, () -> ApiFutures.immediateFailedFuture(new IOException("open failed")));
      assertThrows(ExecutionException.class, () -> failed.getSessionFuture().get());
      failed.close();
      assertThat(registry.getActiveMapSize()).isEqualTo(0);

      Lease ok = registry.acquire(KEY_A, () -> ApiFutures.immediateFuture(s2));
      assertThat(ok.getSessionFuture().get()).isSameInstanceAs(s2);
      ok.close();
    }
  }

  @Test
  void acquire_zeroIdleTimeoutClosesOnLastReleaseWithoutLingering() throws Exception {
    AtomicLong clock = new AtomicLong(0L);
    BlobReadSession s1 = mock(BlobReadSession.class);

    try (GcsBidiSessionRegistry registry =
        new GcsBidiSessionRegistry(
            Duration.ZERO,
            64,
            Duration.ofMinutes(10),
            clock::get,
            MoreExecutors.newDirectExecutorService(),
            null)) {
      Lease l1 = registry.acquire(KEY_A, () -> ApiFutures.immediateFuture(s1));
      Lease l2 =
          registry.acquire(KEY_A, () -> ApiFutures.immediateFuture(mock(BlobReadSession.class)));
      assertThat(l2.getSessionFuture().get()).isSameInstanceAs(s1);
      l1.close();
      verify(s1, never()).close();
      l2.close();
      verify(s1, times(1)).close();
      assertThat(registry.getIdleCount()).isEqualTo(0);
    }
  }
}
