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
import static com.google.common.base.Preconditions.checkNotNull;

import com.google.api.core.ApiFuture;
import com.google.api.core.ApiFutureCallback;
import com.google.api.core.ApiFutures;
import com.google.api.core.SettableApiFuture;
import com.google.cloud.storage.BlobReadSession;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Client-internal registry that multiplexes and optionally lingers {@link BlobReadSession}
 * instances keyed by pinned object generation and billing project.
 *
 * <p>Lock ordering: {@link ConcurrentHashMap#compute} bin lock -> {@code synchronized (session)}.
 * Neither {@code opener.get()} nor blocking {@link BlobReadSession#close()} is ever invoked under
 * either lock.
 */
final class GcsBidiSessionRegistry implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(GcsBidiSessionRegistry.class);
  static final Duration DEFAULT_MAX_SESSION_AGE = Duration.ofMinutes(10);
  private static final long MIN_SWEEP_INTERVAL_MS = 1_000L;
  private static final long MAX_SWEEP_INTERVAL_MS = 30_000L;

  private final long idleTimeoutNanos;
  private final int maxIdleCount;
  private final long maxSessionAgeNanos;
  private final LongSupplier nanoTimeSupplier;
  private final ConcurrentHashMap<SessionKey, SharedSession> sessions = new ConcurrentHashMap<>();
  private final AtomicInteger idleCount = new AtomicInteger(0);
  private final AtomicBoolean closed = new AtomicBoolean(false);
  private final ExecutorService closeExecutor;
  private final boolean ownsCloseExecutor;
  @Nullable private final ScheduledExecutorService sweeperExecutor;
  private final boolean ownsSweeperExecutor;

  GcsBidiSessionRegistry(Duration idleTimeout, int maxIdleCount) {
    this(
        idleTimeout,
        maxIdleCount,
        DEFAULT_MAX_SESSION_AGE,
        System::nanoTime,
        createDefaultCloseExecutor(),
        /* ownsCloseExecutor= */ true,
        shouldStartSweeper(idleTimeout, maxIdleCount) ? createDefaultSweeperExecutor() : null,
        /* ownsSweeperExecutor= */ true);
  }

  @VisibleForTesting
  GcsBidiSessionRegistry(
      Duration idleTimeout,
      int maxIdleCount,
      Duration maxSessionAge,
      LongSupplier nanoTimeSupplier,
      ExecutorService closeExecutor,
      @Nullable ScheduledExecutorService sweeperExecutor) {
    this(
        idleTimeout,
        maxIdleCount,
        maxSessionAge,
        nanoTimeSupplier,
        closeExecutor,
        /* ownsCloseExecutor= */ false,
        sweeperExecutor,
        /* ownsSweeperExecutor= */ false);
  }

  private GcsBidiSessionRegistry(
      Duration idleTimeout,
      int maxIdleCount,
      Duration maxSessionAge,
      LongSupplier nanoTimeSupplier,
      ExecutorService closeExecutor,
      boolean ownsCloseExecutor,
      @Nullable ScheduledExecutorService sweeperExecutor,
      boolean ownsSweeperExecutor) {
    checkNotNull(idleTimeout, "idleTimeout cannot be null");
    checkArgument(!idleTimeout.isNegative(), "idleTimeout must be non-negative: %s", idleTimeout);
    checkArgument(maxIdleCount >= 0, "maxIdleCount must be non-negative: %s", maxIdleCount);
    checkNotNull(maxSessionAge, "maxSessionAge cannot be null");
    checkArgument(
        !maxSessionAge.isNegative() && !maxSessionAge.isZero(),
        "maxSessionAge must be positive: %s",
        maxSessionAge);
    this.idleTimeoutNanos = idleTimeout.toNanos();
    this.maxIdleCount = maxIdleCount;
    this.maxSessionAgeNanos = maxSessionAge.toNanos();
    this.nanoTimeSupplier = checkNotNull(nanoTimeSupplier, "nanoTimeSupplier cannot be null");
    this.closeExecutor = checkNotNull(closeExecutor, "closeExecutor cannot be null");
    this.ownsCloseExecutor = ownsCloseExecutor;
    this.sweeperExecutor = sweeperExecutor;
    this.ownsSweeperExecutor = ownsSweeperExecutor;
    if (this.sweeperExecutor != null && shouldStartSweeper(idleTimeout, maxIdleCount)) {
      long sweepMs =
          Math.max(
              MIN_SWEEP_INTERVAL_MS, Math.min(MAX_SWEEP_INTERVAL_MS, idleTimeout.toMillis() / 2));
      this.sweeperExecutor.scheduleWithFixedDelay(
          this::evictExpiredIdleSessions, sweepMs, sweepMs, TimeUnit.MILLISECONDS);
    }
  }

  private static boolean shouldStartSweeper(Duration idleTimeout, int maxIdleCount) {
    return !idleTimeout.isZero() && maxIdleCount > 0;
  }

  private static ExecutorService createDefaultCloseExecutor() {
    return Executors.newFixedThreadPool(
        2,
        new ThreadFactoryBuilder()
            .setNameFormat("gcs-bidi-session-close-%d")
            .setDaemon(true)
            .build());
  }

  private static ScheduledExecutorService createDefaultSweeperExecutor() {
    return Executors.newSingleThreadScheduledExecutor(
        new ThreadFactoryBuilder()
            .setNameFormat("gcs-bidi-session-sweeper-%d")
            .setDaemon(true)
            .build());
  }

  /**
   * Acquires a multiplexed lease for {@code key}, opening a single-flight session via {@code
   * opener} strictly outside map locks if no reusable session exists. Returns {@code null} if the
   * registry is already closed.
   */
  @Nullable
  Lease acquire(SessionKey key, Supplier<ApiFuture<BlobReadSession>> opener) {
    checkNotNull(key, "key cannot be null");
    checkNotNull(opener, "opener cannot be null");
    if (closed.get()) {
      return null;
    }

    long now = nanoTimeSupplier.getAsLong();
    SharedSession[] acquiredHolder = new SharedSession[1];
    SharedSession[] evictedToClose = new SharedSession[1];
    boolean[] shouldOpen = new boolean[1];
    boolean[] fromIdle = new boolean[1];

    sessions.compute(
        key,
        (k, existing) -> {
          if (closed.get()) {
            return existing;
          }
          if (existing != null) {
            synchronized (existing) {
              if (!existing.retired.get()
                  && !existing.closeScheduled
                  && !isOverMaxAge(existing, now)
                  && !isExpiredIdle(existing, now)) {
                boolean wasIdle = existing.refCount == 0;
                if (wasIdle) {
                  existing.idleSinceNanos = -1L;
                  idleCount.decrementAndGet();
                }
                existing.refCount++;
                acquiredHolder[0] = existing;
                fromIdle[0] = wasIdle;
                return existing;
              }
              if (existing.refCount == 0 && !existing.closeScheduled) {
                existing.closeScheduled = true;
                if (existing.idleSinceNanos >= 0L) {
                  existing.idleSinceNanos = -1L;
                  idleCount.decrementAndGet();
                }
                evictedToClose[0] = existing;
              }
            }
          }
          SharedSession created = new SharedSession(key, now);
          created.refCount = 1;
          acquiredHolder[0] = created;
          shouldOpen[0] = true;
          return created;
        });

    if (evictedToClose[0] != null) {
      scheduleClose(evictedToClose[0]);
    }
    SharedSession acquired = acquiredHolder[0];
    if (acquired == null) {
      return null;
    }

    if (shouldOpen[0]) {
      openSessionOutsideLock(acquired, opener);
    }
    return new Lease(this, acquired, fromIdle[0]);
  }

  private void openSessionOutsideLock(
      SharedSession session, Supplier<ApiFuture<BlobReadSession>> opener) {
    ApiFuture<BlobReadSession> rawFuture;
    try {
      rawFuture = opener.get();
      if (rawFuture == null) {
        throw new IllegalStateException("Session opener returned null future");
      }
    } catch (Throwable t) {
      session.sessionFuture.setException(t);
      retire(session);
      if (t instanceof Error) {
        throw (Error) t;
      }
      return;
    }

    ApiFutures.addCallback(
        rawFuture,
        new ApiFutureCallback<BlobReadSession>() {
          @Override
          public void onSuccess(BlobReadSession result) {
            if (result == null) {
              session.sessionFuture.setException(
                  new IllegalStateException("BlobReadSession future resolved to null"));
              retire(session);
              return;
            }
            if (!session.sessionFuture.set(result)) {
              closeSessionQuietly(result);
            }
          }

          @Override
          public void onFailure(Throwable t) {
            session.sessionFuture.setException(t);
            retire(session);
          }
        },
        MoreExecutors.directExecutor());
  }

  @Nullable
  Lease acquireChildLease(SharedSession session) {
    synchronized (session) {
      if (session.closeScheduled || session.refCount <= 0) {
        return null;
      }
      session.refCount++;
      return new Lease(this, session, /* fromIdle= */ false);
    }
  }

  void retire(SharedSession session) {
    session.retired.set(true);
    boolean[] shouldClose = new boolean[1];
    sessions.computeIfPresent(
        session.key,
        (k, current) -> {
          if (current != session) {
            return current;
          }
          synchronized (session) {
            if (session.refCount == 0 && !session.closeScheduled) {
              session.closeScheduled = true;
              if (session.idleSinceNanos >= 0L) {
                session.idleSinceNanos = -1L;
                idleCount.decrementAndGet();
              }
              shouldClose[0] = true;
            }
          }
          return null;
        });
    if (shouldClose[0]) {
      scheduleClose(session);
    }
  }

  private void release(SharedSession session) {
    long now = nanoTimeSupplier.getAsLong();
    boolean fastClose = false;
    synchronized (session) {
      if (session.refCount <= 0) {
        return;
      }
      session.refCount--;
      if (session.refCount > 0) {
        return;
      }
      if (session.retired.get()
          || closed.get()
          || idleTimeoutNanos <= 0L
          || maxIdleCount <= 0
          || isOverMaxAge(session, now)) {
        if (!session.closeScheduled) {
          session.closeScheduled = true;
          fastClose = true;
        }
      }
    }

    if (fastClose) {
      sessions.remove(session.key, session);
      scheduleClose(session);
      return;
    }

    // Attempt to transition the refCount==0 session into bounded idle linger atomically with map
    // membership so a concurrent acquire() cannot race with eviction.
    boolean[] shouldClose = new boolean[1];
    sessions.compute(
        session.key,
        (k, current) -> {
          synchronized (session) {
            if (session.refCount > 0 || session.closeScheduled) {
              return current;
            }
            if (current == session
                && !session.retired.get()
                && !closed.get()
                && !isOverMaxAge(session, now)
                && tryReserveIdleSlot()) {
              session.idleSinceNanos = now;
              return current;
            }
            session.closeScheduled = true;
            shouldClose[0] = true;
            return current == session ? null : current;
          }
        });

    if (shouldClose[0]) {
      scheduleClose(session);
    }
  }

  private boolean tryReserveIdleSlot() {
    while (true) {
      int current = idleCount.get();
      if (current >= maxIdleCount) {
        return false;
      }
      if (idleCount.compareAndSet(current, current + 1)) {
        return true;
      }
    }
  }

  @VisibleForTesting
  void evictExpiredIdleSessions() {
    long now = nanoTimeSupplier.getAsLong();
    List<SharedSession> toClose = new ArrayList<>();
    for (SessionKey key : sessions.keySet()) {
      sessions.computeIfPresent(
          key,
          (k, session) -> {
            synchronized (session) {
              if (session.refCount > 0 || session.closeScheduled) {
                return session;
              }
              if (closed.get()
                  || session.retired.get()
                  || isExpiredIdle(session, now)
                  || isOverMaxAge(session, now)) {
                session.closeScheduled = true;
                if (session.idleSinceNanos >= 0L) {
                  session.idleSinceNanos = -1L;
                  idleCount.decrementAndGet();
                }
                toClose.add(session);
                return null;
              }
              return session;
            }
          });
    }
    for (SharedSession session : toClose) {
      scheduleClose(session);
    }
  }

  private boolean isOverMaxAge(SharedSession session, long now) {
    return now - session.createdAtNanos >= maxSessionAgeNanos;
  }

  private boolean isExpiredIdle(SharedSession session, long now) {
    return session.refCount == 0
        && session.idleSinceNanos >= 0L
        && now - session.idleSinceNanos >= idleTimeoutNanos;
  }

  private void scheduleClose(SharedSession session) {
    Runnable closeAction =
        () ->
            ApiFutures.addCallback(
                session.sessionFuture,
                new ApiFutureCallback<BlobReadSession>() {
                  @Override
                  public void onSuccess(BlobReadSession resolved) {
                    if (resolved != null) {
                      closeSessionQuietly(resolved);
                    }
                  }

                  @Override
                  public void onFailure(Throwable t) {
                    // Opening failed; nothing to close.
                  }
                },
                runnable -> {
                  try {
                    closeExecutor.execute(runnable);
                  } catch (RejectedExecutionException e) {
                    runnable.run();
                  }
                });
    closeAction.run();
  }

  private static void closeSessionQuietly(BlobReadSession session) {
    try {
      session.close();
    } catch (Exception e) {
      LOG.debug("Exception while closing pooled BlobReadSession", e);
    }
  }

  @VisibleForTesting
  int getActiveMapSize() {
    return sessions.size();
  }

  @VisibleForTesting
  int getIdleCount() {
    return idleCount.get();
  }

  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    if (sweeperExecutor != null && ownsSweeperExecutor) {
      sweeperExecutor.shutdownNow();
    }
    List<SharedSession> toClose = new ArrayList<>();
    for (SessionKey key : sessions.keySet()) {
      sessions.computeIfPresent(
          key,
          (k, session) -> {
            synchronized (session) {
              session.retired.set(true);
              if (session.refCount == 0 && !session.closeScheduled) {
                session.closeScheduled = true;
                if (session.idleSinceNanos >= 0L) {
                  session.idleSinceNanos = -1L;
                  idleCount.decrementAndGet();
                }
                toClose.add(session);
              }
            }
            return null;
          });
    }
    for (SharedSession session : toClose) {
      scheduleClose(session);
    }
    if (ownsCloseExecutor) {
      closeExecutor.shutdown();
    }
  }

  static final class SessionKey {
    private final String bucketName;
    private final String objectName;
    private final long contentGeneration;
    @Nullable private final String userProject;

    SessionKey(
        String bucketName,
        String objectName,
        long contentGeneration,
        @Nullable String userProject) {
      checkArgument(
          contentGeneration > 0L,
          "contentGeneration must be positive for shared sessions, but got: %s",
          contentGeneration);
      this.bucketName = checkNotNull(bucketName, "bucketName cannot be null");
      this.objectName = checkNotNull(objectName, "objectName cannot be null");
      this.contentGeneration = contentGeneration;
      this.userProject = userProject;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof SessionKey)) {
        return false;
      }
      SessionKey that = (SessionKey) o;
      return contentGeneration == that.contentGeneration
          && bucketName.equals(that.bucketName)
          && objectName.equals(that.objectName)
          && Objects.equals(userProject, that.userProject);
    }

    @Override
    public int hashCode() {
      return Objects.hash(bucketName, objectName, contentGeneration, userProject);
    }

    @Override
    public String toString() {
      return "SessionKey{bucket="
          + bucketName
          + ", object="
          + objectName
          + ", generation="
          + contentGeneration
          + ", userProject="
          + userProject
          + "}";
    }
  }

  static final class SharedSession {
    final SessionKey key;
    final SettableApiFuture<BlobReadSession> sessionFuture = SettableApiFuture.create();
    final long createdAtNanos;
    final AtomicBoolean retired = new AtomicBoolean(false);
    int refCount;
    long idleSinceNanos = -1L;
    boolean closeScheduled;

    SharedSession(SessionKey key, long createdAtNanos) {
      this.key = key;
      this.createdAtNanos = createdAtNanos;
    }
  }

  static final class Lease implements AutoCloseable {
    private final GcsBidiSessionRegistry registry;
    private final SharedSession session;
    private final boolean fromIdle;
    private final AtomicBoolean released = new AtomicBoolean(false);

    Lease(GcsBidiSessionRegistry registry, SharedSession session, boolean fromIdle) {
      this.registry = registry;
      this.session = session;
      this.fromIdle = fromIdle;
    }

    ApiFuture<BlobReadSession> getSessionFuture() {
      return session.sessionFuture;
    }

    boolean isFromIdle() {
      return fromIdle;
    }

    void retire() {
      registry.retire(session);
    }

    @Nullable
    Lease acquireChildLease() {
      if (released.get()) {
        return null;
      }
      return registry.acquireChildLease(session);
    }

    @Override
    public void close() {
      if (released.compareAndSet(false, true)) {
        registry.release(session);
      }
    }
  }
}
