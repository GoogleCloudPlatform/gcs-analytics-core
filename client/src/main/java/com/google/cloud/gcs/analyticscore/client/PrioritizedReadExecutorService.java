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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Shared read pool that runs foreground reads ahead of background prefetches.
 *
 * <p>Foreground tasks (submitted via {@link #execute(Runnable)}) run in FIFO order and may use all
 * pool threads. Background prefetch tasks (submitted via {@link #submitLowPriority}) run in FIFO
 * order only when no foreground work is waiting, are capped at {@code maxLowPriorityConcurrency}
 * running at once, and can be promoted to foreground priority via {@link #promote} when a reader
 * waits on their future.
 *
 * <p>Promoting an already-running prefetch is a no-op and intentionally keeps its low-priority slot
 * occupied until that read finishes, preserving the reserved threads for foreground reads.
 *
 * <p>Unlike a standard {@link java.util.concurrent.ExecutorService}, {@link #shutdown()}
 * immediately drops and aborts queued unpromoted prefetches instead of running them, while letting
 * foreground, promoted, and already-running tasks finish.
 *
 * <p>When {@code threadCount == 1}, {@code maxLowPriorityConcurrency} is {@code 1}, so a running
 * prefetch can delay an arriving foreground read until that single read finishes; the foreground
 * read runs immediately next ahead of any queued prefetches.
 */
final class PrioritizedReadExecutorService extends AbstractExecutorService {

  private static final Logger LOG = LoggerFactory.getLogger(PrioritizedReadExecutorService.class);

  private final ThreadPoolExecutor delegate;
  private final int threadCount;
  private final int maxLowPriorityConcurrency;

  private final ReentrantLock lock = new ReentrantLock();
  private final Condition terminationReady = lock.newCondition();
  private final ArrayDeque<Runnable> highPriorityQueue = new ArrayDeque<>();
  private final LinkedHashMap<CompletableFuture<?>, AbortableTask> lowPriorityQueue =
      new LinkedHashMap<>();

  private int dispatchedWorkers;
  private int runningHighPriority;
  private int runningLowPriority;
  private volatile boolean shutdown;
  private boolean shutdownNow;

  PrioritizedReadExecutorService(ThreadPoolExecutor delegate) {
    this(
        delegate,
        Math.max(1, checkNotNull(delegate, "delegate cannot be null").getCorePoolSize() / 2));
  }

  @VisibleForTesting
  PrioritizedReadExecutorService(int threadCount) {
    this(GcsFileSystemImpl.createReadThreadPool(threadCount));
  }

  @VisibleForTesting
  PrioritizedReadExecutorService(int threadCount, int maxLowPriorityConcurrency) {
    this(GcsFileSystemImpl.createReadThreadPool(threadCount), maxLowPriorityConcurrency);
  }

  @VisibleForTesting
  PrioritizedReadExecutorService(ThreadPoolExecutor delegate, int maxLowPriorityConcurrency) {
    checkNotNull(delegate, "delegate cannot be null");
    int delegateThreadCount = delegate.getCorePoolSize();
    checkArgument(
        delegateThreadCount > 0, "delegate corePoolSize must be positive: %s", delegateThreadCount);
    checkArgument(
        maxLowPriorityConcurrency > 0,
        "maxLowPriorityConcurrency must be positive: %s",
        maxLowPriorityConcurrency);
    this.delegate = delegate;
    this.threadCount = delegateThreadCount;
    this.maxLowPriorityConcurrency = Math.min(delegateThreadCount, maxLowPriorityConcurrency);
  }

  @VisibleForTesting
  int getThreadCount() {
    return threadCount;
  }

  @VisibleForTesting
  int getMaxLowPriorityConcurrency() {
    return maxLowPriorityConcurrency;
  }

  @Override
  public void execute(Runnable command) {
    checkNotNull(command, "command cannot be null");
    int workersToDispatch;
    lock.lock();
    try {
      if (shutdown) {
        throw new RejectedExecutionException("PrioritizedReadExecutorService is shut down");
      }
      highPriorityQueue.addLast(command);
      workersToDispatch = reserveWorkersLocked();
    } finally {
      lock.unlock();
    }
    dispatchWorkers(workersToDispatch);
  }

  /**
   * Submits a background prefetch task keyed by its range future.
   *
   * <p>If {@code rangeFuture} is already done, the task is skipped. If {@code rangeFuture}
   * completes while the task is still queued, the queued entry is evicted immediately.
   *
   * @throws RejectedExecutionException if this executor has been shut down
   * @throws IllegalArgumentException if {@code rangeFuture} is already queued
   */
  void submitLowPriority(AbortableTask task, CompletableFuture<?> rangeFuture) {
    checkNotNull(task, "task cannot be null");
    checkNotNull(rangeFuture, "rangeFuture cannot be null");
    if (shutdown) {
      throw new RejectedExecutionException("PrioritizedReadExecutorService is shut down");
    }
    if (rangeFuture.isDone()) {
      return;
    }
    // Wire eviction before queuing or reserving workers so a failure cannot leave an unwired entry
    // or leak dispatchedWorkers.
    CompletableFuture<?> unused =
        rangeFuture.whenComplete((ignored, error) -> removeCompletedLowPriority(rangeFuture));
    int workersToDispatch;
    lock.lock();
    try {
      if (shutdown) {
        throw new RejectedExecutionException("PrioritizedReadExecutorService is shut down");
      }
      if (rangeFuture.isDone()) {
        return;
      }
      checkArgument(!lowPriorityQueue.containsKey(rangeFuture), "rangeFuture is already queued");
      lowPriorityQueue.put(rangeFuture, task);
      workersToDispatch = reserveWorkersLocked();
    } finally {
      lock.unlock();
    }
    dispatchWorkers(workersToDispatch);
  }

  /**
   * Promotes a queued low-priority task keyed by {@code rangeFuture} to foreground priority.
   *
   * <p>This call is idempotent and does nothing if the future is null, already done, already
   * running, or unknown to this executor.
   */
  void promote(@Nullable CompletableFuture<?> rangeFuture) {
    if (rangeFuture == null || rangeFuture.isDone()) {
      return;
    }
    int workersToDispatch;
    lock.lock();
    try {
      AbortableTask task = lowPriorityQueue.remove(rangeFuture);
      if (task == null || rangeFuture.isDone()) {
        return;
      }
      highPriorityQueue.addLast(task);
      workersToDispatch = reserveWorkersLocked();
    } finally {
      lock.unlock();
    }
    dispatchWorkers(workersToDispatch);
  }

  /**
   * Stops accepting new tasks, immediately aborts queued unpromoted prefetches, and lets
   * foreground, promoted, and already-running tasks finish.
   */
  @Override
  public void shutdown() {
    List<AbortableTask> droppedPrefetches;
    lock.lock();
    try {
      shutdown = true;
      droppedPrefetches = new ArrayList<>(lowPriorityQueue.values());
      lowPriorityQueue.clear();
      maybeShutdownDelegateLocked();
    } finally {
      lock.unlock();
    }
    abortPrefetches(droppedPrefetches);
  }

  @Override
  public List<Runnable> shutdownNow() {
    List<Runnable> remainingTasks;
    lock.lock();
    try {
      shutdown = true;
      shutdownNow = true;
      remainingTasks = drainAllQueuesLocked();
      List<Runnable> droppedWorkers = delegate.shutdownNow();
      dispatchedWorkers -= droppedWorkers.size();
      if (dispatchedWorkers == 0) {
        terminationReady.signalAll();
      }
    } finally {
      lock.unlock();
    }
    return remainingTasks;
  }

  @Override
  public boolean isShutdown() {
    lock.lock();
    try {
      return shutdown;
    } finally {
      lock.unlock();
    }
  }

  @Override
  public boolean isTerminated() {
    lock.lock();
    try {
      if (!shutdown || !delegate.isShutdown() || dispatchedWorkers > 0) {
        return false;
      }
    } finally {
      lock.unlock();
    }
    return delegate.isTerminated();
  }

  @Override
  public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
    long remainingNanos = unit.toNanos(timeout);
    lock.lock();
    try {
      while (!(shutdown && delegate.isShutdown() && dispatchedWorkers == 0)) {
        if (remainingNanos <= 0L) {
          return false;
        }
        remainingNanos = terminationReady.awaitNanos(remainingNanos);
      }
    } finally {
      lock.unlock();
    }
    return delegate.awaitTermination(Math.max(0L, remainingNanos), TimeUnit.NANOSECONDS);
  }

  private void removeCompletedLowPriority(CompletableFuture<?> rangeFuture) {
    lock.lock();
    try {
      lowPriorityQueue.remove(rangeFuture);
    } finally {
      lock.unlock();
    }
  }

  private int reserveWorkersLocked() {
    int desiredWorkers = desiredWorkersLocked();
    int toDispatch = Math.max(0, desiredWorkers - dispatchedWorkers);
    dispatchedWorkers += toDispatch;
    return toDispatch;
  }

  private int desiredWorkersLocked() {
    if (shutdownNow) {
      return 0;
    }
    int highDemand = runningHighPriority + highPriorityQueue.size();
    int lowDemand =
        Math.min(maxLowPriorityConcurrency, runningLowPriority + lowPriorityQueue.size());
    return Math.min(threadCount, highDemand + lowDemand);
  }

  private void dispatchWorkers(int count) {
    for (int i = 0; i < count; i++) {
      try {
        delegate.execute(this::runWorkerLoop);
      } catch (RuntimeException | Error failure) {
        if (!handleWorkerDispatchFailure(count - i, failure)) {
          throw failure;
        }
        return;
      }
    }
  }

  private boolean handleWorkerDispatchFailure(int failedCount, Throwable failure) {
    List<Runnable> strandedTasks = Collections.emptyList();
    boolean suppressFailure;
    boolean logSuppressedFailure = false;
    int remainingWorkers;
    lock.lock();
    try {
      dispatchedWorkers -= failedCount;
      remainingWorkers = dispatchedWorkers;
      if (remainingWorkers == 0) {
        terminationReady.signalAll();
      }
      if (shutdownNow) {
        suppressFailure = failure instanceof RejectedExecutionException;
      } else if (remainingWorkers > 0) {
        // Active workers drain the queues; if every concurrent worker dispatch fails, the last
        // failing caller sees zero remaining workers and drains and aborts all queued tasks.
        suppressFailure = true;
        logSuppressedFailure = true;
      } else {
        suppressFailure = false;
        strandedTasks = drainAllQueuesLocked();
        maybeShutdownDelegateLocked();
      }
    } finally {
      lock.unlock();
    }
    if (logSuppressedFailure) {
      LOG.warn(
          "Failed to dispatch {} worker(s); {} active worker(s) remain to drain queued reads",
          failedCount,
          remainingWorkers,
          failure);
    }
    abortTasks(strandedTasks, failure);
    return suppressFailure;
  }

  private void runWorkerLoop() {
    boolean exitedNormally = false;
    PulledTask completedTask = null;
    Throwable uncaught = null;
    try {
      while (true) {
        PulledTask nextTask;
        lock.lock();
        try {
          if (completedTask != null) {
            decrementRunningLocked(completedTask.lowPriority);
            completedTask = null;
          }
          nextTask = pullNextTaskLocked();
          if (nextTask == null) {
            dispatchedWorkers--;
            maybeShutdownDelegateLocked();
            if (dispatchedWorkers == 0) {
              terminationReady.signalAll();
            }
            exitedNormally = true;
            break;
          }
          completedTask = nextTask;
        } finally {
          lock.unlock();
        }
        try {
          nextTask.task.run();
        } finally {
          // Clear any interrupt flag left by the finished task before re-acquiring the lock so
          // stale interrupts do not bleed into the next task while preserving shutdownNow checks.
          Thread.interrupted();
        }
      }
    } catch (Throwable failure) {
      uncaught = failure;
      throw failure;
    } finally {
      if (!exitedNormally) {
        handleAbnormalWorkerExit(completedTask, uncaught);
      }
    }
  }

  private void handleAbnormalWorkerExit(
      @Nullable PulledTask completedTask, @Nullable Throwable uncaught) {
    try {
      onWorkerAbnormalExit(completedTask);
    } catch (Throwable exitFailure) {
      if (uncaught == null) {
        throw exitFailure;
      }
      if (exitFailure != uncaught) {
        uncaught.addSuppressed(exitFailure);
      }
    }
  }

  @Nullable
  private PulledTask pullNextTaskLocked() {
    if (shutdownNow) {
      return null;
    }
    Runnable highTask = highPriorityQueue.pollFirst();
    if (highTask != null) {
      PulledTask pulled = new PulledTask(highTask, /* lowPriority= */ false);
      runningHighPriority++;
      return pulled;
    }
    if (runningLowPriority < maxLowPriorityConcurrency) {
      AbortableTask lowTask = pollNextUndoneLowPriorityLocked();
      if (lowTask != null) {
        PulledTask pulled = new PulledTask(lowTask, /* lowPriority= */ true);
        runningLowPriority++;
        return pulled;
      }
    }
    return null;
  }

  @Nullable
  private AbortableTask pollNextUndoneLowPriorityLocked() {
    Iterator<Map.Entry<CompletableFuture<?>, AbortableTask>> iterator =
        lowPriorityQueue.entrySet().iterator();
    while (iterator.hasNext()) {
      Map.Entry<CompletableFuture<?>, AbortableTask> entry = iterator.next();
      iterator.remove();
      if (!entry.getKey().isDone()) {
        return entry.getValue();
      }
    }
    return null;
  }

  private void decrementRunningLocked(boolean lowPriority) {
    if (lowPriority) {
      runningLowPriority--;
    } else {
      runningHighPriority--;
    }
  }

  private void onWorkerAbnormalExit(@Nullable PulledTask completedTask) {
    int replacements;
    lock.lock();
    try {
      if (completedTask != null) {
        decrementRunningLocked(completedTask.lowPriority);
      }
      dispatchedWorkers--;
      replacements = reserveWorkersLocked();
      maybeShutdownDelegateLocked();
      if (dispatchedWorkers == 0) {
        terminationReady.signalAll();
      }
    } finally {
      lock.unlock();
    }
    if (replacements > 0) {
      dispatchWorkers(replacements);
    }
  }

  private void maybeShutdownDelegateLocked() {
    if (shutdown && !delegate.isShutdown() && dispatchedWorkers == 0) {
      delegate.shutdown();
      terminationReady.signalAll();
    }
  }

  private List<Runnable> drainAllQueuesLocked() {
    List<Runnable> drained = new ArrayList<>(highPriorityQueue.size() + lowPriorityQueue.size());
    drained.addAll(highPriorityQueue);
    highPriorityQueue.clear();
    drained.addAll(lowPriorityQueue.values());
    lowPriorityQueue.clear();
    return drained;
  }

  private static void abortPrefetches(List<AbortableTask> tasks) {
    if (tasks.isEmpty()) {
      return;
    }
    IOException cause = new IOException("Prefetch cancelled because read executor is shut down");
    Throwable primary = null;
    for (AbortableTask task : tasks) {
      try {
        task.abort(cause);
      } catch (RuntimeException | Error failure) {
        if (primary == null) {
          primary = failure;
        } else if (failure != primary) {
          primary.addSuppressed(failure);
        }
      }
    }
    if (primary != null) {
      Throwables.throwIfUnchecked(primary);
    }
  }

  private static void abortTasks(List<Runnable> tasks, Throwable cause) {
    for (Runnable task : tasks) {
      try {
        if (task instanceof AbortableTask) {
          ((AbortableTask) task).abort(cause);
        } else if (task instanceof Future<?>) {
          ((Future<?>) task).cancel(/* mayInterruptIfRunning= */ false);
        }
      } catch (RuntimeException | Error failure) {
        if (failure != cause) {
          cause.addSuppressed(failure);
        }
      }
    }
  }

  private static final class PulledTask {
    private final Runnable task;
    private final boolean lowPriority;

    private PulledTask(Runnable task, boolean lowPriority) {
      this.task = task;
      this.lowPriority = lowPriority;
    }
  }
}
