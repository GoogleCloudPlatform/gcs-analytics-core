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
import com.google.common.util.concurrent.ThreadFactoryBuilder;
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
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import javax.annotation.Nullable;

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
 * <p>When {@code threadCount == 1}, {@code maxLowPriorityConcurrency} is {@code 1}, so a running
 * prefetch can delay an arriving foreground read until that single read finishes; the foreground
 * read runs immediately next ahead of any queued prefetches.
 */
final class PrioritizedReadExecutorService extends AbstractExecutorService {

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
  private boolean shutdown;
  private boolean shutdownNow;

  PrioritizedReadExecutorService(int threadCount) {
    this(threadCount, Math.max(1, threadCount / 2));
  }

  @VisibleForTesting
  PrioritizedReadExecutorService(int threadCount, int maxLowPriorityConcurrency) {
    this(createReadThreadPool(threadCount), maxLowPriorityConcurrency);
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

  static ThreadPoolExecutor createReadThreadPool(int threadCount) {
    checkArgument(threadCount > 0, "threadCount must be positive: %s", threadCount);
    return new ThreadPoolExecutor(
        threadCount,
        threadCount,
        0L,
        TimeUnit.MILLISECONDS,
        new LinkedBlockingQueue<>(),
        new ThreadFactoryBuilder()
            .setNameFormat("gcs-filesystem-range-pool-%d")
            .setDaemon(true)
            .build());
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
    CompletableFuture<?> unused =
        rangeFuture.whenComplete((ignored, error) -> removeCompletedLowPriority(rangeFuture));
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
      if (task == null) {
        return;
      }
      highPriorityQueue.addLast(task);
      workersToDispatch = reserveWorkersLocked();
    } finally {
      lock.unlock();
    }
    dispatchWorkers(workersToDispatch);
  }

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
        shutdown
            ? runningLowPriority
            : Math.min(maxLowPriorityConcurrency, runningLowPriority + lowPriorityQueue.size());
    return Math.min(threadCount, highDemand + lowDemand);
  }

  private void dispatchWorkers(int count) {
    for (int i = 0; i < count; i++) {
      try {
        delegate.execute(this::runWorkerLoop);
      } catch (RuntimeException | Error failure) {
        handleWorkerDispatchFailure(count - i, failure);
        return;
      }
    }
  }

  private void handleWorkerDispatchFailure(int failedCount, Throwable failure) {
    List<Runnable> strandedTasks = Collections.emptyList();
    boolean suppressRejection;
    lock.lock();
    try {
      dispatchedWorkers -= failedCount;
      if (dispatchedWorkers == 0) {
        terminationReady.signalAll();
      }
      suppressRejection = shutdownNow && failure instanceof RejectedExecutionException;
      if (!shutdownNow) {
        if (dispatchedWorkers == 0
            && (!highPriorityQueue.isEmpty() || !lowPriorityQueue.isEmpty())) {
          strandedTasks = drainAllQueuesLocked();
        }
        maybeShutdownDelegateLocked();
      }
    } finally {
      lock.unlock();
    }
    abortTasks(strandedTasks, failure);
    if (suppressRejection) {
      return;
    }
    if (failure instanceof RuntimeException) {
      throw (RuntimeException) failure;
    }
    throw (Error) failure;
  }

  private void runWorkerLoop() {
    boolean exitedNormally = false;
    PulledTask completedTask = null;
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
    } finally {
      if (!exitedNormally) {
        onWorkerAbnormalExit(completedTask);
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
    if (!shutdown && runningLowPriority < maxLowPriorityConcurrency) {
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
    if (shutdown
        && !delegate.isShutdown()
        && dispatchedWorkers == 0
        && highPriorityQueue.isEmpty()) {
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
    IOException cause = new IOException("Prefetch cancelled because GcsFileSystem is closed");
    for (AbortableTask task : tasks) {
      task.abort(cause);
    }
  }

  private static void abortTasks(List<Runnable> tasks, Throwable cause) {
    for (Runnable task : tasks) {
      if (task instanceof AbortableTask) {
        ((AbortableTask) task).abort(cause);
      } else if (task instanceof Future<?>) {
        ((Future<?>) task).cancel(/* mayInterruptIfRunning= */ false);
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
