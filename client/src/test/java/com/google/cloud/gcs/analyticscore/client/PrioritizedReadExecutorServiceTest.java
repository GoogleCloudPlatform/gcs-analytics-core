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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class PrioritizedReadExecutorServiceTest {

  private static final long TIMEOUT_SECONDS = 5L;

  @Test
  void constructor_nonPositiveThreadCount_throwsIllegalArgumentException() {
    assertThrows(IllegalArgumentException.class, () -> new PrioritizedReadExecutorService(0));
    assertThrows(IllegalArgumentException.class, () -> new PrioritizedReadExecutorService(-1));
  }

  @Test
  void constructor_nonPositiveLowPriorityCap_throwsIllegalArgumentException() {
    assertThrows(IllegalArgumentException.class, () -> new PrioritizedReadExecutorService(4, 0));
    assertThrows(IllegalArgumentException.class, () -> new PrioritizedReadExecutorService(4, -2));
  }

  @Test
  void constructor_delegateWithZeroCoreThreads_throwsIllegalArgumentException() {
    ThreadPoolExecutor zeroCoreDelegate =
        new ThreadPoolExecutor(0, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
    try {
      assertThrows(
          IllegalArgumentException.class,
          () -> new PrioritizedReadExecutorService(zeroCoreDelegate, 1));
    } finally {
      zeroCoreDelegate.shutdownNow();
    }
  }

  @Test
  void constructor_defaultLowPriorityCap_isHalfThreadsWithMinimumOne() {
    PrioritizedReadExecutorService singleThread = new PrioritizedReadExecutorService(1);
    PrioritizedReadExecutorService fourThreads = new PrioritizedReadExecutorService(4);
    PrioritizedReadExecutorService fiveThreads = new PrioritizedReadExecutorService(5);
    PrioritizedReadExecutorService clamped = new PrioritizedReadExecutorService(2, 8);
    try {
      assertThat(singleThread.getMaxLowPriorityConcurrency()).isEqualTo(1);
      assertThat(fourThreads.getMaxLowPriorityConcurrency()).isEqualTo(2);
      assertThat(fiveThreads.getMaxLowPriorityConcurrency()).isEqualTo(2);
      assertThat(clamped.getMaxLowPriorityConcurrency()).isEqualTo(2);
    } finally {
      singleThread.shutdownNow();
      fourThreads.shutdownNow();
      fiveThreads.shutdownNow();
      clamped.shutdownNow();
    }
  }

  @Test
  void execute_runsForegroundTasksAheadOfQueuedLowPriorityTasksInFifoOrder() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(1, 1);
    CountDownLatch blockerStarted = new CountDownLatch(1);
    CountDownLatch releaseBlocker = new CountDownLatch(1);
    CountDownLatch allFinished = new CountDownLatch(4);
    List<String> order = Collections.synchronizedList(new ArrayList<>());

    try {
      executor.execute(
          () -> {
            blockerStarted.countDown();
            await(releaseBlocker);
          });
      assertThat(blockerStarted.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();

      executor.submitLowPriority(
          recordingTask("low-1", order, allFinished), new CompletableFuture<>());
      executor.submitLowPriority(
          recordingTask("low-2", order, allFinished), new CompletableFuture<>());
      executor.execute(recordingTask("high-1", order, allFinished));
      executor.execute(recordingTask("high-2", order, allFinished));

      releaseBlocker.countDown();
      assertThat(allFinished.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(order).containsExactly("high-1", "high-2", "low-1", "low-2").inOrder();
    } finally {
      releaseBlocker.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void submitLowPriority_capsConcurrentPrefetchesAndLeavesThreadsFreeForForeground()
      throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(4, 2);
    CountDownLatch twoLowStarted = new CountDownLatch(2);
    CountDownLatch releaseLow = new CountDownLatch(1);
    CountDownLatch low3Started = new CountDownLatch(1);
    AtomicInteger activeLow = new AtomicInteger();
    AtomicInteger maxActiveLow = new AtomicInteger();

    try {
      for (int i = 0; i < 2; i++) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        executor.submitLowPriority(
            abortable(
                () -> {
                  int current = activeLow.incrementAndGet();
                  maxActiveLow.accumulateAndGet(current, Math::max);
                  twoLowStarted.countDown();
                  await(releaseLow);
                  activeLow.decrementAndGet();
                  future.complete(null);
                },
                future),
            future);
      }
      CompletableFuture<Void> low3Future = new CompletableFuture<>();
      executor.submitLowPriority(
          abortable(
              () -> {
                int current = activeLow.incrementAndGet();
                maxActiveLow.accumulateAndGet(current, Math::max);
                low3Started.countDown();
                activeLow.decrementAndGet();
                low3Future.complete(null);
              },
              low3Future),
          low3Future);

      assertThat(twoLowStarted.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      // Foreground work runs immediately on the reserved threads while low-priority slots are full.
      Future<String> foreground = executor.submit(() -> "fg-done");
      assertThat(foreground.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isEqualTo("fg-done");
      assertThat(low3Started.getCount()).isEqualTo(1);

      releaseLow.countDown();
      assertThat(low3Started.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(maxActiveLow.get()).isEqualTo(2);
    } finally {
      releaseLow.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void singleThreadPool_allowsOneIdlePrefetchAndRunsArrivingForegroundNext() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(1);
    CountDownLatch firstLowStarted = new CountDownLatch(1);
    CountDownLatch releaseFirstLow = new CountDownLatch(1);
    CountDownLatch allDone = new CountDownLatch(2);
    List<String> order = Collections.synchronizedList(new ArrayList<>());

    try {
      CompletableFuture<Void> firstFuture = new CompletableFuture<>();
      executor.submitLowPriority(
          abortable(
              () -> {
                firstLowStarted.countDown();
                await(releaseFirstLow);
                firstFuture.complete(null);
              },
              firstFuture),
          firstFuture);
      assertThat(firstLowStarted.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();

      executor.submitLowPriority(recordingTask("low-2", order, allDone), new CompletableFuture<>());
      executor.execute(recordingTask("high-1", order, allDone));

      releaseFirstLow.countDown();
      assertThat(allDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(order).containsExactly("high-1", "low-2").inOrder();
    } finally {
      releaseFirstLow.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void promote_queuedLowPriorityTask_usesForegroundThreadImmediately() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(2, 1);
    CountDownLatch low1Started = new CountDownLatch(1);
    CountDownLatch releaseLow1 = new CountDownLatch(1);
    CountDownLatch low2Started = new CountDownLatch(1);

    try {
      CompletableFuture<Void> low1Future = new CompletableFuture<>();
      executor.submitLowPriority(
          abortable(
              () -> {
                low1Started.countDown();
                await(releaseLow1);
                low1Future.complete(null);
              },
              low1Future),
          low1Future);
      assertThat(low1Started.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();

      CompletableFuture<Void> low2Future = new CompletableFuture<>();
      executor.submitLowPriority(
          abortable(
              () -> {
                low2Started.countDown();
                low2Future.complete(null);
              },
              low2Future),
          low2Future);

      executor.promote(low2Future);
      // Calling promote repeatedly must remain a safe no-op.
      executor.promote(low2Future);
      executor.promote(null);
      executor.promote(new CompletableFuture<>());

      assertThat(low2Started.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(low2Future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isNull();
    } finally {
      releaseLow1.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void submitLowPriority_futureCompletedWhileQueued_evictsTaskWithoutRunning() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(1, 1);
    CountDownLatch blockerStarted = new CountDownLatch(1);
    CountDownLatch releaseBlocker = new CountDownLatch(1);
    CountDownLatch sentinelDone = new CountDownLatch(1);
    AtomicBoolean cancelledTaskRan = new AtomicBoolean();
    AtomicBoolean completedTaskRan = new AtomicBoolean();

    try {
      executor.execute(
          () -> {
            blockerStarted.countDown();
            await(releaseBlocker);
          });
      assertThat(blockerStarted.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();

      CompletableFuture<Void> cancelledFuture = new CompletableFuture<>();
      executor.submitLowPriority(
          abortable(() -> cancelledTaskRan.set(true), cancelledFuture), cancelledFuture);
      CompletableFuture<Void> externallyCompletedFuture = new CompletableFuture<>();
      executor.submitLowPriority(
          abortable(() -> completedTaskRan.set(true), externallyCompletedFuture),
          externallyCompletedFuture);

      cancelledFuture.cancel(/* mayInterruptIfRunning= */ false);
      externallyCompletedFuture.complete(null);

      CompletableFuture<Void> sentinelFuture = new CompletableFuture<>();
      executor.submitLowPriority(
          abortable(
              () -> {
                sentinelFuture.complete(null);
                sentinelDone.countDown();
              },
              sentinelFuture),
          sentinelFuture);

      releaseBlocker.countDown();
      assertThat(sentinelDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(cancelledTaskRan.get()).isFalse();
      assertThat(completedTaskRan.get()).isFalse();
    } finally {
      releaseBlocker.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void submitLowPriority_alreadyDoneFuture_skipsExecution() {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(2, 1);
    AtomicBoolean ran = new AtomicBoolean();
    CompletableFuture<Void> doneFuture = CompletableFuture.completedFuture(null);
    try {
      executor.submitLowPriority(abortable(() -> ran.set(true), doneFuture), doneFuture);

      assertThat(ran.get()).isFalse();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void submitLowPriority_duplicateQueuedFuture_throwsIllegalArgumentException() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(1, 1);
    CountDownLatch blockerStarted = new CountDownLatch(1);
    CountDownLatch releaseBlocker = new CountDownLatch(1);
    try {
      executor.execute(
          () -> {
            blockerStarted.countDown();
            await(releaseBlocker);
          });
      assertThat(blockerStarted.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();

      CompletableFuture<Void> future = new CompletableFuture<>();
      executor.submitLowPriority(abortable(() -> {}, future), future);

      assertThrows(
          IllegalArgumentException.class,
          () -> executor.submitLowPriority(abortable(() -> {}, future), future));
    } finally {
      releaseBlocker.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void workerLoop_clearsStaleInterruptFlagBetweenTasks() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(1, 1);
    AtomicReference<Boolean> secondTaskSawInterrupt = new AtomicReference<>();
    CountDownLatch bothDone = new CountDownLatch(2);

    try {
      executor.execute(
          () -> {
            Thread.currentThread().interrupt();
            bothDone.countDown();
          });
      executor.execute(
          () -> {
            secondTaskSawInterrupt.set(Thread.currentThread().isInterrupted());
            bothDone.countDown();
          });

      assertThat(bothDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(secondTaskSawInterrupt.get()).isFalse();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void workerLoop_taskThrowsRuntimeException_preservesSlotsAndRunsNextQueuedTask()
      throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(1, 1);
    CountDownLatch secondRan = new CountDownLatch(1);

    try {
      CompletableFuture<Void> failingFuture = new CompletableFuture<>();
      executor.submitLowPriority(
          abortable(
              () -> {
                throw new IllegalStateException("simulated failure");
              },
              failingFuture),
          failingFuture);
      CompletableFuture<Void> nextFuture = new CompletableFuture<>();
      executor.submitLowPriority(
          abortable(
              () -> {
                nextFuture.complete(null);
                secondRan.countDown();
              },
              nextFuture),
          nextFuture);

      assertThat(secondRan.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void shutdown_abortsQueuedPrefetchesImmediatelyWhileCompletingForegroundAndPromotedTasks()
      throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(1, 1);
    CountDownLatch blockerStarted = new CountDownLatch(1);
    CountDownLatch releaseBlocker = new CountDownLatch(1);
    AtomicBoolean foregroundRan = new AtomicBoolean();
    AtomicBoolean promotedRan = new AtomicBoolean();
    AtomicBoolean unpromotedRan = new AtomicBoolean();

    try {
      executor.execute(
          () -> {
            blockerStarted.countDown();
            await(releaseBlocker);
          });
      assertThat(blockerStarted.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();

      CompletableFuture<Void> promotedFuture = new CompletableFuture<>();
      executor.submitLowPriority(
          abortable(
              () -> {
                promotedRan.set(true);
                promotedFuture.complete(null);
              },
              promotedFuture),
          promotedFuture);
      executor.promote(promotedFuture);

      CompletableFuture<Void> unpromotedFuture = new CompletableFuture<>();
      executor.submitLowPriority(
          abortable(() -> unpromotedRan.set(true), unpromotedFuture), unpromotedFuture);
      executor.execute(() -> foregroundRan.set(true));

      executor.shutdown();

      assertThat(executor.isShutdown()).isTrue();
      assertThat(unpromotedFuture.isCompletedExceptionally()).isTrue();
      assertThrows(RejectedExecutionException.class, () -> executor.execute(() -> {}));
      assertThrows(
          RejectedExecutionException.class,
          () ->
              executor.submitLowPriority(
                  abortable(() -> {}, new CompletableFuture<>()), new CompletableFuture<>()));

      releaseBlocker.countDown();
      assertThat(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(executor.isTerminated()).isTrue();
      assertThat(promotedRan.get()).isTrue();
      assertThat(foregroundRan.get()).isTrue();
      assertThat(unpromotedRan.get()).isFalse();
    } finally {
      releaseBlocker.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void shutdownNow_returnsRawQueuedAbortableAndFutureTasksAndTerminates() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(1, 1);
    CountDownLatch blockerStarted = new CountDownLatch(1);
    CountDownLatch blockerInterrupted = new CountDownLatch(1);

    executor.execute(
        () -> {
          blockerStarted.countDown();
          try {
            new CountDownLatch(1).await();
          } catch (InterruptedException e) {
            blockerInterrupted.countDown();
            Thread.currentThread().interrupt();
          }
        });
    assertThat(blockerStarted.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();

    CompletableFuture<Void> fgFuture = new CompletableFuture<>();
    AbortableTask fgTask = abortable(() -> fgFuture.complete(null), fgFuture);
    executor.execute(fgTask);
    Future<?> submittedFuture = executor.submit(() -> {});
    CompletableFuture<Void> lowFuture = new CompletableFuture<>();
    AbortableTask lowTask = abortable(() -> lowFuture.complete(null), lowFuture);
    executor.submitLowPriority(lowTask, lowFuture);

    List<Runnable> remaining = executor.shutdownNow();

    assertThat(blockerInterrupted.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
    assertThat(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
    assertThat(executor.isTerminated()).isTrue();
    assertThat(remaining).hasSize(3);
    assertThat(remaining.get(0)).isSameInstanceAs(fgTask);
    assertThat(remaining.get(1)).isInstanceOf(Future.class);
    assertThat(remaining.get(1)).isSameInstanceAs(submittedFuture);
    assertThat(remaining.get(2)).isSameInstanceAs(lowTask);
  }

  @Test
  void awaitTermination_beforeShutdown_returnsFalse() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(2, 1);
    try {
      assertThat(executor.isTerminated()).isFalse();
      assertThat(executor.awaitTermination(10, TimeUnit.MILLISECONDS)).isFalse();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void shutdown_whileLowPriorityTaskRunning_letsRunningFinishAndAbortsQueued() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(2, 1);
    CountDownLatch low1Started = new CountDownLatch(1);
    CountDownLatch releaseLow1 = new CountDownLatch(1);
    AtomicBoolean low2Ran = new AtomicBoolean();
    CompletableFuture<Void> low1Future = new CompletableFuture<>();
    CompletableFuture<Void> low2Future = new CompletableFuture<>();

    try {
      executor.submitLowPriority(
          abortable(
              () -> {
                low1Started.countDown();
                await(releaseLow1);
                low1Future.complete(null);
              },
              low1Future),
          low1Future);
      assertThat(low1Started.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      executor.submitLowPriority(abortable(() -> low2Ran.set(true), low2Future), low2Future);

      executor.shutdown();

      assertThat(executor.isTerminated()).isFalse();
      assertThat(executor.awaitTermination(20, TimeUnit.MILLISECONDS)).isFalse();
      assertThat(low2Future.isCompletedExceptionally()).isTrue();

      releaseLow1.countDown();
      assertThat(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(executor.isTerminated()).isTrue();
      assertThat(low1Future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isNull();
      assertThat(low2Ran.get()).isFalse();
    } finally {
      releaseLow1.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void dispatchFailure_delegateThrowsError_abortsStrandedTasksAndRethrows() {
    ThreadPoolExecutor failingDelegate =
        new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
          @Override
          public void execute(Runnable command) {
            throw new OutOfMemoryError("cannot create thread");
          }
        };
    PrioritizedReadExecutorService executor =
        new PrioritizedReadExecutorService(failingDelegate, 1);
    CompletableFuture<Void> taskFuture = new CompletableFuture<>();
    try {
      assertThrows(OutOfMemoryError.class, () -> executor.execute(abortable(() -> {}, taskFuture)));
      assertThat(taskFuture.isCompletedExceptionally()).isTrue();
    } finally {
      failingDelegate.shutdownNow();
    }
  }

  @Test
  void dispatchFailure_delegateThrowsErrorWithSubmittedFuture_cancelsFutureAndRethrows() {
    ThreadPoolExecutor failingDelegate =
        new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
          @Override
          public void execute(Runnable command) {
            throw new OutOfMemoryError("cannot create thread");
          }
        };
    PrioritizedReadExecutorService executor =
        new PrioritizedReadExecutorService(failingDelegate, 1);
    FutureTask<Void> queuedFuture = new FutureTask<>(() -> {}, null);
    try {
      assertThrows(OutOfMemoryError.class, () -> executor.execute(queuedFuture));
      assertThat(queuedFuture.isCancelled()).isTrue();
    } finally {
      failingDelegate.shutdownNow();
    }
  }

  @Test
  void dispatchFailure_delegateRejectsWhileRunning_abortsStrandedTasksAndRethrows() {
    ThreadPoolExecutor rejectingDelegate =
        new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
          @Override
          public void execute(Runnable command) {
            throw new RejectedExecutionException("unexpected delegate rejection");
          }
        };
    PrioritizedReadExecutorService executor =
        new PrioritizedReadExecutorService(rejectingDelegate, 1);
    CompletableFuture<Void> taskFuture = new CompletableFuture<>();
    try {
      assertThrows(
          RejectedExecutionException.class,
          () -> executor.execute(abortable(() -> {}, taskFuture)));
      assertThat(taskFuture.isCompletedExceptionally()).isTrue();
    } finally {
      rejectingDelegate.shutdownNow();
    }
  }

  @Test
  void dispatchFailure_delegateRejectsAfterShutdownNow_suppressesRejectionAndTerminates()
      throws Exception {
    AtomicReference<PrioritizedReadExecutorService> executorRef = new AtomicReference<>();
    AtomicReference<List<Runnable>> drainedRef = new AtomicReference<>();
    ThreadPoolExecutor racingDelegate =
        new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
          @Override
          public void execute(Runnable command) {
            drainedRef.set(executorRef.get().shutdownNow());
            throw new RejectedExecutionException("raced shutdownNow");
          }
        };
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(racingDelegate, 1);
    executorRef.set(executor);
    CompletableFuture<Void> taskFuture = new CompletableFuture<>();
    AbortableTask task = abortable(() -> taskFuture.complete(null), taskFuture);

    try {
      executor.execute(task);

      assertThat(drainedRef.get()).containsExactly(task);
      assertThat(taskFuture.isDone()).isFalse();
      assertThat(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(executor.isTerminated()).isTrue();
    } finally {
      racingDelegate.shutdownNow();
    }
  }

  private static AbortableTask recordingTask(
      String label, List<String> order, CountDownLatch done) {
    return new AbortableTask() {
      @Override
      public void run() {
        order.add(label);
        done.countDown();
      }

      @Override
      public void abort(Throwable cause) {
        done.countDown();
      }
    };
  }

  private static AbortableTask abortable(Runnable runnable, CompletableFuture<?> future) {
    return new AbortableTask() {
      @Override
      public void run() {
        runnable.run();
      }

      @Override
      public void abort(Throwable cause) {
        future.completeExceptionally(cause);
      }
    };
  }

  private static void await(CountDownLatch latch) {
    try {
      if (!latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
        throw new AssertionError("Timed out waiting for latch");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError("Interrupted waiting for latch", e);
    }
  }
}
