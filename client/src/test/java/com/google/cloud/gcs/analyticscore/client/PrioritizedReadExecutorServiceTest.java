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

import com.google.common.base.Throwables;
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
import java.util.function.BiConsumer;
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
    try {
      assertThat(singleThread.getMaxLowPriorityConcurrency()).isEqualTo(1);
      assertThat(fourThreads.getMaxLowPriorityConcurrency()).isEqualTo(2);
      assertThat(fiveThreads.getMaxLowPriorityConcurrency()).isEqualTo(2);
    } finally {
      singleThread.shutdownNow();
      fourThreads.shutdownNow();
      fiveThreads.shutdownNow();
    }
  }

  @Test
  void constructor_lowPriorityCapExceedingThreadCount_clampsToThreadCount() {
    PrioritizedReadExecutorService clamped = new PrioritizedReadExecutorService(2, 8);
    try {
      assertThat(clamped.getMaxLowPriorityConcurrency()).isEqualTo(2);
    } finally {
      clamped.shutdownNow();
    }
  }

  @Test
  void execute_runsForegroundTasksAheadOfQueuedLowPriorityTasksInFifoOrder() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(1, 1);
    CountDownLatch allFinished = new CountDownLatch(4);
    List<String> order = Collections.synchronizedList(new ArrayList<>());

    try (BlockingTask blocker = startBlockingForegroundTask(executor)) {
      executor.submitLowPriority(
          recordingTask("low-1", order, allFinished), new CompletableFuture<>());
      executor.submitLowPriority(
          recordingTask("low-2", order, allFinished), new CompletableFuture<>());
      executor.execute(recordingTask("high-1", order, allFinished));
      executor.execute(recordingTask("high-2", order, allFinished));

      blocker.release();
      assertThat(allFinished.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(order).containsExactly("high-1", "high-2", "low-1", "low-2").inOrder();
    } finally {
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
    CountDownLatch allDone = new CountDownLatch(2);
    List<String> order = Collections.synchronizedList(new ArrayList<>());

    try (BlockingLowPriorityTask firstLow = startBlockingLowPriorityTask(executor)) {
      executor.submitLowPriority(recordingTask("low-2", order, allDone), new CompletableFuture<>());
      executor.execute(recordingTask("high-1", order, allDone));

      firstLow.release();
      assertThat(allDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(order).containsExactly("high-1", "low-2").inOrder();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void promote_queuedLowPriorityTask_usesForegroundThreadImmediately() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(2, 1);
    CountDownLatch low2Started = new CountDownLatch(1);

    try (BlockingLowPriorityTask low1 = startBlockingLowPriorityTask(executor)) {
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

      assertThat(low2Started.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(low2Future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isNull();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void promote_nullDoneUnknownOrDuplicateFuture_isNoOp() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(2, 1);
    CountDownLatch low2Done = new CountDownLatch(1);

    try (BlockingLowPriorityTask low1 = startBlockingLowPriorityTask(executor)) {
      CompletableFuture<Void> low2Future = new CompletableFuture<>();
      executor.submitLowPriority(
          abortable(
              () -> {
                low2Future.complete(null);
                low2Done.countDown();
              },
              low2Future),
          low2Future);

      executor.promote(null);
      executor.promote(CompletableFuture.completedFuture(null));
      executor.promote(new CompletableFuture<>());
      executor.promote(low2Future);
      executor.promote(low2Future);

      assertThat(low2Done.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(low2Future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isNull();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void promote_runningLowPriorityTask_keepsLowPrioritySlotOccupied() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(2, 1);
    CountDownLatch low2Started = new CountDownLatch(1);

    try (BlockingLowPriorityTask low1 = startBlockingLowPriorityTask(executor)) {
      CompletableFuture<Void> low2Future = new CompletableFuture<>();
      executor.submitLowPriority(
          abortable(
              () -> {
                low2Started.countDown();
                low2Future.complete(null);
              },
              low2Future),
          low2Future);

      executor.promote(low1.future);
      Future<String> foreground = executor.submit(() -> "fg-done");
      assertThat(foreground.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isEqualTo("fg-done");
      assertThat(low2Started.getCount()).isEqualTo(1);

      low1.release();
      assertThat(low2Started.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(low2Future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isNull();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void submitLowPriority_futureCompletedWhileQueued_evictsTaskWithoutRunning() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(1, 1);
    CountDownLatch sentinelDone = new CountDownLatch(1);
    AtomicBoolean cancelledTaskRan = new AtomicBoolean();
    AtomicBoolean completedTaskRan = new AtomicBoolean();

    try (BlockingTask blocker = startBlockingForegroundTask(executor)) {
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

      blocker.release();
      assertThat(sentinelDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(cancelledTaskRan.get()).isFalse();
      assertThat(completedTaskRan.get()).isFalse();
    } finally {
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
    try (BlockingTask blocker = startBlockingForegroundTask(executor)) {
      CompletableFuture<Void> future = new CompletableFuture<>();
      executor.submitLowPriority(abortable(() -> {}, future), future);

      assertThrows(
          IllegalArgumentException.class,
          () -> executor.submitLowPriority(abortable(() -> {}, future), future));
    } finally {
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
  void pollNextLowPriority_futureCompletedBeforeEvictionCallback_skipsDoneEntry() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(1, 1);
    CountDownLatch callbackEntered = new CountDownLatch(1);
    CountDownLatch releaseCallback = new CountDownLatch(1);
    CountDownLatch sentinelDone = new CountDownLatch(1);
    AtomicBoolean completedTaskRan = new AtomicBoolean();
    CompletableFuture<Void> completedFuture = new CompletableFuture<>();
    Thread completer = new Thread(() -> completedFuture.complete(null));

    try (BlockingTask blocker = startBlockingForegroundTask(executor)) {
      executor.submitLowPriority(
          abortable(() -> completedTaskRan.set(true), completedFuture), completedFuture);
      // Relies on OpenJDK's LIFO CompletableFuture completion stack to pause before the executor's
      // earlier eviction callback runs, leaving the completed entry in the queue during polling.
      CompletableFuture<Void> unused =
          completedFuture.whenComplete(
              (ignored, error) -> {
                callbackEntered.countDown();
                await(releaseCallback);
              });

      completer.start();
      assertThat(callbackEntered.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();

      blocker.release();
      executor.execute(sentinelDone::countDown);
      assertThat(sentinelDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();

      CompletableFuture<Void> trailingFuture = new CompletableFuture<>();
      CountDownLatch trailingDone = new CountDownLatch(1);
      executor.submitLowPriority(
          abortable(
              () -> {
                trailingFuture.complete(null);
                trailingDone.countDown();
              },
              trailingFuture),
          trailingFuture);
      assertThat(trailingDone.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(completedTaskRan.get()).isFalse();
    } finally {
      releaseCallback.countDown();
      completer.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
      executor.shutdownNow();
    }
  }

  @Test
  void workerLoop_taskThrowsRuntimeException_preservesSlotsAndRunsNextQueuedTask()
      throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(1, 1);
    CountDownLatch failingStarted = new CountDownLatch(1);
    CountDownLatch releaseFailing = new CountDownLatch(1);
    CountDownLatch secondRan = new CountDownLatch(1);

    try {
      CompletableFuture<Void> failingFuture = new CompletableFuture<>();
      executor.submitLowPriority(
          abortable(
              () -> {
                failingStarted.countDown();
                await(releaseFailing);
                throw new IllegalStateException("simulated failure");
              },
              failingFuture),
          failingFuture);
      assertThat(failingStarted.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();

      CompletableFuture<Void> nextFuture = new CompletableFuture<>();
      executor.submitLowPriority(
          abortable(
              () -> {
                nextFuture.complete(null);
                secondRan.countDown();
              },
              nextFuture),
          nextFuture);

      releaseFailing.countDown();
      assertThat(secondRan.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
    } finally {
      releaseFailing.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void workerLoop_lastTaskThrowsRuntimeExceptionAfterShutdown_terminatesCleanly() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(1, 1);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);

    try {
      executor.execute(
          () -> {
            started.countDown();
            await(release);
            throw new IllegalStateException("simulated terminal failure");
          });
      assertThat(started.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();

      executor.shutdown();
      assertThat(executor.isTerminated()).isFalse();

      release.countDown();
      assertThat(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(executor.isTerminated()).isTrue();
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void workerLoop_taskThrowsRuntimeExceptionAfterShutdownNow_terminatesCleanly() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(1, 1);
    CountDownLatch started = new CountDownLatch(1);

    executor.execute(
        () -> {
          started.countDown();
          await(new CountDownLatch(1));
          throw new IllegalStateException("simulated failure after shutdownNow");
        });
    assertThat(started.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();

    executor.shutdownNow();

    assertThat(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
    assertThat(executor.isTerminated()).isTrue();
  }

  @Test
  void shutdown_abortsQueuedPrefetchesImmediatelyWhileCompletingForegroundAndPromotedTasks()
      throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(1, 1);
    AtomicBoolean foregroundRan = new AtomicBoolean();
    AtomicBoolean promotedRan = new AtomicBoolean();
    AtomicBoolean unpromotedRan = new AtomicBoolean();

    try (BlockingTask blocker = startBlockingForegroundTask(executor)) {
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

      blocker.release();
      assertThat(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(executor.isTerminated()).isTrue();
      assertThat(promotedRan.get()).isTrue();
      assertThat(foregroundRan.get()).isTrue();
      assertThat(unpromotedRan.get()).isFalse();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void shutdownNow_returnsRawQueuedAbortableAndFutureTasksAndTerminates() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(1, 1);
    CountDownLatch blockerStarted = new CountDownLatch(1);
    CountDownLatch blockerInterrupted = new CountDownLatch(1);
    CountDownLatch allowBlockerExit = new CountDownLatch(1);

    executor.execute(
        () -> {
          blockerStarted.countDown();
          try {
            new CountDownLatch(1).await();
          } catch (InterruptedException e) {
            blockerInterrupted.countDown();
            await(allowBlockerExit);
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
    assertThat(executor.isTerminated()).isFalse();
    allowBlockerExit.countDown();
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
    AtomicBoolean low2Ran = new AtomicBoolean();
    CompletableFuture<Void> low2Future = new CompletableFuture<>();

    try (BlockingLowPriorityTask low1 = startBlockingLowPriorityTask(executor)) {
      executor.submitLowPriority(abortable(() -> low2Ran.set(true), low2Future), low2Future);

      executor.shutdown();

      assertThat(executor.isTerminated()).isFalse();
      assertThat(executor.awaitTermination(20, TimeUnit.MILLISECONDS)).isFalse();
      assertThat(low2Future.isCompletedExceptionally()).isTrue();

      low1.release();
      assertThat(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(executor.isTerminated()).isTrue();
      assertThat(low1.future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isNull();
      assertThat(low2Ran.get()).isFalse();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void dispatchFailure_delegateThrowsErrorWithNoActiveWorkers_abortsStrandedTasksAndRethrows() {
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
    FutureTask<Void> queuedFuture = new FutureTask<>(() -> {}, null);
    AtomicBoolean plainRunnableRan = new AtomicBoolean();
    try {
      assertThrows(OutOfMemoryError.class, () -> executor.execute(abortable(() -> {}, taskFuture)));
      assertThrows(OutOfMemoryError.class, () -> executor.execute(queuedFuture));
      assertThrows(
          OutOfMemoryError.class, () -> executor.execute(() -> plainRunnableRan.set(true)));

      assertThat(taskFuture.isCompletedExceptionally()).isTrue();
      assertThat(queuedFuture.isCancelled()).isTrue();
      assertThat(plainRunnableRan.get()).isFalse();
    } finally {
      failingDelegate.shutdownNow();
    }
  }

  @Test
  void dispatchFailure_delegateThrowsErrorWithActiveWorkerAlive_suppressesErrorAndTaskStillRuns()
      throws Exception {
    ThreadPoolExecutor partiallyFailingDelegate = createDelegateFailingAfterFirstDispatch(2);
    PrioritizedReadExecutorService executor =
        new PrioritizedReadExecutorService(partiallyFailingDelegate, 1);
    CountDownLatch secondRan = new CountDownLatch(1);

    try (BlockingTask first = startBlockingForegroundTask(executor)) {
      executor.execute(secondRan::countDown);

      first.release();
      assertThat(secondRan.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
    } finally {
      executor.shutdownNow();
      partiallyFailingDelegate.shutdownNow();
    }
  }

  @Test
  void submit_delegateThrowsErrorWithActiveWorkerAlive_returnsFutureThatCompletes()
      throws Exception {
    ThreadPoolExecutor partiallyFailingDelegate = createDelegateFailingAfterFirstDispatch(2);
    PrioritizedReadExecutorService executor =
        new PrioritizedReadExecutorService(partiallyFailingDelegate, 1);

    try (BlockingTask first = startBlockingForegroundTask(executor)) {
      Future<String> submitted = executor.submit(() -> "completed");

      first.release();
      assertThat(submitted.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isEqualTo("completed");
    } finally {
      executor.shutdownNow();
      partiallyFailingDelegate.shutdownNow();
    }
  }

  @Test
  void promote_delegateThrowsErrorWithActiveWorkerAlive_suppressesErrorAndRunsPromotedTask()
      throws Exception {
    ThreadPoolExecutor partiallyFailingDelegate = createDelegateFailingAfterFirstDispatch(2);
    PrioritizedReadExecutorService executor =
        new PrioritizedReadExecutorService(partiallyFailingDelegate, 1);
    CompletableFuture<String> promotedFuture = new CompletableFuture<>();

    try (BlockingLowPriorityTask running = startBlockingLowPriorityTask(executor)) {
      executor.submitLowPriority(
          abortable(() -> promotedFuture.complete("promoted"), promotedFuture), promotedFuture);

      executor.promote(promotedFuture);

      running.release();
      assertThat(promotedFuture.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isEqualTo("promoted");
    } finally {
      executor.shutdownNow();
      partiallyFailingDelegate.shutdownNow();
    }
  }

  @Test
  void submitLowPriority_futureCancelledAfterDispatchFailureWithActiveWorker_evictsQueuedEntry()
      throws Exception {
    ThreadPoolExecutor partiallyFailingDelegate = createDelegateFailingAfterFirstDispatch(2);
    PrioritizedReadExecutorService executor =
        new PrioritizedReadExecutorService(partiallyFailingDelegate, 2);
    CompletableFuture<Void> secondFuture = new CompletableFuture<>();

    try (BlockingLowPriorityTask running = startBlockingLowPriorityTask(executor)) {
      executor.submitLowPriority(
          abortable(() -> secondFuture.complete(null), secondFuture), secondFuture);

      secondFuture.cancel(/* mayInterruptIfRunning= */ false);

      assertThat(executor.shutdownNow()).isEmpty();
      running.release();
      assertThat(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
    } finally {
      executor.shutdownNow();
      partiallyFailingDelegate.shutdownNow();
    }
  }

  @Test
  void shutdown_abortThrows_abortsRemainingPrefetchesAndRethrowsFirst() throws Exception {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(2, 1);
    RuntimeException firstFailure = new RuntimeException("first abort failure");
    Error secondFailure = new OutOfMemoryError("second abort failure");
    CompletableFuture<Void> remainingFuture = new CompletableFuture<>();

    try (BlockingLowPriorityTask running = startBlockingLowPriorityTask(executor)) {
      executor.submitLowPriority(throwingOnAbort(firstFailure), new CompletableFuture<>());
      executor.submitLowPriority(throwingOnAbort(firstFailure), new CompletableFuture<>());
      executor.submitLowPriority(throwingOnAbort(secondFailure), new CompletableFuture<>());
      executor.submitLowPriority(abortable(() -> {}, remainingFuture), remainingFuture);

      RuntimeException thrown = assertThrows(RuntimeException.class, executor::shutdown);

      assertThat(thrown).isSameInstanceAs(firstFailure);
      assertThat(thrown.getSuppressed()).asList().containsExactly(secondFailure);
      assertThat(remainingFuture.isCompletedExceptionally()).isTrue();
      running.release();
      assertThat(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void dispatchFailure_abortThrowsWithNoActiveWorkers_abortsRemainingTasksAndPreservesCause() {
    AtomicReference<PrioritizedReadExecutorService> executorRef = new AtomicReference<>();
    OutOfMemoryError dispatchFailure = new OutOfMemoryError("cannot create thread");
    RuntimeException abortFailure = new RuntimeException("abort failed");
    CompletableFuture<Void> remainingFuture = new CompletableFuture<>();
    ThreadPoolExecutor failingDelegate =
        new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
          @Override
          public void execute(Runnable command) {
            executorRef.get().execute(throwingOnAbort(dispatchFailure));
            executorRef.get().execute(abortable(() -> {}, remainingFuture));
            throw dispatchFailure;
          }
        };
    PrioritizedReadExecutorService executor =
        new PrioritizedReadExecutorService(failingDelegate, 1);
    executorRef.set(executor);

    try {
      OutOfMemoryError thrown =
          assertThrows(
              OutOfMemoryError.class, () -> executor.execute(throwingOnAbort(abortFailure)));

      assertThat(thrown).isSameInstanceAs(dispatchFailure);
      assertThat(thrown.getSuppressed()).asList().containsExactly(abortFailure);
      assertThat(remainingFuture.isCompletedExceptionally()).isTrue();
    } finally {
      failingDelegate.shutdownNow();
    }
  }

  @Test
  void submitLowPriority_whenCompleteThrows_doesNotQueueOrLeakWorker() throws Exception {
    AtomicInteger dispatchCalls = new AtomicInteger();
    ThreadPoolExecutor countingDelegate =
        new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
          @Override
          public void execute(Runnable command) {
            dispatchCalls.incrementAndGet();
            super.execute(command);
          }
        };
    PrioritizedReadExecutorService executor =
        new PrioritizedReadExecutorService(countingDelegate, 1);
    OutOfMemoryError callbackFailure = new OutOfMemoryError("cannot attach callback");
    CompletableFuture<Void> failingFuture =
        new CompletableFuture<>() {
          @Override
          public CompletableFuture<Void> whenComplete(
              BiConsumer<? super Void, ? super Throwable> action) {
            throw callbackFailure;
          }
        };

    try {
      OutOfMemoryError thrown =
          assertThrows(
              OutOfMemoryError.class,
              () -> executor.submitLowPriority(abortable(() -> {}, failingFuture), failingFuture));

      assertThat(thrown).isSameInstanceAs(callbackFailure);
      assertThat(dispatchCalls.get()).isEqualTo(0);
      assertThat(executor.shutdownNow()).isEmpty();
      assertThat(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
    } finally {
      executor.shutdownNow();
      countingDelegate.shutdownNow();
    }
  }

  @Test
  void submitLowPriority_afterShutdownWithCompletedFuture_throwsRejectedExecutionException() {
    PrioritizedReadExecutorService executor = new PrioritizedReadExecutorService(1, 1);
    executor.shutdown();

    CompletableFuture<Void> completedFuture = CompletableFuture.completedFuture(null);

    assertThrows(
        RejectedExecutionException.class,
        () -> executor.submitLowPriority(abortable(() -> {}, completedFuture), completedFuture));
  }

  @Test
  void runWorkerLoop_abnormalExitReplacementDispatchFails_attachesDispatchFailureAsSuppressed()
      throws Exception {
    OutOfMemoryError taskError = new OutOfMemoryError("task failure");
    OutOfMemoryError dispatchError = new OutOfMemoryError("cannot spawn replacement");

    Throwable uncaught = runAbnormalExitWithReplacementFailure(taskError, dispatchError);

    assertThat(uncaught).isSameInstanceAs(taskError);
    assertThat(uncaught.getSuppressed()).asList().containsExactly(dispatchError);
  }

  @Test
  void runWorkerLoop_abnormalExitSameErrorInstance_propagatesTaskErrorWithoutSelfSuppression()
      throws Exception {
    OutOfMemoryError sharedError = new OutOfMemoryError("shared oom");

    Throwable uncaught = runAbnormalExitWithReplacementFailure(sharedError, sharedError);

    assertThat(uncaught).isSameInstanceAs(sharedError);
    assertThat(uncaught.getSuppressed()).isEmpty();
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

  private static ThreadPoolExecutor createDelegateFailingAfterFirstDispatch(int poolSize) {
    AtomicInteger dispatchCalls = new AtomicInteger();
    return new ThreadPoolExecutor(
        poolSize, poolSize, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
      @Override
      public void execute(Runnable command) {
        if (dispatchCalls.incrementAndGet() > 1) {
          throw new OutOfMemoryError("cannot create second thread");
        }
        super.execute(command);
      }
    };
  }

  private static Throwable runAbnormalExitWithReplacementFailure(
      Error taskError, Error dispatchError) throws Exception {
    AtomicInteger dispatchCalls = new AtomicInteger();
    CountDownLatch uncaughtRecorded = new CountDownLatch(1);
    AtomicReference<Throwable> uncaughtRef = new AtomicReference<>();
    ThreadPoolExecutor failingDelegate =
        new ThreadPoolExecutor(
            1,
            1,
            0L,
            TimeUnit.MILLISECONDS,
            new LinkedBlockingQueue<>(),
            runnable -> {
              Thread thread = new Thread(runnable, "test-abnormal-exit-worker");
              thread.setDaemon(true);
              thread.setUncaughtExceptionHandler(
                  (t, error) -> {
                    uncaughtRef.set(error);
                    uncaughtRecorded.countDown();
                  });
              return thread;
            }) {
          @Override
          public void execute(Runnable command) {
            if (dispatchCalls.incrementAndGet() > 1) {
              throw dispatchError;
            }
            super.execute(command);
          }
        };
    PrioritizedReadExecutorService executor =
        new PrioritizedReadExecutorService(failingDelegate, 1);
    CountDownLatch taskStarted = new CountDownLatch(1);
    CountDownLatch releaseTask = new CountDownLatch(1);
    CompletableFuture<Void> queuedFuture = new CompletableFuture<>();
    try {
      executor.execute(
          () -> {
            taskStarted.countDown();
            await(releaseTask);
            throw taskError;
          });
      assertThat(taskStarted.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      executor.execute(abortable(() -> queuedFuture.complete(null), queuedFuture));
      releaseTask.countDown();

      assertThat(uncaughtRecorded.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(queuedFuture.isCompletedExceptionally()).isTrue();
      return uncaughtRef.get();
    } finally {
      executor.shutdownNow();
      failingDelegate.shutdownNow();
    }
  }

  private static BlockingTask startBlockingForegroundTask(PrioritizedReadExecutorService executor)
      throws InterruptedException {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    executor.execute(
        () -> {
          started.countDown();
          await(release);
        });
    assertThat(started.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
    return new BlockingTask(release);
  }

  private static BlockingLowPriorityTask startBlockingLowPriorityTask(
      PrioritizedReadExecutorService executor) throws InterruptedException {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CompletableFuture<Void> future = new CompletableFuture<>();
    executor.submitLowPriority(
        abortable(
            () -> {
              started.countDown();
              await(release);
              future.complete(null);
            },
            future),
        future);
    assertThat(started.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
    return new BlockingLowPriorityTask(release, future);
  }

  private static final class BlockingTask implements AutoCloseable {
    private final CountDownLatch release;

    private BlockingTask(CountDownLatch release) {
      this.release = release;
    }

    void release() {
      release.countDown();
    }

    @Override
    public void close() {
      release();
    }
  }

  private static final class BlockingLowPriorityTask implements AutoCloseable {
    private final CountDownLatch release;
    private final CompletableFuture<Void> future;

    private BlockingLowPriorityTask(CountDownLatch release, CompletableFuture<Void> future) {
      this.release = release;
      this.future = future;
    }

    void release() {
      release.countDown();
    }

    @Override
    public void close() {
      release();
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

  private static AbortableTask throwingOnAbort(Throwable failure) {
    return new AbortableTask() {
      @Override
      public void run() {}

      @Override
      public void abort(Throwable cause) {
        Throwables.throwIfUnchecked(failure);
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
    }
  }
}
