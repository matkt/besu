/*
 * Copyright contributors to Besu.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package org.hyperledger.besu.ethereum.mainnet.parallelization;

import org.hyperledger.besu.metrics.BesuMetricCategory;
import org.hyperledger.besu.plugin.services.MetricsSystem;
import org.hyperledger.besu.plugin.services.metrics.Counter;
import org.hyperledger.besu.plugin.services.metrics.LabelledMetric;

import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.LongSupplier;

import org.jspecify.annotations.Nullable;

/**
 * Counts, for one block, the transactions block processing executes itself by why it could not take
 * a speculative result for them, and the time it spends executing them.
 */
final class ReplayCauses {

  /** Why block processing executes a transaction itself. */
  enum Cause {
    /** The transaction has no run. */
    NO_RUN,
    /** Its run ended without a result. */
    DROPPED,
    /** Its run has not started. */
    QUEUED,
    /** Its chained run waits for the members of the chain before it. */
    CHAIN_WAITING,
    /** Its run started and has not ended. */
    RUNNING,
    /** Its run threw. */
    FAILED,
    /** Its run's result is invalid. */
    INVALID,
    /** The block does not hold what its chained run started from. */
    CHAINED_CONFLICT,
    /** The block changed an account its run used in a way no carry-over covers. */
    ACCOUNT_CONFLICT,
    /** Its refresh and its run both read slots the block changed. */
    REFRESH_REJECTED,
    /** The block changed a slot its run read, and no write invalidated the run. */
    STORAGE_UNSEEN,
    /** A write invalidated its run only once block processing had reached it. */
    STORAGE_SEEN_LATE,
    /** A write invalidated its run before, and no refresh of it was stored. */
    STORAGE_NOT_REFRESHED,
    /** As above, once the block had started all the refreshes it may. */
    STORAGE_NO_REFRESH_LEFT;

    String label() {
      return name().toLowerCase(Locale.ROOT);
    }
  }

  /** What the refresh worker last did with a transaction a write invalidated. */
  enum RefreshStep {
    /** A write invalidated it since the worker last took it. */
    INVALIDATED,
    /** The worker took it but cannot refresh it. */
    NOT_REFRESHABLE,
    /** The worker took it but has no value to start a refresh from. */
    NO_SEEDS,
    /** The worker took it once block processing had reached it. */
    REACHED,
    /** Its refresh is running. */
    STARTED,
    /** Its refresh is stored. */
    STORED,
    /** Its refresh threw or is invalid. */
    FAILED
  }

  /** The counters of the replays of every block. */
  record Metrics(
      LabelledMetric<Counter> replays,
      LabelledMetric<Counter> replayMicros,
      LabelledMetric<Counter> runningRuns,
      LabelledMetric<Counter> runningMicros,
      LabelledMetric<Counter> runningSplit,
      LabelledMetric<Counter> runningSplitMicros,
      LabelledMetric<Counter> notRefreshed,
      LabelledMetric<Counter> notRefreshedMicros,
      LabelledMetric<Counter> refreshWorkerMicros) {

    static Metrics create(final MetricsSystem metricsSystem) {
      return new Metrics(
          metricsSystem.createLabelledCounter(
              BesuMetricCategory.BLOCK_PROCESSING,
              "replayed_transactions",
              "Transactions block processing executed itself, by why it took no speculative result",
              "cause",
              "position"),
          metricsSystem.createLabelledCounter(
              BesuMetricCategory.BLOCK_PROCESSING,
              "replayed_transactions_micros",
              "Microseconds block processing spent executing transactions itself, by why",
              "cause",
              "position"),
          metricsSystem.createLabelledCounter(
              BesuMetricCategory.BLOCK_PROCESSING,
              "replayed_running_runs",
              "Replayed transactions whose run was running, by whether it ended during the replay",
              "ended"),
          metricsSystem.createLabelledCounter(
              BesuMetricCategory.BLOCK_PROCESSING,
              "replayed_running_micros",
              "For runs that ended during their replay, microseconds from block processing taking"
                  + " them over to their end (waited) and from their end to the replay's (saved)",
              "part"),
          metricsSystem.createLabelledCounter(
              BesuMetricCategory.BLOCK_PROCESSING,
              "replayed_running_split",
              "Replayed transactions whose run was running, by whether the run would have ended"
                  + " before block processing reached it had it started with the block",
              "start",
              "chain",
              "gas"),
          metricsSystem.createLabelledCounter(
              BesuMetricCategory.BLOCK_PROCESSING,
              "replayed_running_split_micros",
              "For those, microseconds of the replay, from the block's start to the run's start and"
                  + " to block processing reaching it, and of the run",
              "start",
              "chain",
              "part"),
          metricsSystem.createLabelledCounter(
              BesuMetricCategory.BLOCK_PROCESSING,
              "replayed_not_refreshed",
              "Replayed transactions a write invalidated and no refresh replaced, by why",
              "why"),
          metricsSystem.createLabelledCounter(
              BesuMetricCategory.BLOCK_PROCESSING,
              "replayed_not_refreshed_micros",
              "Microseconds block processing spent executing those, by why",
              "why"),
          metricsSystem.createLabelledCounter(
              BesuMetricCategory.BLOCK_PROCESSING,
              "refresh_worker_micros",
              "Microseconds the refresh workers spent refreshing and waiting for work",
              "part"));
    }
  }

  private static final RefreshStep[] REFRESH_STEPS = RefreshStep.values();

  private final Metrics metrics;
  private final LongSupplier clock;
  private final long blockStart;
  private final long[] gasLimits;
  // written by the workers
  private final AtomicLongArray runStarts;
  private final AtomicLongArray runEnds;
  private final AtomicIntegerArray chainMembers;
  // the step's ordinal plus one, and where block processing was at the invalidation
  private final AtomicIntegerArray refreshSteps;
  private final AtomicIntegerArray invalidatedWhenAt;
  // written by block processing, by position
  private final @Nullable Cause[] causes;
  private final long[] takenOverAt;
  private final long[] runStartAtTakeOver;
  private final int[] refreshStepAtTakeOver;
  private final int[] invalidatedWhenAtTakeOver;
  private final long[] replayStartedAt;
  private final long[] replayNanos;

  ReplayCauses(final Metrics metrics, final long[] gasLimits, final LongSupplier clock) {
    final int size = gasLimits.length;
    this.metrics = metrics;
    this.clock = clock;
    this.blockStart = clock.getAsLong();
    this.gasLimits = gasLimits;
    this.runStarts = new AtomicLongArray(size);
    this.runEnds = new AtomicLongArray(size);
    this.chainMembers = new AtomicIntegerArray(size);
    this.refreshSteps = new AtomicIntegerArray(size);
    this.invalidatedWhenAt = new AtomicIntegerArray(size);
    this.causes = new Cause[size];
    this.takenOverAt = new long[size];
    this.runStartAtTakeOver = new long[size];
    this.refreshStepAtTakeOver = new int[size];
    this.invalidatedWhenAtTakeOver = new int[size];
    this.replayStartedAt = new long[size];
    this.replayNanos = new long[size];
  }

  /**
   * Records that a run of the transaction started. Once the transaction is chained, block
   * processing checks only its chained run, so its run alone is not recorded.
   */
  void runStarted(final int position, final boolean inChain) {
    if (inChain || chainMembers.get(position) == 0) {
      runEnds.set(position, 0);
      runStarts.set(position, clock.getAsLong());
    }
  }

  void runEnded(final int position, final boolean inChain) {
    if (inChain || chainMembers.get(position) == 0) {
      runEnds.set(position, clock.getAsLong());
    }
  }

  /** Records that the transaction runs after the one before it in its sender's chain. */
  void chained(final int position) {
    chainMembers.set(position, 1);
    // a late chain replaces the run alone
    runStarts.set(position, 0);
    runEnds.set(position, 0);
  }

  /** Records that a write invalidated the transaction's read/write set. */
  void invalidated(final int position, final int blockProcessingAt) {
    invalidatedWhenAt.set(position, blockProcessingAt);
    refreshSteps.set(position, RefreshStep.INVALIDATED.ordinal() + 1);
  }

  void refreshStep(final int position, final RefreshStep step) {
    refreshSteps.set(position, step.ordinal() + 1);
  }

  /** Adds the time a refresh worker spent refreshing and waiting for work. */
  void refreshWorkerTime(final long busyNanos, final long waitingNanos) {
    metrics.refreshWorkerMicros().labels("busy").inc(micros(busyNanos));
    metrics.refreshWorkerMicros().labels("waiting").inc(micros(waitingNanos));
  }

  /**
   * Why the run block processing takes over gives no result, read before the run is stopped.
   *
   * @return the cause, or null if the run has a result
   */
  @Nullable Cause runCause(final int position, final @Nullable CompletableFuture<?> run) {
    takenOverAt[position] = clock.getAsLong();
    runStartAtTakeOver[position] = runStarts.get(position);
    refreshStepAtTakeOver[position] = refreshSteps.get(position);
    invalidatedWhenAtTakeOver[position] = invalidatedWhenAt.get(position);
    if (run == null) {
      return Cause.NO_RUN;
    }

    return switch (run.state()) {
      case RUNNING ->
          runStartAtTakeOver[position] != 0
              ? Cause.RUNNING
              : chainMembers.get(position) != 0 ? Cause.CHAIN_WAITING : Cause.QUEUED;
      case FAILED -> Cause.FAILED;
      case CANCELLED -> Cause.DROPPED;
      case SUCCESS -> run.resultNow() == null ? Cause.DROPPED : null;
    };
  }

  /** Records why block processing executes the transaction itself, as it starts executing it. */
  void replayed(final int position, final @Nullable Cause cause) {
    causes[position] = cause;
    replayStartedAt[position] = clock.getAsLong();
  }

  /** Records that block processing has executed the transaction itself. */
  void executed(final int position) {
    final long end = clock.getAsLong();
    replayNanos[position] = end - replayStartedAt[position];
    if (causes[position] != Cause.RUNNING) {
      return;
    }

    final long runEnd = runEnds.get(position);
    if (runEnd != 0 && runEnd - end <= 0) {
      metrics.runningRuns().labels("during_replay").inc();
      metrics
          .runningMicros()
          .labels("waited")
          .inc(micros(Math.max(0, runEnd - takenOverAt[position])));
      metrics.runningMicros().labels("saved").inc(micros(end - runEnd));
    } else {
      metrics.runningRuns().labels("after_replay").inc();
    }
  }

  /**
   * Counts the block's replays, once block processing is done with it. A slot conflict no write had
   * invalidated is seen late if the writes block processing reported invalidate it.
   */
  void report(final BlockReadWriteSets sets) {
    final long now = clock.getAsLong();
    boolean reportedApplied = false;
    long topTenthGas = -1;
    for (int position = 0; position < causes.length; position++) {
      Cause cause = causes[position];
      if (cause == null) {
        continue;
      }

      if (cause == Cause.STORAGE_UNSEEN) {
        if (!reportedApplied) {
          sets.applyReported();
          reportedApplied = true;
        }
        if (sets.wasInvalidated(position)) {
          cause = Cause.STORAGE_SEEN_LATE;
        }
      }

      final String bucket = positionBucket(position);
      final long replayMicros = micros(replayNanos[position]);
      metrics.replays().labels(cause.label(), bucket).inc();
      metrics.replayMicros().labels(cause.label(), bucket).inc(replayMicros);
      if (cause == Cause.RUNNING) {
        if (topTenthGas < 0) {
          topTenthGas = topTenthGasLimit();
        }
        reportRunning(position, gasLimits[position] >= topTenthGas, now, replayMicros);
      } else if (cause == Cause.STORAGE_NOT_REFRESHED) {
        final String why = notRefreshedWhy(position);
        metrics.notRefreshed().labels(why).inc();
        metrics.notRefreshedMicros().labels(why).inc(replayMicros);
      }
    }
  }

  // whether the run would have ended before block processing reached it had it started with the
  // block, judged from the time it ran, or ran until now if it has not ended
  private void reportRunning(
      final int position, final boolean topTenthGas, final long now, final long replayMicros) {
    final long start = runStartAtTakeOver[position];
    final long end = runEnds.get(position);
    final boolean ended = end != 0 && end - start >= 0;
    final long ran = (ended ? end : now) - start;
    final long reached = takenOverAt[position] - blockStart;
    final String startedLabel;
    if (ran > reached) {
      startedLabel = "too_long";
    } else {
      startedLabel = ended ? "started_late" : "unknown";
    }

    final String chain = chainMembers.get(position) != 0 ? "chained" : "alone";
    metrics.runningSplit().labels(startedLabel, chain, topTenthGas ? "top_tenth" : "rest").inc();
    final LabelledMetric<Counter> split = metrics.runningSplitMicros();
    split.labels(startedLabel, chain, "replay").inc(replayMicros);
    split.labels(startedLabel, chain, "start").inc(micros(start - blockStart));
    split.labels(startedLabel, chain, "reached").inc(micros(reached));
    split.labels(startedLabel, chain, "ran").inc(micros(ran));
  }

  // what the refresh worker had done with the transaction when block processing reached it
  private String notRefreshedWhy(final int position) {
    final int step = refreshStepAtTakeOver[position];
    // invalidated only once block processing had reached it
    if (step == 0) {
      return "too_late";
    }

    return switch (REFRESH_STEPS[step - 1]) {
      // the worker leaves the next transaction to block processing
      case INVALIDATED ->
          position - invalidatedWhenAtTakeOver[position] <= 1 ? "too_late" : "not_taken";
      case NOT_REFRESHABLE -> "not_refreshable";
      case NO_SEEDS -> "no_seeds";
      case REACHED -> "reached";
      case STARTED, STORED -> "in_progress";
      case FAILED -> "failed";
    };
  }

  // the gas limit at or above which a transaction is among the block's tenth highest
  private long topTenthGasLimit() {
    final long[] sorted = gasLimits.clone();
    Arrays.sort(sorted);
    return sorted[sorted.length - Math.max(1, sorted.length / 10)];
  }

  // the first two are never refreshed
  private static String positionBucket(final int position) {
    if (position < 2) {
      return "0-1";
    }
    return position < 16 ? "2-15" : "16+";
  }

  private static long micros(final long nanos) {
    return TimeUnit.NANOSECONDS.toMicros(nanos);
  }
}
