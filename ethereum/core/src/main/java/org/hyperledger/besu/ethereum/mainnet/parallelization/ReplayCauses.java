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

import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLongArray;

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

  /** The counters of the replays of every block. */
  record Metrics(
      LabelledMetric<Counter> replays,
      LabelledMetric<Counter> replayMicros,
      LabelledMetric<Counter> runningRuns,
      LabelledMetric<Counter> runningMicros) {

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
              "part"));
    }
  }

  private final Metrics metrics;
  // written by the workers
  private final AtomicLongArray runStarts;
  private final AtomicLongArray runEnds;
  private final AtomicIntegerArray chainMembers;
  // written by block processing, by position
  private final @Nullable Cause[] causes;
  private final long[] takenOverAt;
  private final long[] replayStartedAt;
  private final long[] replayNanos;

  ReplayCauses(final Metrics metrics, final int size) {
    this.metrics = metrics;
    this.runStarts = new AtomicLongArray(size);
    this.runEnds = new AtomicLongArray(size);
    this.chainMembers = new AtomicIntegerArray(size);
    this.causes = new Cause[size];
    this.takenOverAt = new long[size];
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
      runStarts.set(position, System.nanoTime());
    }
  }

  void runEnded(final int position, final boolean inChain) {
    if (inChain || chainMembers.get(position) == 0) {
      runEnds.set(position, System.nanoTime());
    }
  }

  /** Records that the transaction runs after the one before it in its sender's chain. */
  void chained(final int position) {
    chainMembers.set(position, 1);
    // a late chain replaces the run alone
    runStarts.set(position, 0);
    runEnds.set(position, 0);
  }

  /**
   * Why the run block processing takes over gives no result, read before the run is stopped.
   *
   * @return the cause, or null if the run has a result
   */
  @Nullable Cause runCause(final int position, final @Nullable CompletableFuture<?> run) {
    takenOverAt[position] = System.nanoTime();
    if (run == null) {
      return Cause.NO_RUN;
    }

    return switch (run.state()) {
      case RUNNING ->
          runStarts.get(position) != 0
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
    replayStartedAt[position] = System.nanoTime();
  }

  /** Records that block processing has executed the transaction itself. */
  void executed(final int position) {
    final long end = System.nanoTime();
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
    boolean reportedApplied = false;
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
      metrics.replays().labels(cause.label(), bucket).inc();
      metrics.replayMicros().labels(cause.label(), bucket).inc(micros(replayNanos[position]));
    }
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
