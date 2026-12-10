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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockReadWriteSets.Cell;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockReadWriteSets.RawWrite;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockReadWriteSets.Read;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockReadWriteSets.ReadWriteSet;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockReadWriteSets.Write;
import org.hyperledger.besu.ethereum.mainnet.parallelization.ReplayCauses.Cause;
import org.hyperledger.besu.ethereum.mainnet.parallelization.ReplayCauses.RefreshStep;
import org.hyperledger.besu.plugin.services.metrics.Counter;
import org.hyperledger.besu.plugin.services.metrics.LabelledMetric;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import org.apache.tuweni.units.bigints.UInt256;
import org.junit.jupiter.api.Test;

class ReplayCausesTest {

  private static final Address CONTRACT =
      Address.fromHexString("0x00000000000000000000000000000000000c0de");
  private static final Cell SLOT = new Cell(CONTRACT, new StorageSlotKey(UInt256.ONE));

  private final CountingMetric replays = new CountingMetric();
  private final CountingMetric replayMicros = new CountingMetric();
  private final CountingMetric runningRuns = new CountingMetric();
  private final CountingMetric runningMicros = new CountingMetric();
  private final CountingMetric runningSplit = new CountingMetric();
  private final CountingMetric runningSplitMicros = new CountingMetric();
  private final CountingMetric notRefreshed = new CountingMetric();
  private final CountingMetric notRefreshedMicros = new CountingMetric();
  private final CountingMetric refreshWorkerMicros = new CountingMetric();
  private final ReplayCauses.Metrics metrics =
      new ReplayCauses.Metrics(
          replays,
          replayMicros,
          runningRuns,
          runningMicros,
          runningSplit,
          runningSplitMicros,
          notRefreshed,
          notRefreshedMicros,
          refreshWorkerMicros);
  // nanoseconds, moved by hand
  private long now = 1_000_000;

  @Test
  void theRunStateTellsWhyBlockProcessingTakesNoResult() {
    final ReplayCauses causes = causes(8);
    causes.runStarted(3, false);
    causes.chained(4);
    final CompletableFuture<ParallelizedTransactionContext> failed = new CompletableFuture<>();
    failed.completeExceptionally(new IllegalStateException("run failed"));
    final CompletableFuture<ParallelizedTransactionContext> cancelled = new CompletableFuture<>();
    cancelled.cancel(true);

    assertThat(causes.runCause(0, null)).isEqualTo(Cause.NO_RUN);
    assertThat(causes.runCause(1, CompletableFuture.completedFuture(null)))
        .isEqualTo(Cause.DROPPED);
    assertThat(causes.runCause(2, new CompletableFuture<>())).isEqualTo(Cause.QUEUED);
    assertThat(causes.runCause(3, new CompletableFuture<>())).isEqualTo(Cause.RUNNING);
    assertThat(causes.runCause(4, new CompletableFuture<>())).isEqualTo(Cause.CHAIN_WAITING);
    assertThat(causes.runCause(5, failed)).isEqualTo(Cause.FAILED);
    assertThat(causes.runCause(6, cancelled)).isEqualTo(Cause.DROPPED);
    assertThat(
            causes.runCause(
                7, CompletableFuture.completedFuture(mock(ParallelizedTransactionContext.class))))
        .isNull();
  }

  @Test
  void aLateChainMemberWaitsAlthoughItsRunAloneStarted() {
    final ReplayCauses causes = causes(1);
    causes.runStarted(0, false);

    causes.chained(0);

    assertThat(causes.runCause(0, new CompletableFuture<>())).isEqualTo(Cause.CHAIN_WAITING);
  }

  @Test
  void theReplaysAreCountedByCauseAndPositionOnceTheBlockIsDone() {
    final ReplayCauses causes = causes(20);
    causes.replayed(0, Cause.QUEUED);
    causes.executed(0);
    causes.replayed(5, Cause.ACCOUNT_CONFLICT);
    causes.executed(5);
    causes.replayed(19, Cause.QUEUED);
    causes.executed(19);
    assertThat(replays.values).isEmpty();

    causes.report(new BlockReadWriteSets(20, null));

    assertThat(replays.values)
        .containsOnly(
            Map.entry(List.of("queued", "0-1"), 1L),
            Map.entry(List.of("account_conflict", "2-15"), 1L),
            Map.entry(List.of("queued", "16+"), 1L));
    assertThat(replayMicros.values.keySet()).isEqualTo(replays.values.keySet());
  }

  @Test
  void aSlotConflictNoWriteInvalidatedByThenIsSeenLateOnceReportedWritesInvalidateIt() {
    final BlockReadWriteSets sets = new BlockReadWriteSets(4, null);
    // positions 1 and 2 read the slot at the parent's value
    sets.store(1, reader(), true);
    sets.store(2, reader(), true);
    final ReplayCauses causes = causes(4);
    causes.replayed(2, Cause.STORAGE_UNSEEN);
    causes.replayed(3, Cause.STORAGE_UNSEEN);
    // block processing executed the first transaction, which wrote the slot
    sets.reportExecuted(
        0, List.of(new RawWrite(CONTRACT, UInt256.ONE, UInt256.valueOf(11))), Set.of());

    causes.report(sets);

    assertThat(sets.wasInvalidated(1)).isTrue();
    assertThat(replays.values)
        .containsOnly(
            Map.entry(List.of("storage_seen_late", "2-15"), 1L),
            Map.entry(List.of("storage_unseen", "2-15"), 1L));
  }

  @Test
  void aRunningRunThatEndsDuringItsReplayCountsWhatWaitingForItSaves() {
    final ReplayCauses causes = causes(2);
    causes.runStarted(0, false);
    causes.runStarted(1, false);
    causes.replayed(0, causes.runCause(0, new CompletableFuture<>()));
    causes.replayed(1, causes.runCause(1, new CompletableFuture<>()));

    causes.runEnded(0, false);
    causes.executed(0);
    causes.executed(1);

    assertThat(runningRuns.values)
        .containsOnly(
            Map.entry(List.of("during_replay"), 1L), Map.entry(List.of("after_replay"), 1L));
    assertThat(runningMicros.values.keySet())
        .containsExactlyInAnyOrder(List.of("waited"), List.of("saved"));
  }

  @Test
  void theRunAloneOfAChainedTransactionIsNotItsRun() {
    final ReplayCauses causes = causes(1);
    causes.chained(0);
    // the run alone was queued before the late chain replaced it
    causes.runStarted(0, false);
    causes.runEnded(0, false);
    assertThat(causes.runCause(0, new CompletableFuture<>())).isEqualTo(Cause.CHAIN_WAITING);

    causes.runStarted(0, true);
    causes.replayed(0, causes.runCause(0, new CompletableFuture<>()));
    causes.executed(0);

    assertThat(runningRuns.values).containsOnly(Map.entry(List.of("after_replay"), 1L));
    assertThat(runningMicros.values).isEmpty();
  }

  @Test
  void anEarlierEndIsNotTheEndOfTheRunningRun() {
    final ReplayCauses causes = causes(1);
    causes.runStarted(0, false);
    causes.runEnded(0, false);
    causes.chained(0);
    causes.runStarted(0, true);
    causes.replayed(0, causes.runCause(0, new CompletableFuture<>()));

    causes.executed(0);

    assertThat(runningRuns.values).containsOnly(Map.entry(List.of("after_replay"), 1L));
  }

  @Test
  void aWriteThatInvalidatesAStoredReaderIsRemembered() {
    final BlockReadWriteSets sets = new BlockReadWriteSets(3, null);
    sets.store(1, reader(), true);
    assertThat(sets.wasInvalidated(1)).isFalse();

    sets.store(0, writer(), true);
    assertThat(sets.takeInvalidated(-1)).isEqualTo(1);

    assertThat(sets.wasInvalidated(1)).isTrue();
  }

  @Test
  void aRunThatEndedInTimeHadItStartedWithTheBlockStartedLate() {
    final ReplayCauses causes = causes(1);
    now += 800_000;
    causes.runStarted(0, false);
    now += 100_000;
    causes.runEnded(0, false);
    now += 100_000;
    causes.replayed(0, causes.runCause(0, new CompletableFuture<>()));
    now += 50_000;
    causes.executed(0);

    causes.report(new BlockReadWriteSets(1, null));

    assertThat(runningSplit.values)
        .containsOnly(Map.entry(List.of("started_late", "alone", "top_tenth"), 1L));
    assertThat(runningSplitMicros.values)
        .containsOnly(
            Map.entry(List.of("started_late", "alone", "replay"), 50L),
            Map.entry(List.of("started_late", "alone", "start"), 800L),
            Map.entry(List.of("started_late", "alone", "reached"), 1_000L),
            Map.entry(List.of("started_late", "alone", "ran"), 100L));
  }

  @Test
  void aRunLongerThanTheTimeToReachItIsTooLongAndAShortUnendedOneUnknown() {
    final ReplayCauses causes = causes(2);
    causes.runStarted(0, false);
    now += 200_000;
    causes.replayed(0, causes.runCause(0, new CompletableFuture<>()));
    causes.executed(0);
    now += 300_000;
    causes.runEnded(0, false);
    causes.runStarted(1, false);
    now += 100_000;
    causes.replayed(1, causes.runCause(1, new CompletableFuture<>()));
    causes.executed(1);

    causes.report(new BlockReadWriteSets(2, null));

    assertThat(runningSplit.values)
        .containsOnly(
            Map.entry(List.of("too_long", "alone", "top_tenth"), 1L),
            Map.entry(List.of("unknown", "alone", "top_tenth"), 1L));
    assertThat(runningSplitMicros.values)
        .containsEntry(List.of("too_long", "alone", "ran"), 500L)
        .containsEntry(List.of("unknown", "alone", "ran"), 100L);
  }

  @Test
  void aChainedRunAndARunOutsideTheTopTenthByGasAreLabelled() {
    final long[] gasLimits = new long[10];
    Arrays.fill(gasLimits, 21_000);
    gasLimits[9] = 500_000;
    final ReplayCauses causes = new ReplayCauses(metrics, gasLimits, () -> now);
    causes.chained(9);
    causes.runStarted(9, true);
    causes.runStarted(8, false);
    causes.replayed(8, causes.runCause(8, new CompletableFuture<>()));
    causes.executed(8);
    causes.replayed(9, causes.runCause(9, new CompletableFuture<>()));
    causes.executed(9);

    causes.report(new BlockReadWriteSets(10, null));

    assertThat(runningSplit.values)
        .containsOnly(
            Map.entry(List.of("unknown", "alone", "rest"), 1L),
            Map.entry(List.of("unknown", "chained", "top_tenth"), 1L));
  }

  @Test
  void whatTheRefreshWorkerDidWhenBlockProcessingReachedItTellsWhyNoRefreshReplacedARun() {
    final ReplayCauses causes = causes(16);
    causes.invalidated(5, 1);
    causes.invalidated(6, 5);
    causes.invalidated(7, 1);
    causes.refreshStep(7, RefreshStep.NO_SEEDS);
    causes.invalidated(8, 1);
    causes.refreshStep(8, RefreshStep.NOT_REFRESHABLE);
    causes.invalidated(9, 1);
    causes.refreshStep(9, RefreshStep.REACHED);
    causes.invalidated(10, 1);
    causes.refreshStep(10, RefreshStep.STARTED);
    causes.invalidated(11, 1);
    causes.refreshStep(11, RefreshStep.FAILED);
    for (int position = 5; position <= 12; position++) {
      causes.runCause(position, null);
      causes.replayed(position, Cause.STORAGE_NOT_REFRESHED);
      causes.executed(position);
    }
    // what the worker does once block processing took the transaction over does not count
    causes.refreshStep(5, RefreshStep.STORED);

    causes.report(new BlockReadWriteSets(16, null));

    assertThat(notRefreshed.values)
        .containsOnly(
            Map.entry(List.of("not_taken"), 1L),
            Map.entry(List.of("too_late"), 2L),
            Map.entry(List.of("no_seeds"), 1L),
            Map.entry(List.of("not_refreshable"), 1L),
            Map.entry(List.of("reached"), 1L),
            Map.entry(List.of("in_progress"), 1L),
            Map.entry(List.of("failed"), 1L));
    assertThat(notRefreshedMicros.values.keySet()).isEqualTo(notRefreshed.values.keySet());
  }

  @Test
  void aWriteTellsTheListenerWhereBlockProcessingWasWhenItInvalidatedAReader() {
    final ReplayCauses causes = causes(6);
    final BlockReadWriteSets sets = new BlockReadWriteSets(6, causes::invalidated);
    sets.store(5, reader(), true);
    sets.blockProcessingReached(1);

    sets.store(2, writer(), true);
    causes.runCause(5, null);
    causes.replayed(5, Cause.STORAGE_NOT_REFRESHED);
    causes.executed(5);
    causes.report(sets);

    assertThat(notRefreshed.values).containsOnly(Map.entry(List.of("not_taken"), 1L));
  }

  @Test
  void theRefreshWorkerTimeIsCountedAsBusyAndWaiting() {
    causes(1).refreshWorkerTime(3_000, 7_000);

    assertThat(refreshWorkerMicros.values)
        .containsOnly(Map.entry(List.of("busy"), 3L), Map.entry(List.of("waiting"), 7L));
  }

  private ReplayCauses causes(final int size) {
    return new ReplayCauses(metrics, new long[size], () -> now);
  }

  // read the slot at the parent's value 10 and left it
  private static ReadWriteSet reader() {
    return new ReadWriteSet(
        null,
        new Read[] {new Read(SLOT, UInt256.valueOf(10), UInt256.valueOf(10))},
        new Write[0],
        Set.of(),
        false);
  }

  // read the slot at the parent's value 10 and wrote 11
  private static ReadWriteSet writer() {
    return new ReadWriteSet(
        null,
        new Read[] {new Read(SLOT, UInt256.valueOf(10), UInt256.valueOf(10))},
        new Write[] {new Write(SLOT, UInt256.valueOf(11))},
        Set.of(),
        false);
  }

  private static final class CountingMetric implements LabelledMetric<Counter> {
    final Map<List<String>, Long> values = new HashMap<>();

    @Override
    public Counter labels(final String... labels) {
      final List<String> key = List.of(labels);
      return new Counter() {
        @Override
        public void inc() {
          inc(1);
        }

        @Override
        public void inc(final long amount) {
          values.merge(key, amount, Long::sum);
        }
      };
    }
  }
}
