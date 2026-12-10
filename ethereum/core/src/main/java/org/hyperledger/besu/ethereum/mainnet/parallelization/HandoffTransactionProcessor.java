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

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.core.BlockHeader;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.mainnet.MainnetTransactionProcessor;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList.BlockAccessListBuilder;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockReadWriteSets.RawWrite;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockReadWriteSets.ReadWriteSet;
import org.hyperledger.besu.ethereum.mainnet.parallelization.ReplayCauses.Cause;
import org.hyperledger.besu.ethereum.mainnet.parallelization.ReplayCauses.RefreshStep;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.account.BonsaiAccount;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.PathBasedWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.PathBasedWorldStateUpdateAccumulator;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.blockhash.BlockHashLookup;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.plugin.services.metrics.Counter;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicReferenceArray;

import com.google.common.annotations.VisibleForTesting;
import org.apache.tuweni.units.bigints.UInt256;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Processes the blocks the BAL processor does not, like {@link
 * OptimisticConcurrentTransactionProcessor}, and runs a transaction again before block processing
 * reaches it once the values its run read have changed.
 *
 * <p>Each finished run leaves a read/write set, which {@link BlockReadWriteSets} indexes by slot. A
 * refresh worker runs the transactions whose read/write sets the writes before them invalidate
 * again, nearest to block processing first, with the slots they read seeded with the values the
 * transactions before them leave. Block processing takes a refreshed result when the block holds
 * every value the refresh read, and otherwise checks the transaction's run as the optimistic
 * processor does. It never waits for a refresh. It reports the writes of the transactions it
 * executes itself, which invalidates the read/write sets that read those slots at other values.
 */
public class HandoffTransactionProcessor extends OptimisticConcurrentTransactionProcessor {

  private static final Logger LOG = LoggerFactory.getLogger(HandoffTransactionProcessor.class);

  private record BlockRun(
      ProtocolContext protocolContext,
      BlockHeader blockHeader,
      List<Transaction> transactions,
      Address miningBeneficiary,
      BlockHashLookup blockHashLookup,
      Wei blobGasPrice,
      Optional<BlockAccessListBuilder> blockAccessListBuilder,
      Optional<BlockHeader> maybeParentHeader) {}

  private final Optional<Executor> refreshExecutor;
  private final Optional<Counter> refreshCounter;
  private final Optional<Counter> refreshedTransactionCounter;
  private final Optional<ReplayCauses.Metrics> replayCauseMetrics;

  private volatile @Nullable BlockReadWriteSets readWriteSets;
  // the read/write set each run stored, which a refresh replaces among the latest ones
  @VisibleForTesting volatile @Nullable AtomicReferenceArray<ReadWriteSet> runReadWriteSets;
  private volatile @Nullable BlockRun blockRun;
  private volatile @Nullable ReplayCauses replayCauses;

  /**
   * Creates the processor of one block.
   *
   * @param transactionProcessor the processor of single transactions
   * @param refreshExecutor runs the block's refresh worker, or empty for block processing to run
   *     the refreshes the worker would before each transaction, so that tests know when they happen
   * @param refreshCounter counts the refreshes the block runs
   * @param refreshedTransactionCounter counts the transactions whose refreshed result is taken
   */
  public HandoffTransactionProcessor(
      final MainnetTransactionProcessor transactionProcessor,
      final Optional<Executor> refreshExecutor,
      final Optional<Counter> refreshCounter,
      final Optional<Counter> refreshedTransactionCounter) {
    this(
        transactionProcessor,
        refreshExecutor,
        refreshCounter,
        refreshedTransactionCounter,
        Optional.empty());
  }

  HandoffTransactionProcessor(
      final MainnetTransactionProcessor transactionProcessor,
      final Optional<Executor> refreshExecutor,
      final Optional<Counter> refreshCounter,
      final Optional<Counter> refreshedTransactionCounter,
      final Optional<ReplayCauses.Metrics> replayCauseMetrics) {
    super(transactionProcessor);
    this.refreshExecutor = refreshExecutor;
    this.refreshCounter = refreshCounter;
    this.refreshedTransactionCounter = refreshedTransactionCounter;
    this.replayCauseMetrics = replayCauseMetrics;
  }

  @Override
  public void runAsyncBlock(
      final ProtocolContext protocolContext,
      final BlockHeader blockHeader,
      final List<Transaction> transactions,
      final Address miningBeneficiary,
      final BlockHashLookup blockHashLookup,
      final Wei blobGasPrice,
      final Executor executor,
      final Optional<BlockAccessListBuilder> blockAccessListBuilder,
      final Optional<BlockHeader> maybeParentHeader) {
    final ReplayCauses causes =
        replayCauseMetrics
            .map(
                metrics ->
                    new ReplayCauses(
                        metrics,
                        transactions.stream().mapToLong(Transaction::getGasLimit).toArray(),
                        System::nanoTime))
            .orElse(null);
    final BlockReadWriteSets sets =
        new BlockReadWriteSets(transactions.size(), causes == null ? null : causes::invalidated);
    final BlockRun run =
        new BlockRun(
            protocolContext,
            blockHeader,
            transactions,
            miningBeneficiary,
            blockHashLookup,
            blobGasPrice,
            blockAccessListBuilder,
            maybeParentHeader);
    // set before the runs start, as each stores its read/write set when it ends
    runReadWriteSets = new AtomicReferenceArray<>(transactions.size());
    readWriteSets = sets;
    blockRun = run;
    replayCauses = causes;

    super.runAsyncBlock(
        protocolContext,
        blockHeader,
        transactions,
        miningBeneficiary,
        blockHashLookup,
        blobGasPrice,
        executor,
        blockAccessListBuilder,
        maybeParentHeader);

    // block processing reaches the first two transactions before a worker could refresh them
    if (refreshExecutor.isPresent() && maybeParentHeader.isPresent() && transactions.size() > 2) {
      try {
        refreshExecutor.get().execute(() -> refreshInvalidated(sets, run, causes));
      } catch (final RejectedExecutionException e) {
        LOG.debug("Could not start refreshing the block's runs", e);
      }
    }
  }

  @Override
  protected void onRunFinished(
      final int transactionLocation, final ParallelizedTransactionContext context) {
    final BlockReadWriteSets sets = readWriteSets;
    final AtomicReferenceArray<ReadWriteSet> runs = runReadWriteSets;
    // a refresh stores its read/write set itself
    if (sets == null
        || runs == null
        || context.seeds() != null
        || context.transactionProcessingResult().isInvalid()) {
      return;
    }

    final ReadWriteSet readWriteSet = ReadWriteSet.of(context, null);
    runs.set(transactionLocation, readWriteSet);
    // block processing passed the transaction while it ran, and took its entry out before
    if (sets.blockProcessingAt() >= transactionLocation) {
      runs.compareAndSet(transactionLocation, readWriteSet, null);
    }

    sets.store(transactionLocation, readWriteSet, true);
  }

  @Override
  protected void onRunStarted(final int transactionLocation, final boolean inChain) {
    final ReplayCauses causes = replayCauses;
    if (causes != null) {
      causes.runStarted(transactionLocation, inChain);
    }
  }

  @Override
  protected void onRunEnded(final int transactionLocation, final boolean inChain) {
    final ReplayCauses causes = replayCauses;
    if (causes != null) {
      causes.runEnded(transactionLocation, inChain);
    }
  }

  @Override
  protected void onChained(final int transactionLocation) {
    final ReplayCauses causes = replayCauses;
    if (causes != null) {
      causes.chained(transactionLocation);
    }
  }

  @Override
  public Optional<TransactionProcessingResult> getProcessingResult(
      final MutableWorldState worldState,
      final Address miningBeneficiary,
      final Transaction transaction,
      final int transactionLocation,
      final Optional<Counter> confirmedParallelizedTransactionCounter,
      final Optional<Counter> conflictingButCachedTransactionCounter) {
    final BlockReadWriteSets sets = readWriteSets;
    if (sets == null) {
      return super.getProcessingResult(
          worldState,
          miningBeneficiary,
          transaction,
          transactionLocation,
          confirmedParallelizedTransactionCounter,
          conflictingButCachedTransactionCounter);
    }

    final BlockRun run = blockRun;
    if (refreshExecutor.isEmpty() && run != null) {
      // the refreshes the worker runs before block processing gets here
      for (int position = nextInvalidated(sets); position >= 0; position = nextInvalidated(sets)) {
        refresh(sets, run, position, replayCauses);
      }
    }

    sets.blockProcessingReached(transactionLocation);
    final ReadWriteSet latest = sets.latest(transactionLocation);
    final CompletableFuture<ParallelizedTransactionContext> takenOver =
        takeOverRuns(transactionLocation);
    final ReplayCauses causes = replayCauses;
    // read before the run is stopped
    final Cause runCause = causes == null ? null : causes.runCause(transactionLocation, takenOver);
    final ParallelizedTransactionContext runResult = finishedRun(transaction, takenOver);
    // Taken out so that the block doesn't hold every run's accumulators until it ends. A run
    // stores its set before its future completes, so the set of a finished run is there.
    final AtomicReferenceArray<ReadWriteSet> runs = runReadWriteSets;
    final ReadWriteSet storedRun = runs == null ? null : runs.getAndSet(transactionLocation, null);
    if (latest != null && latest.refreshed) {
      final Optional<TransactionProcessingResult> refreshed =
          takeOrRejectRefresh(
              worldState,
              miningBeneficiary,
              transaction,
              latest,
              confirmedParallelizedTransactionCounter,
              // the transaction conflicts only if its run doesn't hold either
              runResult == null ? conflictingButCachedTransactionCounter : Optional.empty());
      if (refreshed.isPresent()) {
        refreshedTransactionCounter.ifPresent(Counter::inc);
        sets.reportTaken(transactionLocation, latest);
        return refreshed;
      }

      // The run can still hold: a transaction before it that block processing executed may not
      // have made the write the refresh started from, which leaves the value the run read.
    }

    if (runResult == null) {
      if (causes != null) {
        causes.replayed(transactionLocation, runCause);
      }
      return Optional.empty();
    }

    final Optional<TransactionProcessingResult> result =
        takeOrReject(
            worldState,
            miningBeneficiary,
            transaction,
            runResult,
            confirmedParallelizedTransactionCounter,
            conflictingButCachedTransactionCounter);
    if (result.isPresent()) {
      sets.reportTaken(transactionLocation, runReadWriteSet(storedRun, runResult));
    } else if (causes != null) {
      causes.replayed(
          transactionLocation,
          conflictCause(
              worldState, miningBeneficiary, transaction, transactionLocation, runResult, latest));
    }

    return result;
  }

  // why block processing rejected the run's result, after it did
  private Cause conflictCause(
      final MutableWorldState worldState,
      final Address miningBeneficiary,
      final Transaction transaction,
      final int transactionLocation,
      final ParallelizedTransactionContext runResult,
      final @Nullable ReadWriteSet latest) {
    if (runResult.transactionProcessingResult().isInvalid()) {
      return Cause.INVALID;
    }
    if (runResult.chainPredecessorAccumulator() != null) {
      return Cause.CHAINED_CONFLICT;
    }

    @SuppressWarnings("unchecked")
    final PathBasedWorldStateUpdateAccumulator<? extends BonsaiAccount> blockAccumulator =
        (PathBasedWorldStateUpdateAccumulator<? extends BonsaiAccount>)
            ((PathBasedWorldState) worldState).updater();
    if (TransactionCollisionDetector.hasAccountCollision(
        transaction, miningBeneficiary, runResult, blockAccumulator)) {
      return Cause.ACCOUNT_CONFLICT;
    }
    if (latest != null && latest.refreshed) {
      return Cause.REFRESH_REJECTED;
    }

    final BlockReadWriteSets sets = readWriteSets;
    if (sets == null || !sets.wasInvalidated(transactionLocation)) {
      return Cause.STORAGE_UNSEEN;
    }
    return sets.refreshesUsedUp() ? Cause.STORAGE_NO_REFRESH_LEFT : Cause.STORAGE_NOT_REFRESHED;
  }

  // the read/write set the run stored, which a refresh may have replaced among the latest ones
  private static ReadWriteSet runReadWriteSet(
      final @Nullable ReadWriteSet stored, final ParallelizedTransactionContext runResult) {
    return stored != null && stored.context.equals(runResult)
        ? stored
        : ReadWriteSet.of(runResult, null);
  }

  @Override
  public void onExecutedSequentially(final int location, final WorldUpdater transactionUpdater) {
    final ReplayCauses causes = replayCauses;
    if (causes != null) {
      causes.executed(location);
    }

    final BlockReadWriteSets sets = readWriteSets;
    if (sets == null) {
      return;
    }

    // read from the updater on this thread before the commit, hashed on the refresh worker
    final List<RawWrite> writes = new ArrayList<>();
    for (final Account account : transactionUpdater.getTouchedAccounts()) {
      if (account instanceof MutableAccount mutable) {
        for (final Map.Entry<UInt256, UInt256> slot : mutable.getUpdatedStorage().entrySet()) {
          writes.add(new RawWrite(mutable.getAddress(), slot.getKey(), slot.getValue()));
        }
      }
    }

    // Creating a contract clears its storage too, which no run read: before the address has code,
    // nothing reads its slots.
    sets.reportExecuted(
        location, writes, Set.copyOf(transactionUpdater.getDeletedAccountAddresses()));
  }

  @Override
  public void abort() {
    final BlockReadWriteSets sets = readWriteSets;
    final ReplayCauses causes = replayCauses;
    if (sets != null) {
      sets.finish();
    }

    readWriteSets = null;
    runReadWriteSets = null;
    blockRun = null;
    replayCauses = null;
    super.abort();
    if (sets != null && causes != null) {
      causes.report(sets);
    }
  }

  /**
   * Refreshes the read/write sets the block's earlier transactions invalidate, nearest to block
   * processing first, until block processing reaches the block's last transaction.
   */
  private void refreshInvalidated(
      final BlockReadWriteSets sets, final BlockRun run, final @Nullable ReplayCauses causes) {
    long busyNanos = 0;
    long waitingNanos = 0;
    try {
      while (!sets.isFinished() && sets.blockProcessingAt() < sets.size() - 1) {
        final long start = System.nanoTime();
        final int position = nextInvalidated(sets);
        if (position < 0) {
          final long waitStart = System.nanoTime();
          sets.waitForWork();
          waitingNanos += System.nanoTime() - waitStart;
          busyNanos += waitStart - start;
        } else {
          refresh(sets, run, position, causes);
          busyNanos += System.nanoTime() - start;
        }
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (final RuntimeException e) {
      LOG.debug("Error refreshing the block's runs", e);
    } finally {
      if (causes != null) {
        causes.refreshWorkerTime(busyNanos, waitingNanos);
      }
    }
  }

  /**
   * Indexes what block processing reported and takes the invalidated position nearest to it. The
   * transaction block processing reaches next is left to it.
   *
   * @return the position to refresh, or -1 if there is none
   */
  private static int nextInvalidated(final BlockReadWriteSets sets) {
    sets.applyReported();
    return sets.takeInvalidated(sets.blockProcessingAt() + 1);
  }

  private void refresh(
      final BlockReadWriteSets sets,
      final BlockRun run,
      final int position,
      final @Nullable ReplayCauses causes) {
    final ReadWriteSet invalidated = sets.latest(position);
    // a chain member runs on its predecessor's result, which a refresh on the parent state lacks
    if (invalidated == null
        || !invalidated.refreshable
        || invalidated.context.chainPredecessorAccumulator() != null) {
      refreshStep(causes, position, RefreshStep.NOT_REFRESHABLE);
      return;
    }

    final Map<Address, Map<StorageSlotKey, UInt256>> seeds = sets.seedsFor(position, invalidated);
    if (seeds == null) {
      refreshStep(causes, position, RefreshStep.NO_SEEDS);
      return;
    }
    if (sets.blockProcessingAt() >= position) {
      refreshStep(causes, position, RefreshStep.REACHED);
      return;
    }

    refreshStep(causes, position, RefreshStep.STARTED);
    sets.refreshStarts();
    final ParallelizedTransactionContext context;
    try {
      context =
          runSeeded(
              run.protocolContext(),
              run.blockHeader(),
              position,
              run.transactions().get(position),
              run.miningBeneficiary(),
              run.blockHashLookup(),
              run.blobGasPrice(),
              run.blockAccessListBuilder(),
              run.maybeParentHeader(),
              seeds);
    } catch (final RuntimeException e) {
      LOG.debug("Error refreshing the run of transaction {}", position, e);
      refreshStep(causes, position, RefreshStep.FAILED);
      return;
    }

    refreshCounter.ifPresent(Counter::inc);
    if (context == null || context.transactionProcessingResult().isInvalid()) {
      refreshStep(causes, position, RefreshStep.FAILED);
      return;
    }

    sets.store(position, ReadWriteSet.of(context, context.seeds()), false);
    refreshStep(causes, position, RefreshStep.STORED);
  }

  private static void refreshStep(
      final @Nullable ReplayCauses causes, final int position, final RefreshStep step) {
    if (causes != null) {
      causes.refreshStep(position, step);
    }
  }
}
