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
package org.hyperledger.besu.ethereum.mainnet.staterootcommitter;

import static org.hyperledger.besu.ethereum.mainnet.staterootcommitter.DefaultStateRootCommitter.hasStorageChange;
import static org.hyperledger.besu.ethereum.mainnet.staterootcommitter.DefaultStateRootCommitter.startingStorageRoot;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.StorageSlotKey;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockProcessingExecutors;
import org.hyperledger.besu.ethereum.mainnet.staterootcommitter.IncrementalTries.AccountChange;
import org.hyperledger.besu.ethereum.mainnet.staterootcommitter.IncrementalTries.SlotChange;
import org.hyperledger.besu.ethereum.mainnet.staterootcommitter.IncrementalTries.StorageChange;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.account.BonsaiAccount;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiValue;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.BonsaiWorldStateUpdateAccumulator;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.CommittedTransactionChanges;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.accumulator.CommittedTransactionListener;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;
import org.hyperledger.besu.plugin.services.worldstate.StateRootCommitter;
import org.hyperledger.besu.plugin.services.worldstate.StateRootComputation;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;

import org.apache.tuweni.units.bigints.UInt256;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Builds the state root of a block while its transactions execute.
 *
 * <p>When a transaction is committed and no batch is running, the block thread copies the trie
 * values of the accounts changed since the last batch, and another thread applies them to tries
 * kept in memory. {@link #compute} then applies what changed since the last batch, and checks the
 * other accounts against the tries. The tries load the nodes they need themselves, so the world
 * state does not preload them.
 *
 * <p>Only for a frozen world state: the root is computed, nothing is written.
 */
public final class IncrementalStateRootCommitter
    implements StateRootCommitter, CommittedTransactionListener {

  private static final Logger LOG = LoggerFactory.getLogger(IncrementalStateRootCommitter.class);

  /** The trie value of an account as the tries hold it; a null storage root comes from its trie. */
  private record CopiedAccount(
      boolean deleted, long nonce, Wei balance, Hash codeHash, Hash storageRoot) {

    static final CopiedAccount DELETED = new CopiedAccount(true, 0L, null, null, null);

    static CopiedAccount of(final BonsaiAccount account) {
      return new CopiedAccount(
          false,
          account.getNonce(),
          account.getBalance(),
          account.getCodeHash(),
          account.getStorageRoot());
    }
  }

  /** The root an account's storage trie started from, and the slots written to it since. */
  private record CopiedStorage(Hash base, Map<StorageSlotKey, UInt256> slots) {}

  private final BonsaiWorldState worldState;
  private final BonsaiWorldStateUpdateAccumulator accumulator;
  private final CommittedTransactionListener previousListener;
  private final Executor batchExecutor;
  // read and written on the block thread only
  private final Set<Address> changedAddresses = new HashSet<>();
  private final Map<Address, CopiedAccount> copiedAccounts = new HashMap<>();
  private final Map<Address, CopiedStorage> copiedStorages = new HashMap<>();
  private final IncrementalTries tries;
  private CompletableFuture<Void> batch = CompletableFuture.completedFuture(null);

  public IncrementalStateRootCommitter(final BonsaiWorldState worldState) {
    this(worldState, BlockProcessingExecutors.stateRootExecutor());
  }

  IncrementalStateRootCommitter(final BonsaiWorldState worldState, final Executor batchExecutor) {
    this.worldState = worldState;
    this.accumulator = (BonsaiWorldStateUpdateAccumulator) worldState.getAccumulator();
    this.previousListener = accumulator.getCommittedTransactionListener();
    this.batchExecutor = batchExecutor;
    this.tries = new IncrementalTries(worldState);
  }

  /** Starts following the transactions committed to the world state. */
  public IncrementalStateRootCommitter start() {
    worldState.disableCacheMerkleTrieLoader();
    accumulator.setCommittedTransactionListener(this);
    return this;
  }

  @Override
  public void onTransactionCommitted(final CommittedTransactionChanges changes) {
    previousListener.onTransactionCommitted(changes);
    changedAddresses.addAll(changes.changedAddresses());
    if (!batch.isDone() || batch.isCompletedExceptionally()) {
      return;
    }
    final List<AccountChange> accountChanges = copyChanges(changedAddresses);
    changedAddresses.clear();
    if (!accountChanges.isEmpty()) {
      final IncrementalTries target = tries;
      batch = CompletableFuture.runAsync(() -> target.apply(accountChanges), batchExecutor);
    }
  }

  @Override
  public void onReset() {
    // only a failed block resets the accumulator, and its root is not computed
    previousListener.onReset();
  }

  @Override
  public StateRootComputation compute(
      final MutableWorldState mutableWorldState,
      final BlockHeader blockHeader,
      final WorldUpdater worldUpdater) {
    stopFollowing();
    applyLastChanges();
    final int missedAccounts = applyMissedChanges();
    if (missedAccounts > 0) {
      LOG.warn("Incremental state root missed the changes of {} accounts", missedAccounts);
    }
    setStorageRoots();
    return StateRootComputations.pathBased(tries.rootHash(), List.of());
  }

  @Override
  public void cancel() {
    stopFollowing();
  }

  /** Applies what changed since the last batch, and returns the root of the tries. */
  Hash applyLastChanges() {
    awaitBatch();
    // the cleared storages are read now, as the default computation does first
    DefaultStateRootCommitter.clearStorage(worldState, accumulator);
    changedAddresses.addAll(accumulator.getStorageToClear());
    tries.apply(copyChanges(changedAddresses));
    changedAddresses.clear();
    return tries.rootHash();
  }

  /**
   * Compares every account of the block with what the tries hold, without hashing, applies the
   * differences and returns the number of accounts they change. There are some only when a change
   * was not reported.
   */
  int applyMissedChanges() {
    final List<AccountChange> missed = copyChanges(accumulator.getAccountsToUpdate().keySet());
    if (!missed.isEmpty()) {
      tries.apply(missed);
    }
    return missed.size();
  }

  private List<AccountChange> copyChanges(final Collection<Address> addresses) {
    final List<AccountChange> changes = new ArrayList<>();
    for (final Address address : addresses) {
      copyChange(address).ifPresent(changes::add);
    }
    return changes;
  }

  /** The change that brings the account in the tries to its value in the accumulator. */
  private Optional<AccountChange> copyChange(final Address address) {
    final BonsaiValue<BonsaiAccount> value = accumulator.getAccountsToUpdate().get(address);
    if (value == null) {
      return Optional.empty();
    }
    // the tries hold the parent's value of an account no batch wrote
    final CopiedAccount held =
        copiedAccounts.getOrDefault(
            address,
            value.getPrior() == null ? CopiedAccount.DELETED : CopiedAccount.of(value.getPrior()));
    final BonsaiAccount updated = value.getUpdated();
    if (updated == null) {
      if (held.deleted()) {
        return Optional.empty();
      }
      copiedAccounts.put(address, CopiedAccount.DELETED);
      return Optional.of(AccountChange.deleted(address));
    }
    final Map<StorageSlotKey, BonsaiValue<UInt256>> slots =
        accumulator.getStorageToUpdate().get(address);
    final Optional<StorageChange> storage;
    final Hash storageRoot;
    if (slots != null && hasStorageChange(accumulator, address, slots)) {
      storage = Optional.of(copyStorage(address, value.getPrior(), slots));
      storageRoot = null;
    } else {
      storage = Optional.empty();
      storageRoot =
          slots != null
              ? startingStorageRoot(accumulator, address, value.getPrior())
              : updated.getStorageRoot();
    }
    final CopiedAccount copied =
        new CopiedAccount(
            false, updated.getNonce(), updated.getBalance(), updated.getCodeHash(), storageRoot);
    if (copied.equals(held) && storage.map(StorageChange::isEmpty).orElse(true)) {
      return Optional.empty();
    }
    copiedAccounts.put(address, copied);
    return Optional.of(
        new AccountChange(
            address,
            false,
            copied.nonce(),
            copied.balance(),
            copied.codeHash(),
            storageRoot,
            storage));
  }

  /** The slots that bring the account's storage trie to the block's slot values. */
  private StorageChange copyStorage(
      final Address address,
      final BonsaiAccount prior,
      final Map<StorageSlotKey, BonsaiValue<UInt256>> slots) {
    if (accumulator.getStorageToClear().contains(address)) {
      return copyClearedStorage(address, slots);
    }
    final CopiedStorage held = copiedStorages.get(address);
    final CopiedStorage copied =
        held != null
            ? held
            : new CopiedStorage(startingStorageRoot(accumulator, address, prior), new HashMap<>());
    copiedStorages.put(address, copied);
    final List<SlotChange> slotChanges = new ArrayList<>();
    for (final Map.Entry<StorageSlotKey, BonsaiValue<UInt256>> slot : slots.entrySet()) {
      // a slot set back after a batch wrote it is written again, with its base value
      if (slot.getValue().isUnchanged() && !copied.slots().containsKey(slot.getKey())) {
        continue;
      }
      final UInt256 value = orZero(slot.getValue().getUpdated());
      if (!value.equals(copied.slots().put(slot.getKey(), value))) {
        slotChanges.add(new SlotChange(slot.getKey().getSlotHash(), value));
      }
    }
    return new StorageChange(
        held == null ? Optional.of(copied.base()) : Optional.empty(), slotChanges);
  }

  /**
   * A cleared storage holds the slots the block wrote since, and the accumulator can drop some of
   * them: the trie restarts empty whenever they differ from what it holds.
   */
  private StorageChange copyClearedStorage(
      final Address address, final Map<StorageSlotKey, BonsaiValue<UInt256>> slots) {
    final Map<StorageSlotKey, UInt256> values = new HashMap<>();
    for (final Map.Entry<StorageSlotKey, BonsaiValue<UInt256>> slot : slots.entrySet()) {
      final UInt256 value = slot.getValue().getUpdated();
      if (value != null && !value.isZero()) {
        values.put(slot.getKey(), value);
      }
    }
    final CopiedStorage copied = new CopiedStorage(Hash.EMPTY_TRIE_HASH, values);
    if (copied.equals(copiedStorages.get(address))) {
      return new StorageChange(Optional.empty(), List.of());
    }
    copiedStorages.put(address, copied);
    return new StorageChange(
        Optional.of(copied.base()),
        values.entrySet().stream()
            .map(slot -> new SlotChange(slot.getKey().getSlotHash(), slot.getValue()))
            .toList());
  }

  /** Sets the storage roots of the updated accounts, as the default computation does. */
  private void setStorageRoots() {
    for (final Map.Entry<Address, ? extends Map<StorageSlotKey, BonsaiValue<UInt256>>> entry :
        accumulator.getStorageToUpdate().entrySet()) {
      final Address address = entry.getKey();
      final BonsaiValue<BonsaiAccount> value = accumulator.getAccountsToUpdate().get(address);
      if (value == null || value.getUpdated() == null) {
        continue;
      }
      value
          .getUpdated()
          .setStorageRoot(
              hasStorageChange(accumulator, address, entry.getValue())
                  ? tries.storageRoot(address).orElseThrow()
                  : startingStorageRoot(accumulator, address, value.getPrior()));
    }
  }

  private void awaitBatch() {
    try {
      batch.join();
    } catch (final CompletionException e) {
      if (e.getCause() instanceof RuntimeException cause) {
        throw cause;
      }
      throw e;
    }
  }

  private void stopFollowing() {
    if (accumulator.getCommittedTransactionListener() == this) {
      accumulator.setCommittedTransactionListener(previousListener);
    }
  }

  private static UInt256 orZero(final UInt256 value) {
    return value == null ? UInt256.ZERO : value;
  }
}
