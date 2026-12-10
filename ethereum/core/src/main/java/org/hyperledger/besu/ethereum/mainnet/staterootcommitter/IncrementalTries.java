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

import static org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldView.encodeTrieValue;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.ethereum.mainnet.parallelization.BlockProcessingExecutors;
import org.hyperledger.besu.ethereum.rlp.RLP;
import org.hyperledger.besu.ethereum.trie.MerkleTrie;
import org.hyperledger.besu.ethereum.trie.MerkleTrieException;
import org.hyperledger.besu.ethereum.trie.common.PatriciaTrieAccountValue;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.units.bigints.UInt256;

/**
 * The account trie and storage tries of one block, kept in memory and updated by batches of account
 * changes. A batch only hashes the nodes on the paths it changes. Batches run one at a time.
 */
final class IncrementalTries {

  /**
   * The trie value of an account. Its storage root is {@code storageRoot}, or the root of its
   * storage trie once {@code storage} is applied when {@code storage} is present.
   */
  record AccountChange(
      Address address,
      boolean deleted,
      long nonce,
      Wei balance,
      Hash codeHash,
      Hash storageRoot,
      Optional<StorageChange> storage) {

    static AccountChange deleted(final Address address) {
      return new AccountChange(address, true, 0L, Wei.ZERO, Hash.EMPTY, null, Optional.empty());
    }
  }

  /** Slots to write to a storage trie, after restarting it from {@code newBase} when present. */
  record StorageChange(Optional<Hash> newBase, List<SlotChange> slots) {

    boolean isEmpty() {
      return newBase.isEmpty() && slots.isEmpty();
    }
  }

  /** A slot value to write; zero removes the slot. */
  record SlotChange(Hash slotHash, UInt256 value) {}

  private final BonsaiWorldState worldState;
  private final MerkleTrie<Bytes, Bytes> accountTrie;
  private final Map<Address, MerkleTrie<Bytes, Bytes>> storageTries = new HashMap<>();

  IncrementalTries(final BonsaiWorldState worldState) {
    this.worldState = worldState;
    this.accountTrie = worldState.createAccountStateTrie();
  }

  /** Applies the changes, storage tries first, and hashes the nodes they change. */
  void apply(final List<AccountChange> changes) {
    final Map<Address, CompletableFuture<Hash>> storageRoots = new HashMap<>();
    for (final AccountChange change : changes) {
      change
          .storage()
          .ifPresent(
              storage -> {
                final MerkleTrie<Bytes, Bytes> trie = storageTrie(change.address(), storage);
                storageRoots.put(
                    change.address(),
                    CompletableFuture.supplyAsync(
                        () -> applySlots(change.address(), trie, storage.slots()),
                        BlockProcessingExecutors.storageTrieExecutor()));
              });
    }
    for (final AccountChange change : changes) {
      final Bytes key = change.address().addressHash().getBytes();
      try {
        if (change.deleted()) {
          accountTrie.remove(key);
        } else {
          final CompletableFuture<Hash> storageRoot = storageRoots.get(change.address());
          accountTrie.putDeferred(
              key,
              ignored ->
                  Optional.of(
                      encode(
                          change,
                          storageRoot == null ? change.storageRoot() : storageRoot.join())));
        }
      } catch (final MerkleTrieException e) {
        throw new MerkleTrieException(
            e.getMessage(), Optional.of(change.address()), e.getHash(), e.getLocation());
      }
    }
    // hashes the changed nodes now, on the thread that applies the batch
    accountTrie.getRootHash();
  }

  Hash rootHash() {
    return Hash.wrap(accountTrie.getRootHash());
  }

  /** The root of the account's storage trie, empty when no batch wrote its storage. */
  Optional<Hash> storageRoot(final Address address) {
    return Optional.ofNullable(storageTries.get(address))
        .map(trie -> Hash.wrap(trie.getRootHash()));
  }

  private MerkleTrie<Bytes, Bytes> storageTrie(final Address address, final StorageChange storage) {
    if (storage.newBase().isPresent()) {
      final MerkleTrie<Bytes, Bytes> trie =
          worldState.createStorageTrie(address.addressHash(), storage.newBase().get());
      storageTries.put(address, trie);
      return trie;
    }
    // the first storage change of an account carries its base
    return storageTries.get(address);
  }

  private static Hash applySlots(
      final Address address, final MerkleTrie<Bytes, Bytes> trie, final List<SlotChange> slots) {
    try {
      for (final SlotChange slot : slots) {
        if (slot.value().isZero()) {
          trie.remove(slot.slotHash().getBytes());
        } else {
          trie.put(slot.slotHash().getBytes(), encodeTrieValue(slot.value()));
        }
      }
      return Hash.wrap(trie.getRootHash());
    } catch (final MerkleTrieException e) {
      throw new MerkleTrieException(
          e.getMessage(), Optional.of(address), e.getHash(), e.getLocation());
    }
  }

  private static Bytes encode(final AccountChange change, final Hash storageRoot) {
    return RLP.encode(
        new PatriciaTrieAccountValue(
                change.nonce(), change.balance(), storageRoot, change.codeHash())
            ::writeTo);
  }
}
