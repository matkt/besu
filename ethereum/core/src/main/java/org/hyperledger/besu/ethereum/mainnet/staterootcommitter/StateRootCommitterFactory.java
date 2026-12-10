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

import org.hyperledger.besu.ethereum.ProtocolContext;
import org.hyperledger.besu.ethereum.mainnet.BalConfiguration;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessList;
import org.hyperledger.besu.ethereum.mainnet.block.access.list.BlockAccessListAccountLookup;
import org.hyperledger.besu.ethereum.trie.forest.ForestWorldStateArchive;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.provider.PathBasedWorldStateProvider;
import org.hyperledger.besu.ethereum.trie.pathbased.bonsai.worldview.BonsaiWorldState;
import org.hyperledger.besu.plugin.data.BlockHeader;
import org.hyperledger.besu.plugin.services.worldstate.MutableWorldState;
import org.hyperledger.besu.plugin.services.worldstate.StateRootCommitter;

import java.util.Optional;

/**
 * Picks one committer per block:
 *
 * <ul>
 *   <li>{@link ForestStateRootCommitter} — Forest archive
 *   <li>{@link BalStateRootCommitter} — Bonsai + BAL background root
 *   <li>{@link IncrementalStateRootCommitter} — Bonsai frozen world state, root built during
 *       execution
 *   <li>{@link TrieDisabledStateRootCommitter} — Bonsai flat (trie-disabled) mode
 *   <li>{@link DefaultStateRootCommitter} — Bonsai accumulator at persist
 * </ul>
 */
public final class StateRootCommitterFactory {

  private enum Mode {
    BAL,
    INCREMENTAL,
    DEFAULT,
    FOREST,
    TRIE_DISABLED
  }

  /** System property that builds the state root of frozen world states during execution. */
  public static final String INCREMENTAL_STATE_ROOT_PROPERTY = "besu.block.incrementalStateRoot";

  private final BalConfiguration balConfiguration;
  private final boolean incrementalStateRootEnabled;

  public StateRootCommitterFactory(final BalConfiguration balConfiguration) {
    this(balConfiguration, Boolean.getBoolean(INCREMENTAL_STATE_ROOT_PROPERTY));
  }

  public StateRootCommitterFactory(
      final BalConfiguration balConfiguration, final boolean incrementalStateRootEnabled) {
    this.balConfiguration = balConfiguration;
    this.incrementalStateRootEnabled = incrementalStateRootEnabled;
  }

  public StateRootCommitter forBlock(
      final ProtocolContext protocolContext,
      final BlockHeader blockHeader,
      final Optional<BlockAccessList> maybeBal,
      final MutableWorldState worldState) {
    return switch (resolveMode(protocolContext, maybeBal, worldState)) {
      case BAL ->
          new BalStateRootCommitter(
                  protocolContext,
                  blockHeader,
                  BlockAccessListAccountLookup.of(maybeBal.get()),
                  worldState.isStorageFrozen())
              .start();
      case INCREMENTAL -> new IncrementalStateRootCommitter((BonsaiWorldState) worldState).start();
      case DEFAULT -> new DefaultStateRootCommitter();
      case FOREST -> ForestStateRootCommitter.INSTANCE;
      case TRIE_DISABLED -> TrieDisabledStateRootCommitter.INSTANCE;
    };
  }

  private Mode resolveMode(
      final ProtocolContext protocolContext,
      final Optional<BlockAccessList> maybeBal,
      final MutableWorldState worldState) {
    if (protocolContext.getWorldStateArchive() instanceof ForestWorldStateArchive) {
      return Mode.FOREST;
    }
    if (maybeBal.isPresent()
        && balConfiguration.isBalStateRootEnabled()
        && !isTrieDisabled(protocolContext)) {
      return Mode.BAL;
    }
    if (isTrieDisabled(protocolContext)) {
      return Mode.TRIE_DISABLED;
    }
    // it computes the root only, so the world state must write no trie node
    if (incrementalStateRootEnabled
        && worldState instanceof BonsaiWorldState
        && worldState.isStorageFrozen()) {
      return Mode.INCREMENTAL;
    }
    return Mode.DEFAULT;
  }

  private static boolean isTrieDisabled(final ProtocolContext protocolContext) {
    return protocolContext.getWorldStateArchive() instanceof PathBasedWorldStateProvider provider
        && provider.getWorldStateSharedSpec().isTrieDisabled();
  }
}
