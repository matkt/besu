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
package org.hyperledger.besu.ethereum.trie.patricia;

import org.hyperledger.besu.crypto.KeccakBatch;
import org.hyperledger.besu.ethereum.trie.Node;
import org.hyperledger.besu.ethereum.trie.NodeUpdater;
import org.hyperledger.besu.ethereum.trie.TrieBytes;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ForkJoinTask;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * Hashes the dirty nodes of a trie from the leaves up, one level at a time, so that the nodes of a
 * level are hashed together by {@link KeccakBatch}.
 *
 * <p>When committing, each dirty node is passed to the node updater, as {@link
 * org.hyperledger.besu.ethereum.trie.CommitVisitor} does. When only hashing, a node hashed by an
 * earlier call is skipped with its subtree. A large level is split into fork-join tasks, so {@link
 * #hash} runs in the pool that should run them.
 *
 * @param <V> the type of values stored in the trie
 */
final class DirtyNodeHasher<V> {

  // small, so a level is spread over the pool, and two full SIMD groups on 8 lanes
  private static final int NODES_PER_TASK = 16;

  private record LocatedNode<V>(Node<V> node, Bytes location) {}

  private final Optional<NodeUpdater> maybeNodeUpdater;
  // level h holds the nodes whose highest visited child is in level h - 1, leaves in level 0
  private final List<List<LocatedNode<V>>> levels = new ArrayList<>();

  DirtyNodeHasher(final Optional<NodeUpdater> maybeNodeUpdater) {
    this.maybeNodeUpdater = maybeNodeUpdater;
  }

  void hash(final Node<V> root) {
    if (!shouldVisit(root)) {
      return;
    }
    collect(root, Bytes.EMPTY);
    for (final List<LocatedNode<V>> level : levels) {
      if (level.size() <= NODES_PER_TASK) {
        hash(level, 0, level.size());
      } else {
        final List<ForkJoinTask<?>> tasks = new ArrayList<>();
        for (int from = 0; from < level.size(); from += NODES_PER_TASK) {
          final int start = from;
          final int end = Math.min(from + NODES_PER_TASK, level.size());
          tasks.add(ForkJoinTask.adapt(() -> hash(level, start, end)));
        }
        ForkJoinTask.invokeAll(tasks);
      }
    }
  }

  private boolean shouldVisit(final Node<V> node) {
    return node.isDirty() && (maybeNodeUpdater.isPresent() || cachedHash(node).isEmpty());
  }

  /** Adds the node and the descendants to visit to their level, and returns the node's level. */
  private int collect(final Node<V> node, final Bytes location) {
    int level = 0;
    if (node instanceof BranchNode<V> branch) {
      for (int i = 0; i < branch.maxChild(); i++) {
        final Node<V> child = branch.child((byte) i);
        if (shouldVisit(child)) {
          level = Math.max(level, collect(child, TrieBytes.append(location, (byte) i)) + 1);
        }
      }
    } else if (node instanceof ExtensionNode<V> extension && shouldVisit(extension.getChild())) {
      level = collect(extension.getChild(), TrieBytes.concat(location, extension.getPath())) + 1;
    }
    while (levels.size() <= level) {
      levels.add(new ArrayList<>());
    }
    levels.get(level).add(new LocatedNode<>(node, location));
    return level;
  }

  private void hash(final List<LocatedNode<V>> level, final int start, final int end) {
    final List<LocatedNode<V>> unhashedNodes = new ArrayList<>(end - start);
    final List<Bytes> encodings = new ArrayList<>(end - start);
    for (int i = start; i < end; i++) {
      final LocatedNode<V> located = level.get(i);
      final Bytes encoded = located.node().getEncodedBytes();
      // a node under 32 bytes is embedded in its parent instead of referenced by its hash
      if (encoded.size() >= 32) {
        final Optional<Bytes32> cachedHash = cachedHash(located.node());
        if (cachedHash.isPresent()) {
          store(located, cachedHash.get(), encoded);
        } else {
          unhashedNodes.add(located);
          encodings.add(encoded);
        }
      }
    }
    final Bytes32[] hashes = KeccakBatch.keccak256(encodings.toArray(Bytes[]::new));
    for (int i = 0; i < hashes.length; i++) {
      final LocatedNode<V> located = unhashedNodes.get(i);
      cacheHash(located.node(), hashes[i]);
      store(located, hashes[i], encodings.get(i));
    }
  }

  private void store(final LocatedNode<V> located, final Bytes32 hash, final Bytes encoded) {
    maybeNodeUpdater.ifPresent(updater -> updater.store(located.location(), hash, encoded));
  }

  private static <V> Optional<Bytes32> cachedHash(final Node<V> node) {
    return switch (node) {
      case BranchNode<V> branch -> branch.cachedHash();
      case ExtensionNode<V> extension -> extension.cachedHash();
      case LeafNode<V> leaf -> leaf.cachedHash();
      default -> Optional.empty();
    };
  }

  private static <V> void cacheHash(final Node<V> node, final Bytes32 hash) {
    switch (node) {
      case BranchNode<V> branch -> branch.cacheHash(hash);
      case ExtensionNode<V> extension -> extension.cacheHash(hash);
      case LeafNode<V> leaf -> leaf.cacheHash(hash);
      default -> {
        // only branches, extensions and leaves are dirty
      }
    }
  }
}
