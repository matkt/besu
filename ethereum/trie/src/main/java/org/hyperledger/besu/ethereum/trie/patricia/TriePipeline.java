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
import org.hyperledger.besu.ethereum.trie.NullNode;
import org.hyperledger.besu.ethereum.trie.TrieBytes;
import org.hyperledger.besu.ethereum.trie.patricia.ParallelStoredMerklePatriciaTrie.UpdateEntry;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountedCompleter;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * Applies the updates of a trie as a pipeline of steps, with no thread waiting on another.
 *
 * <p>Each changed node is loaded, routes its updates to its children, is rebuilt once its children
 * are done, then is encoded, hashed and stored once its changed children are hashed. The thread
 * that finishes the last child of a node goes on with that node. A subtree with several updates
 * runs in its own task, which any free thread of the pool can take. Each task hashes its ready
 * nodes in batches of {@link KeccakBatch}. The pipeline completes when no step is left, with the
 * new root as its result.
 *
 * <p>When committing, each changed node is passed to the node updater. When only hashing, a node
 * hashed by an earlier call is skipped with its subtree.
 *
 * @param <V> the type of values stored in the trie
 */
final class TriePipeline<V> extends CountedCompleter<Node<V>> {

  /** A node the updates go through, and the children it waits for. */
  private static final class NodeStep<V> {
    private final Node<V> original;
    private final Bytes location;
    private final List<UpdateEntry<V>> updates;
    private final NodeStep<V> parent;
    private final int childIndex;
    // children not done yet, plus one until they are all routed
    private final AtomicInteger waiting = new AtomicInteger(1);
    // the branch or extension to rebuild from its children
    private Node<V> node;
    private List<Node<V>> children;
    private Node<V> result;

    private NodeStep(
        final Node<V> original,
        final Bytes location,
        final List<UpdateEntry<V>> updates,
        final NodeStep<V> parent,
        final int childIndex) {
      this.original = original;
      this.location = location;
      this.updates = updates;
      this.parent = parent;
      this.childIndex = childIndex;
    }
  }

  /** A changed node to hash once its changed children are hashed, all in the same task. */
  private static final class HashJob<V> {
    private final Node<V> node;
    private final Bytes location;
    // the job of the parent node, or null for the result of a step
    private final HashJob<V> parent;
    private final NodeStep<V> step;
    // children not hashed yet, plus one until they are all found
    private int waiting = 1;

    private HashJob(
        final Node<V> node, final Bytes location, final HashJob<V> parent, final NodeStep<V> step) {
      this.node = node;
      this.location = location;
      this.parent = parent;
      this.step = step;
    }
  }

  /** Runs a step, then every step it makes ready. */
  private final class StepTask extends CountedCompleter<Void> {
    private final NodeStep<V> step;
    private List<HashJob<V>> readyToHash = new ArrayList<>(batchSize);

    private StepTask(final CountedCompleter<?> completer, final NodeStep<V> step) {
      super(completer);
      this.step = step;
    }

    @Override
    public void compute() {
      route(step);
      // hashing a node can make its parent ready, so hash until nothing is left
      while (!readyToHash.isEmpty()) {
        hashReadyNodes();
      }
      tryComplete();
    }

    private void route(final NodeStep<V> step) {
      route(step, trie.loadNode(step.original));
    }

    private void route(final NodeStep<V> step, final Node<V> node) {
      final boolean manyUpdates = step.updates.size() > 1;
      switch (node) {
        case BranchNode<V> branch -> routeToChildren(step, branch);
        case ExtensionNode<V> extension -> routeThroughExtension(step, extension);
        case LeafNode<V> leaf when manyUpdates ->
            routeToChildren(step, trie.buildBranchFromLeaf(leaf));
        case NullNode<V> ignored when manyUpdates -> routeToChildren(step, trie.buildEmptyBranch());
        default -> finish(step, trie.applyUpdates(node, step.location, step.updates));
      }
    }

    private void routeToChildren(final NodeStep<V> step, final BranchNode<V> branch) {
      step.node = branch;
      step.children = new ArrayList<>(branch.getChildren());
      final Map<Byte, List<UpdateEntry<V>>> groups =
          trie.groupUpdatesByNibble(step.updates, step.location.size());
      step.waiting.addAndGet(groups.size());
      final List<NodeStep<V>> smallSteps = new ArrayList<>();
      groups.forEach(
          (nibble, childUpdates) -> {
            final NodeStep<V> child =
                new NodeStep<>(
                    branch.child(nibble),
                    TrieBytes.append(step.location, nibble),
                    childUpdates,
                    step,
                    nibble);
            // a single update is cheaper to run here than in a task
            if (childUpdates.size() > 1 && groups.size() > 1) {
              addToPendingCount(1);
              new StepTask(this, child).fork();
            } else {
              smallSteps.add(child);
            }
          });
      smallSteps.forEach(this::route);
      childDone(step);
    }

    private void routeThroughExtension(final NodeStep<V> step, final ExtensionNode<V> extension) {
      final Bytes path = extension.getPath();
      final int divergenceIndex =
          trie.findDivergencePoint(step.updates, step.location.size(), path);
      if (divergenceIndex == path.size()) {
        step.node = extension;
        step.children = new ArrayList<>(List.of(extension.getChild()));
        step.waiting.incrementAndGet();
        route(
            new NodeStep<>(
                extension.getChild(),
                TrieBytes.concat(step.location, path),
                step.updates,
                step,
                0));
        childDone(step);
      } else if (step.updates.size() > 1) {
        route(step, trie.expandExtension(extension, path, divergenceIndex));
      } else {
        finish(step, trie.applyUpdates(extension, step.location, step.updates));
      }
    }

    /** Builds the step here once its last child is done. */
    private void childDone(final NodeStep<V> step) {
      if (step.waiting.decrementAndGet() == 0) {
        build(step);
      }
    }

    private void build(final NodeStep<V> step) {
      final Node<V> rebuilt =
          step.node instanceof ExtensionNode<V> extension
              ? extension.replaceChild(step.children.getFirst())
              : ((BranchNode<V>) step.node).replaceAllChildren(step.children, true);
      finish(step, rebuilt);
    }

    /** Queues the changed nodes of a step's result that are not hashed yet. */
    private void finish(final NodeStep<V> step, final Node<V> result) {
      step.result = result;
      if (shouldVisit(result)) {
        find(result, step.location, null, step);
      } else {
        stepDone(step);
      }
    }

    private void stepDone(final NodeStep<V> step) {
      doneSubtrees.add(step.result);
      if (step.parent == null) {
        newRoot = step.result;
      } else {
        step.parent.children.set(step.childIndex, step.result);
        childDone(step.parent);
      }
    }

    private void find(
        final Node<V> node, final Bytes location, final HashJob<V> parent, final NodeStep<V> step) {
      final HashJob<V> job = new HashJob<>(node, location, parent, step);
      if (node instanceof BranchNode<V> branch) {
        for (int i = 0; i < branch.maxChild(); i++) {
          final Node<V> child = branch.child((byte) i);
          if (shouldVisit(child)) {
            job.waiting++;
            find(child, TrieBytes.append(location, (byte) i), job, null);
          }
        }
      } else if (node instanceof ExtensionNode<V> extension && shouldVisit(extension.getChild())) {
        job.waiting++;
        find(extension.getChild(), TrieBytes.concat(location, extension.getPath()), job, null);
      }
      childHashed(job);
    }

    private void childHashed(final HashJob<V> job) {
      job.waiting--;
      if (job.waiting == 0) {
        readyToHash.add(job);
        if (readyToHash.size() == batchSize) {
          hashReadyNodes();
        }
      }
    }

    private void hashReadyNodes() {
      final List<HashJob<V>> jobs = readyToHash;
      readyToHash = new ArrayList<>(batchSize);
      hash(jobs);
    }

    private void hash(final List<HashJob<V>> jobs) {
      final List<HashJob<V>> unhashedJobs = new ArrayList<>(jobs.size());
      final List<Bytes> encodings = new ArrayList<>(jobs.size());
      for (final HashJob<V> job : jobs) {
        final Bytes encoded = job.node.getEncodedBytes();
        final Optional<Bytes32> cachedHash = cachedHash(job.node);
        // a node under 32 bytes is embedded in its parent instead of referenced by its hash
        if (encoded.size() < 32) {
          hashed(job);
        } else if (cachedHash.isPresent()) {
          store(job, cachedHash.get(), encoded);
          hashed(job);
        } else {
          unhashedJobs.add(job);
          encodings.add(encoded);
        }
      }
      final Bytes32[] hashes = KeccakBatch.keccak256(encodings.toArray(Bytes[]::new));
      for (int i = 0; i < hashes.length; i++) {
        final HashJob<V> job = unhashedJobs.get(i);
        cacheHash(job.node, hashes[i]);
        store(job, hashes[i], encodings.get(i));
        hashed(job);
      }
    }

    private void hashed(final HashJob<V> job) {
      if (job.parent != null) {
        childHashed(job.parent);
      } else {
        stepDone(job.step);
      }
    }
  }

  private final ParallelStoredMerklePatriciaTrie<?, V> trie;
  private final Optional<NodeUpdater> maybeNodeUpdater;
  private final int batchSize;
  private final NodeStep<V> rootStep;
  // results of the steps, hashed with their subtree and never visited again
  private final Set<Node<V>> doneSubtrees = ConcurrentHashMap.newKeySet();
  private volatile Node<V> newRoot;

  TriePipeline(
      final ParallelStoredMerklePatriciaTrie<?, V> trie,
      final Node<V> root,
      final List<UpdateEntry<V>> updates,
      final Optional<NodeUpdater> maybeNodeUpdater,
      final int batchSize) {
    this.trie = trie;
    this.maybeNodeUpdater = maybeNodeUpdater;
    this.batchSize = batchSize;
    this.rootStep = new NodeStep<>(root, Bytes.EMPTY, updates, null, -1);
  }

  @Override
  public void compute() {
    addToPendingCount(1);
    new StepTask(this, rootStep).fork();
    tryComplete();
  }

  @Override
  public Node<V> getRawResult() {
    return newRoot;
  }

  private boolean shouldVisit(final Node<V> node) {
    if (!node.isDirty() || doneSubtrees.contains(node)) {
      return false;
    }
    // a node hashed by an earlier call is stored again only when committing
    return maybeNodeUpdater.isPresent() || cachedHash(node).isEmpty();
  }

  private void store(final HashJob<V> job, final Bytes32 hash, final Bytes encoded) {
    maybeNodeUpdater.ifPresent(updater -> updater.store(job.location, hash, encoded));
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
        // only branches, extensions and leaves are changed
      }
    }
  }
}
