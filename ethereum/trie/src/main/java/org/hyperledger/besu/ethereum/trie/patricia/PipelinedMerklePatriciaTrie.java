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
import org.hyperledger.besu.ethereum.trie.NodeLoader;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ForkJoinPool;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;

/**
 * A trie that applies its pending updates as a {@link TriePipeline}: no thread waits on another,
 * and each task hashes the changed nodes it has ready in SIMD batches.
 *
 * @param <K> the type of keys
 * @param <V> the type of values
 */
public class PipelinedMerklePatriciaTrie<K extends Bytes, V>
    extends ParallelStoredMerklePatriciaTrie<K, V> {

  // the SIMD lanes, or one node at a time without SIMD
  private static final int SIMD_BATCH_SIZE = Math.max(1, KeccakBatch.lanes());

  private final int hashBatchSize;

  /**
   * Creates a trie with an empty root.
   *
   * @param nodeLoader the node loader for retrieving stored nodes
   * @param valueSerializer function to serialize values to bytes
   * @param valueDeserializer function to deserialize bytes to values
   * @param forkJoinPool the pool that runs the steps
   */
  public PipelinedMerklePatriciaTrie(
      final NodeLoader nodeLoader,
      final Function<V, Bytes> valueSerializer,
      final Function<Bytes, V> valueDeserializer,
      final ForkJoinPool forkJoinPool) {
    super(nodeLoader, valueSerializer, valueDeserializer, forkJoinPool);
    this.hashBatchSize = SIMD_BATCH_SIZE;
  }

  /**
   * Creates a trie with a stored root.
   *
   * @param nodeLoader the node loader for retrieving stored nodes
   * @param rootHash the hash of the root node
   * @param valueSerializer function to serialize values to bytes
   * @param valueDeserializer function to deserialize bytes to values
   * @param forkJoinPool the pool that runs the steps
   */
  public PipelinedMerklePatriciaTrie(
      final NodeLoader nodeLoader,
      final Bytes32 rootHash,
      final Function<V, Bytes> valueSerializer,
      final Function<Bytes, V> valueDeserializer,
      final ForkJoinPool forkJoinPool) {
    this(nodeLoader, rootHash, valueSerializer, valueDeserializer, forkJoinPool, SIMD_BATCH_SIZE);
  }

  PipelinedMerklePatriciaTrie(
      final NodeLoader nodeLoader,
      final Bytes32 rootHash,
      final Function<V, Bytes> valueSerializer,
      final Function<Bytes, V> valueDeserializer,
      final ForkJoinPool forkJoinPool,
      final int hashBatchSize) {
    super(nodeLoader, rootHash, valueSerializer, valueDeserializer, forkJoinPool);
    this.hashBatchSize = hashBatchSize;
  }

  @Override
  Node<V> updateRoot(
      final List<UpdateEntry<V>> entries, final Optional<CommitCache> maybeCommitCache) {
    return forkJoinPool.invoke(
        new TriePipeline<>(
            this, root, entries, maybeCommitCache.map(cache -> cache::store), hashBatchSize));
  }
}
