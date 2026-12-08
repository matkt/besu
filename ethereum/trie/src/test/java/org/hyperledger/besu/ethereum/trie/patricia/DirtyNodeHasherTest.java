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

import static org.assertj.core.api.Assertions.assertThat;

import org.hyperledger.besu.crypto.Hash;
import org.hyperledger.besu.ethereum.trie.Node;
import org.hyperledger.besu.ethereum.trie.NullNode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;

class DirtyNodeHasherTest {

  private final DefaultNodeFactory<Bytes> nodeFactory =
      new DefaultNodeFactory<>(Function.identity());

  @Test
  void shouldNotHashAgainANodeHashedByAnEarlierCall() {
    final Node<Bytes> kept = dirtyLeaf(0x01);
    new DirtyNodeHasher<Bytes>(Optional.empty()).hash(dirtyBranch(kept, dirtyLeaf(0x02)));
    final Bytes32 keptHash = kept.getHash();

    final Node<Bytes> updatedRoot = dirtyBranch(kept, dirtyLeaf(0x03));
    new DirtyNodeHasher<Bytes>(Optional.empty()).hash(updatedRoot);

    // the same instance: the second call did not hash it again
    assertThat(kept.getHash()).isSameAs(keptHash);
    assertThat(updatedRoot.getHash()).isEqualTo(Hash.keccak256(updatedRoot.getEncodedBytes()));
  }

  @Test
  void shouldStoreANodeHashedByAnEarlierCallWithoutHashingItAgain() {
    final Node<Bytes> kept = dirtyLeaf(0x01);
    new DirtyNodeHasher<Bytes>(Optional.empty()).hash(dirtyBranch(kept, dirtyLeaf(0x02)));
    final Bytes32 keptHash = kept.getHash();

    final Map<Bytes, Bytes32> storedHashes = new HashMap<>();
    new DirtyNodeHasher<Bytes>(
            Optional.of((location, hash, value) -> storedHashes.put(location, hash)))
        .hash(dirtyBranch(kept, dirtyLeaf(0x03)));

    assertThat(storedHashes).containsEntry(Bytes.of(0x00), keptHash).hasSize(3);
    assertThat(kept.getHash()).isSameAs(keptHash);
  }

  private Node<Bytes> dirtyLeaf(final int value) {
    // large enough to be stored by hash instead of embedded in its parent
    final Node<Bytes> leaf =
        nodeFactory.createLeaf(Bytes.of(0x05, 0x10), Bytes.repeat((byte) value, 40));
    leaf.markDirty();
    return leaf;
  }

  private Node<Bytes> dirtyBranch(final Node<Bytes> first, final Node<Bytes> second) {
    final List<Node<Bytes>> children =
        new ArrayList<>(
            Collections.nCopies(DefaultNodeFactory.NB_CHILD, NullNode.<Bytes>instance()));
    children.set(0, first);
    children.set(1, second);
    final Node<Bytes> branch = nodeFactory.createBranch(children, Optional.empty());
    branch.markDirty();
    return branch;
  }
}
