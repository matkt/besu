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
package org.hyperledger.besu.crypto;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;

class KeccakBatchTest {

  // around the 136-byte keccak block, up to the 4 blocks of a full trie branch node
  private static final int[] SIZES = {
    0, 1, 7, 8, 9, 31, 32, 33, 64, 83, 112, 127, 128, 134, 135, 136, 137, 143, 144, 271, 272, 273,
    532
  };

  @Test
  void vectorKeccakHashesLikeKeccak256() {
    final Random random = new Random(1);
    // one instance for every batch: what a batch leaves in the lanes must not reach the next one
    final VectorKeccak vectorKeccak = new VectorKeccak();
    for (int count = 1; count <= 3 * VectorKeccak.LANES + 1; count++) {
      final List<byte[]> inputs = new ArrayList<>();
      for (int i = 0; i < count; i++) {
        inputs.add(randomBytes(random, SIZES[random.nextInt(SIZES.length)]));
      }
      assertVectorKeccakHashes(vectorKeccak, inputs);
    }
  }

  @Test
  void vectorKeccakHashesEverySizeInOneBatch() {
    final Random random = new Random(2);
    final List<byte[]> inputs = new ArrayList<>();
    for (final int size : SIZES) {
      for (int copy = 0; copy < VectorKeccak.LANES + 1; copy++) {
        inputs.add(randomBytes(random, size));
      }
    }
    Collections.shuffle(inputs, random);
    assertVectorKeccakHashes(new VectorKeccak(), inputs);
  }

  @Test
  void keccak256HashesEachInputInOrder() {
    final Random random = new Random(3);
    for (int count = 0; count <= 20; count++) {
      final Bytes[] inputs = new Bytes[count];
      for (int i = 0; i < count; i++) {
        inputs[i] = Bytes.wrap(randomBytes(random, SIZES[random.nextInt(SIZES.length)]));
      }
      final Bytes32[] hashes = KeccakBatch.keccak256(inputs);
      assertThat(hashes).hasSize(count);
      for (int i = 0; i < count; i++) {
        assertThat(hashes[i]).isEqualTo(Hash.keccak256(inputs[i]));
      }
    }
  }

  @Test
  void batchesFullGroupsAndALastGroupAtLeastHalfFull() {
    assertThat(KeccakBatch.batchedCount(20, 0)).isZero();
    assertThat(KeccakBatch.batchedCount(3, 8)).isZero();
    assertThat(KeccakBatch.batchedCount(4, 8)).isEqualTo(4);
    assertThat(KeccakBatch.batchedCount(19, 8)).isEqualTo(16);
    assertThat(KeccakBatch.batchedCount(20, 8)).isEqualTo(20);
    assertThat(KeccakBatch.batchedCount(5, 4)).isEqualTo(4);
    assertThat(KeccakBatch.batchedCount(6, 4)).isEqualTo(6);
  }

  private static void assertVectorKeccakHashes(
      final VectorKeccak vectorKeccak, final List<byte[]> inputs) {
    final byte[][] in = inputs.toArray(byte[][]::new);
    final byte[][] out = new byte[in.length][Bytes32.SIZE];
    vectorKeccak.hash(in, out, in.length);
    for (int i = 0; i < in.length; i++) {
      assertThat(Bytes.wrap(out[i]))
          .as("input %d of %d bytes", i, in[i].length)
          .isEqualTo(Hash.keccak256(Bytes.wrap(in[i])));
    }
  }

  private static byte[] randomBytes(final Random random, final int size) {
    final byte[] bytes = new byte[size];
    random.nextBytes(bytes);
    return bytes;
  }
}
