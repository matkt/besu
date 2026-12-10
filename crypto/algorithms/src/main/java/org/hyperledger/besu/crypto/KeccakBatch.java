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

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Keccak-256 of several inputs in one call.
 *
 * <p>When the JVM runs with {@code --add-modules jdk.incubator.vector} on a CPU with at least four
 * 64-bit SIMD lanes, the inputs are hashed several at a time. Otherwise each input is hashed on its
 * own, as {@link Hash#keccak256(Bytes)} does.
 */
public final class KeccakBatch {
  private static final Logger LOG = LoggerFactory.getLogger(KeccakBatch.class);
  private static final String VECTOR_MODULE = "jdk.incubator.vector";
  // two lanes gain too little over hashing one by one
  private static final int MIN_LANES = 4;
  // one input alone hashes as fast without SIMD
  private static final int MIN_GROUP = 2;
  private static final int LANES = vectorLanes();
  // one per thread: building one costs about as much as a hash
  private static final ThreadLocal<VectorKeccak> VECTOR_KECCAK = new ThreadLocal<>();

  private KeccakBatch() {}

  /**
   * Returns the Keccak-256 hash of each input, in the same order.
   *
   * @param inputs the inputs to hash
   * @return the hashes
   */
  public static Bytes32[] keccak256(final Bytes[] inputs) {
    final Bytes32[] hashes = new Bytes32[inputs.length];
    final int batched = batchedCount(inputs.length, LANES);
    if (batched > 0) {
      final byte[][] in = new byte[batched][];
      final byte[][] out = new byte[batched][];
      for (int i = 0; i < batched; i++) {
        in[i] = inputs[i].toArrayUnsafe();
        out[i] = new byte[Bytes32.SIZE];
      }
      vectorKeccak().hash(in, out, batched);
      for (int i = 0; i < batched; i++) {
        hashes[i] = Bytes32.wrap(out[i]);
      }
    }
    for (int i = batched; i < inputs.length; i++) {
      hashes[i] = Hash.keccak256(inputs[i]);
    }
    return hashes;
  }

  /**
   * Returns how many inputs one SIMD pass hashes, or 0 when inputs are hashed one at a time.
   *
   * @return the number of SIMD lanes in use
   */
  public static int lanes() {
    return LANES;
  }

  /**
   * Number of the first inputs to hash with SIMD: the full groups of {@code lanes}, and the last
   * group too when it has at least two inputs.
   */
  static int batchedCount(final int inputs, final int lanes) {
    if (lanes == 0) {
      return 0;
    }
    final int lastGroup = inputs % lanes;
    return lastGroup >= MIN_GROUP ? inputs : inputs - lastGroup;
  }

  private static VectorKeccak vectorKeccak() {
    VectorKeccak keccak = VECTOR_KECCAK.get();
    if (keccak == null) {
      keccak = new VectorKeccak();
      VECTOR_KECCAK.set(keccak);
    }
    return keccak;
  }

  private static int vectorLanes() {
    if (ModuleLayer.boot().findModule(VECTOR_MODULE).isEmpty()) {
      return 0;
    }
    final int lanes = VectorKeccak.LANES;
    if (lanes < MIN_LANES) {
      LOG.info("Keccak-256 hashes one input at a time: {} SIMD lanes are too few", lanes);
      return 0;
    }
    LOG.info("Keccak-256 hashes up to {} inputs at a time with the Vector API", lanes);
    return lanes;
  }
}
