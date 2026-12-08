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

import static jdk.incubator.vector.VectorOperators.AND_NOT;
import static jdk.incubator.vector.VectorOperators.ROL;
import static jdk.incubator.vector.VectorOperators.XOR;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;

import jdk.incubator.vector.LongVector;
import jdk.incubator.vector.VectorSpecies;

/**
 * Keccak-256 of several inputs at once, one input per lane of the SIMD registers: lane {@code k} of
 * register {@code i} holds word {@code i} of the state of input {@code k}.
 *
 * <p>Needs the {@code jdk.incubator.vector} module. Not thread safe.
 */
final class VectorKeccak {
  private static final VectorSpecies<Long> SPECIES = LongVector.SPECIES_PREFERRED;

  /** Inputs hashed by one permutation. */
  static final int LANES = SPECIES.length();

  private static final int RATE = 136;
  private static final int RATE_WORDS = RATE / 8;
  private static final int STATE_WORDS = 25;
  private static final long FINAL_PAD_BIT = 0x80L << 56;
  private static final VarHandle LITTLE_ENDIAN_LONG =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
  private static final byte[][] NO_INPUTS = new byte[0][];
  private static final long[] ROUND_CONSTANTS = {
    0x0000000000000001L, 0x0000000000008082L, 0x800000000000808AL, 0x8000000080008000L,
    0x000000000000808BL, 0x0000000080000001L, 0x8000000080008081L, 0x8000000000008009L,
    0x000000000000008AL, 0x0000000000000088L, 0x0000000080008009L, 0x000000008000000AL,
    0x000000008000808BL, 0x800000000000008BL, 0x8000000000008089L, 0x8000000000008003L,
    0x8000000000008002L, 0x8000000000000080L, 0x000000000000800AL, 0x800000008000000AL,
    0x8000000080008081L, 0x8000000000008080L, 0x0000000080000001L, 0x8000000080008008L
  };

  /** Up to {@link #LANES} inputs of more than one block, absorbed block by block. */
  private static final class Group {
    final long[] state = new long[STATE_WORDS * LANES];
    final int[] input = new int[LANES];
    final int[] lastBlock = new int[LANES];
    int size;
    int block;
    int maxLastBlock;
    boolean active;
  }

  private final Group group0 = new Group();
  private final Group group1 = new Group();
  private final long[] block0 = new long[STATE_WORDS * LANES];
  private final long[] block1 = new long[STATE_WORDS * LANES];
  private final long[] digests = new long[STATE_WORDS * LANES];
  private byte[][] in = NO_INPUTS;
  private byte[][] out = NO_INPUTS;
  // (index of the last block << 32 | input index), sorted
  private long[] order = new long[0];
  private int count;
  private int next;

  /**
   * Writes the Keccak-256 hash of {@code in[i]} into {@code out[i]}, for {@code i < count}.
   *
   * @param in the inputs
   * @param out arrays of 32 bytes that receive the hashes
   * @param count the number of inputs to hash
   */
  void hash(final byte[][] in, final byte[][] out, final int count) {
    this.in = in;
    this.out = out;
    this.count = count;
    if (order.length < count) {
      order = new long[count];
    }
    for (int i = 0; i < count; i++) {
      order[i] = ((long) (in[i].length / RATE) << 32) | i;
    }
    // inputs of a group then end on the same block, and single-block inputs come first
    Arrays.sort(order, 0, count);
    int singleBlockInputs = 0;
    while (singleBlockInputs < count && order[singleBlockInputs] >>> 32 == 0) {
      singleBlockInputs++;
    }
    hashSingleBlocks(singleBlockInputs);
    next = singleBlockInputs;
    // two groups in flight, so a permutation never loads the words just absorbed
    load(group0);
    load(group1);
    while (group0.active || group1.active) {
      step(group0);
      step(group1);
    }
    this.in = NO_INPUTS;
    this.out = NO_INPUTS;
  }

  private void hashSingleBlocks(final int inputs) {
    final int groups = (inputs + LANES - 1) / LANES;
    if (groups > 0) {
      fillBlock(block0, 0, inputs);
    }
    for (int g = 0; g < groups; g++) {
      final long[] current = (g & 1) == 0 ? block0 : block1;
      // filled one permutation ahead, so a permutation never loads the words just written
      if (g + 1 < groups) {
        fillBlock((g & 1) == 0 ? block1 : block0, (g + 1) * LANES, inputs);
      }
      permute(current, digests, true);
      final int start = g * LANES;
      final int lanes = Math.min(LANES, inputs - start);
      for (int k = 0; k < lanes; k++) {
        squeeze(digests, k, out[(int) order[start + k]]);
      }
    }
  }

  /** Writes the padded block of the single-block inputs from {@code start}, but its final bit. */
  private void fillBlock(final long[] block, final int start, final int inputs) {
    final int lanes = Math.min(LANES, inputs - start);
    int minFullWords = RATE_WORDS;
    for (int k = 0; k < lanes; k++) {
      minFullWords = Math.min(minFullWords, in[(int) order[start + k]].length >>> 3);
    }
    final LongVector zero = LongVector.zero(SPECIES);
    for (int i = minFullWords; i < RATE_WORDS; i++) {
      zero.intoArray(block, i * LANES);
    }
    for (int k = 0; k < lanes; k++) {
      final byte[] message = in[(int) order[start + k]];
      final int fullWords = message.length >>> 3;
      for (int i = 0; i < fullWords; i++) {
        block[i * LANES + k] = (long) LITTLE_ENDIAN_LONG.get(message, 8 * i);
      }
      block[fullWords * LANES + k] = lastWord(message, 8 * fullWords);
    }
  }

  private void load(final Group group) {
    if (next >= count) {
      group.active = false;
      return;
    }
    group.size = Math.min(LANES, count - next);
    group.maxLastBlock = 0;
    for (int k = 0; k < group.size; k++) {
      final long entry = order[next + k];
      group.input[k] = (int) entry;
      group.lastBlock[k] = (int) (entry >>> 32);
      group.maxLastBlock = Math.max(group.maxLastBlock, group.lastBlock[k]);
    }
    next += group.size;
    group.block = 0;
    group.active = true;
    final LongVector zero = LongVector.zero(SPECIES);
    for (int i = RATE_WORDS; i < STATE_WORDS; i++) {
      zero.intoArray(group.state, i * LANES);
    }
    absorb(group, true);
  }

  private void step(final Group group) {
    if (!group.active) {
      return;
    }
    permute(group.state, group.state, false);
    for (int k = 0; k < group.size; k++) {
      if (group.lastBlock[k] == group.block) {
        squeeze(group.state, k, out[group.input[k]]);
      }
    }
    group.block++;
    if (group.block <= group.maxLastBlock) {
      absorb(group, false);
    } else {
      load(group);
    }
  }

  /** Absorbs the current block of each input of the group that still has one. */
  private void absorb(final Group group, final boolean first) {
    final int offset = group.block * RATE;
    for (int k = 0; k < group.size; k++) {
      if (group.block <= group.lastBlock[k]) {
        absorbBlock(group.state, k, in[group.input[k]], offset, first);
      }
    }
  }

  /** XORs a block into lane {@code k}, or writes it for the first block; pads the last block. */
  private static void absorbBlock(
      final long[] state,
      final int k,
      final byte[] message,
      final int offset,
      final boolean first) {
    final int remaining = message.length - offset;
    if (remaining >= RATE) {
      if (first) {
        for (int i = 0; i < RATE_WORDS; i++) {
          state[i * LANES + k] = (long) LITTLE_ENDIAN_LONG.get(message, offset + 8 * i);
        }
      } else {
        for (int i = 0; i < RATE_WORDS; i++) {
          state[i * LANES + k] ^= (long) LITTLE_ENDIAN_LONG.get(message, offset + 8 * i);
        }
      }
      return;
    }
    final int fullWords = remaining >>> 3;
    final long last = lastWord(message, offset + 8 * fullWords);
    if (first) {
      for (int i = 0; i < fullWords; i++) {
        state[i * LANES + k] = (long) LITTLE_ENDIAN_LONG.get(message, offset + 8 * i);
      }
      state[fullWords * LANES + k] = last;
      for (int i = fullWords + 1; i < RATE_WORDS; i++) {
        state[i * LANES + k] = 0;
      }
    } else {
      for (int i = 0; i < fullWords; i++) {
        state[i * LANES + k] ^= (long) LITTLE_ENDIAN_LONG.get(message, offset + 8 * i);
      }
      state[fullWords * LANES + k] ^= last;
    }
    state[(RATE_WORDS - 1) * LANES + k] ^= FINAL_PAD_BIT;
  }

  /** The bytes of {@code message} from {@code offset} to its end, then the padding byte 0x01. */
  private static long lastWord(final byte[] message, final int offset) {
    final int tail = message.length - offset;
    long word = 0x01L << (8 * tail);
    for (int b = 0; b < tail; b++) {
      word |= (message[offset + b] & 0xFFL) << (8 * b);
    }
    return word;
  }

  private static void squeeze(final long[] state, final int k, final byte[] digest) {
    for (int i = 0; i < 4; i++) {
      LITTLE_ENDIAN_LONG.set(digest, 8 * i, state[i * LANES + k]);
    }
  }

  /**
   * keccak-f[1600] on {@link #LANES} interleaved states, from {@code in} to {@code out} (which may
   * be the same array). With {@code finalPadBit}, first sets the last padding bit of each state.
   */
  private static void permute(final long[] in, final long[] out, final boolean finalPadBit) {
    LongVector a0 = LongVector.fromArray(SPECIES, in, 0 * LANES);
    LongVector a1 = LongVector.fromArray(SPECIES, in, 1 * LANES);
    LongVector a2 = LongVector.fromArray(SPECIES, in, 2 * LANES);
    LongVector a3 = LongVector.fromArray(SPECIES, in, 3 * LANES);
    LongVector a4 = LongVector.fromArray(SPECIES, in, 4 * LANES);
    LongVector a5 = LongVector.fromArray(SPECIES, in, 5 * LANES);
    LongVector a6 = LongVector.fromArray(SPECIES, in, 6 * LANES);
    LongVector a7 = LongVector.fromArray(SPECIES, in, 7 * LANES);
    LongVector a8 = LongVector.fromArray(SPECIES, in, 8 * LANES);
    LongVector a9 = LongVector.fromArray(SPECIES, in, 9 * LANES);
    LongVector a10 = LongVector.fromArray(SPECIES, in, 10 * LANES);
    LongVector a11 = LongVector.fromArray(SPECIES, in, 11 * LANES);
    LongVector a12 = LongVector.fromArray(SPECIES, in, 12 * LANES);
    LongVector a13 = LongVector.fromArray(SPECIES, in, 13 * LANES);
    LongVector a14 = LongVector.fromArray(SPECIES, in, 14 * LANES);
    LongVector a15 = LongVector.fromArray(SPECIES, in, 15 * LANES);
    LongVector a16 = LongVector.fromArray(SPECIES, in, 16 * LANES);
    LongVector a17 = LongVector.fromArray(SPECIES, in, 17 * LANES);
    LongVector a18 = LongVector.fromArray(SPECIES, in, 18 * LANES);
    LongVector a19 = LongVector.fromArray(SPECIES, in, 19 * LANES);
    LongVector a20 = LongVector.fromArray(SPECIES, in, 20 * LANES);
    LongVector a21 = LongVector.fromArray(SPECIES, in, 21 * LANES);
    LongVector a22 = LongVector.fromArray(SPECIES, in, 22 * LANES);
    LongVector a23 = LongVector.fromArray(SPECIES, in, 23 * LANES);
    LongVector a24 = LongVector.fromArray(SPECIES, in, 24 * LANES);
    if (finalPadBit) {
      a16 = a16.lanewise(XOR, FINAL_PAD_BIT);
    }
    for (int round = 0; round < 24; round++) {
      final LongVector c0 =
          a0.lanewise(XOR, a5).lanewise(XOR, a10).lanewise(XOR, a15).lanewise(XOR, a20);
      final LongVector c1 =
          a1.lanewise(XOR, a6).lanewise(XOR, a11).lanewise(XOR, a16).lanewise(XOR, a21);
      final LongVector c2 =
          a2.lanewise(XOR, a7).lanewise(XOR, a12).lanewise(XOR, a17).lanewise(XOR, a22);
      final LongVector c3 =
          a3.lanewise(XOR, a8).lanewise(XOR, a13).lanewise(XOR, a18).lanewise(XOR, a23);
      final LongVector c4 =
          a4.lanewise(XOR, a9).lanewise(XOR, a14).lanewise(XOR, a19).lanewise(XOR, a24);
      final LongVector d0 = c4.lanewise(XOR, c1.lanewise(ROL, 1));
      final LongVector d1 = c0.lanewise(XOR, c2.lanewise(ROL, 1));
      final LongVector d2 = c1.lanewise(XOR, c3.lanewise(ROL, 1));
      final LongVector d3 = c2.lanewise(XOR, c4.lanewise(ROL, 1));
      final LongVector d4 = c3.lanewise(XOR, c0.lanewise(ROL, 1));
      final LongVector b0 = a0.lanewise(XOR, d0);
      final LongVector b16 = a5.lanewise(XOR, d0).lanewise(ROL, 36);
      final LongVector b7 = a10.lanewise(XOR, d0).lanewise(ROL, 3);
      final LongVector b23 = a15.lanewise(XOR, d0).lanewise(ROL, 41);
      final LongVector b14 = a20.lanewise(XOR, d0).lanewise(ROL, 18);
      final LongVector b10 = a1.lanewise(XOR, d1).lanewise(ROL, 1);
      final LongVector b1 = a6.lanewise(XOR, d1).lanewise(ROL, 44);
      final LongVector b17 = a11.lanewise(XOR, d1).lanewise(ROL, 10);
      final LongVector b8 = a16.lanewise(XOR, d1).lanewise(ROL, 45);
      final LongVector b24 = a21.lanewise(XOR, d1).lanewise(ROL, 2);
      final LongVector b20 = a2.lanewise(XOR, d2).lanewise(ROL, 62);
      final LongVector b11 = a7.lanewise(XOR, d2).lanewise(ROL, 6);
      final LongVector b2 = a12.lanewise(XOR, d2).lanewise(ROL, 43);
      final LongVector b18 = a17.lanewise(XOR, d2).lanewise(ROL, 15);
      final LongVector b9 = a22.lanewise(XOR, d2).lanewise(ROL, 61);
      final LongVector b5 = a3.lanewise(XOR, d3).lanewise(ROL, 28);
      final LongVector b21 = a8.lanewise(XOR, d3).lanewise(ROL, 55);
      final LongVector b12 = a13.lanewise(XOR, d3).lanewise(ROL, 25);
      final LongVector b3 = a18.lanewise(XOR, d3).lanewise(ROL, 21);
      final LongVector b19 = a23.lanewise(XOR, d3).lanewise(ROL, 56);
      final LongVector b15 = a4.lanewise(XOR, d4).lanewise(ROL, 27);
      final LongVector b6 = a9.lanewise(XOR, d4).lanewise(ROL, 20);
      final LongVector b22 = a14.lanewise(XOR, d4).lanewise(ROL, 39);
      final LongVector b13 = a19.lanewise(XOR, d4).lanewise(ROL, 8);
      final LongVector b4 = a24.lanewise(XOR, d4).lanewise(ROL, 14);
      a0 = b0.lanewise(XOR, b2.lanewise(AND_NOT, b1)).lanewise(XOR, ROUND_CONSTANTS[round]);
      a1 = b1.lanewise(XOR, b3.lanewise(AND_NOT, b2));
      a2 = b2.lanewise(XOR, b4.lanewise(AND_NOT, b3));
      a3 = b3.lanewise(XOR, b0.lanewise(AND_NOT, b4));
      a4 = b4.lanewise(XOR, b1.lanewise(AND_NOT, b0));
      a5 = b5.lanewise(XOR, b7.lanewise(AND_NOT, b6));
      a6 = b6.lanewise(XOR, b8.lanewise(AND_NOT, b7));
      a7 = b7.lanewise(XOR, b9.lanewise(AND_NOT, b8));
      a8 = b8.lanewise(XOR, b5.lanewise(AND_NOT, b9));
      a9 = b9.lanewise(XOR, b6.lanewise(AND_NOT, b5));
      a10 = b10.lanewise(XOR, b12.lanewise(AND_NOT, b11));
      a11 = b11.lanewise(XOR, b13.lanewise(AND_NOT, b12));
      a12 = b12.lanewise(XOR, b14.lanewise(AND_NOT, b13));
      a13 = b13.lanewise(XOR, b10.lanewise(AND_NOT, b14));
      a14 = b14.lanewise(XOR, b11.lanewise(AND_NOT, b10));
      a15 = b15.lanewise(XOR, b17.lanewise(AND_NOT, b16));
      a16 = b16.lanewise(XOR, b18.lanewise(AND_NOT, b17));
      a17 = b17.lanewise(XOR, b19.lanewise(AND_NOT, b18));
      a18 = b18.lanewise(XOR, b15.lanewise(AND_NOT, b19));
      a19 = b19.lanewise(XOR, b16.lanewise(AND_NOT, b15));
      a20 = b20.lanewise(XOR, b22.lanewise(AND_NOT, b21));
      a21 = b21.lanewise(XOR, b23.lanewise(AND_NOT, b22));
      a22 = b22.lanewise(XOR, b24.lanewise(AND_NOT, b23));
      a23 = b23.lanewise(XOR, b20.lanewise(AND_NOT, b24));
      a24 = b24.lanewise(XOR, b21.lanewise(AND_NOT, b20));
    }
    a0.intoArray(out, 0 * LANES);
    a1.intoArray(out, 1 * LANES);
    a2.intoArray(out, 2 * LANES);
    a3.intoArray(out, 3 * LANES);
    a4.intoArray(out, 4 * LANES);
    a5.intoArray(out, 5 * LANES);
    a6.intoArray(out, 6 * LANES);
    a7.intoArray(out, 7 * LANES);
    a8.intoArray(out, 8 * LANES);
    a9.intoArray(out, 9 * LANES);
    a10.intoArray(out, 10 * LANES);
    a11.intoArray(out, 11 * LANES);
    a12.intoArray(out, 12 * LANES);
    a13.intoArray(out, 13 * LANES);
    a14.intoArray(out, 14 * LANES);
    a15.intoArray(out, 15 * LANES);
    a16.intoArray(out, 16 * LANES);
    a17.intoArray(out, 17 * LANES);
    a18.intoArray(out, 18 * LANES);
    a19.intoArray(out, 19 * LANES);
    a20.intoArray(out, 20 * LANES);
    a21.intoArray(out, 21 * LANES);
    a22.intoArray(out, 22 * LANES);
    a23.intoArray(out, 23 * LANES);
    a24.intoArray(out, 24 * LANES);
  }
}
