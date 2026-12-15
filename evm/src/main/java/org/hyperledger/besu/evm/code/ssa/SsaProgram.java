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
package org.hyperledger.besu.evm.code.ssa;

import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Immutable stack SSA for the statically reachable portion of EVM bytecode. Only stack data
 * dependencies are represented. Instructions remain ordered: gas, memory, storage and other effects
 * are not SSA values and must not be reordered based on this graph.
 *
 * @param blocks basic blocks indexed by start PC, with entry at zero for nonempty code
 */
@SuppressWarnings("MethodInputParametersMustBeFinal") // Compact record constructors.
public record SsaProgram(Map<Integer, Block> blocks) {
  /** Freeze the control-flow graph. */
  public SsaProgram {
    blocks = Map.copyOf(blocks);
  }

  /**
   * A single definition, referenced directly by its users, including across loop back edges.
   *
   * @param id unique within this program
   * @param literal unsigned immediate for PUSH0 through PUSH32, empty for other definitions
   */
  public record Value(int id, Optional<BigInteger> literal) {}

  /**
   * Stack slot at a block entrance. Single-predecessor phis are retained.
   *
   * @param output the name defined at entry
   * @param incoming value supplied by each predecessor, keyed by its start PC
   */
  public record Phi(Value output, Map<Integer, Value> incoming) {
    /** Freeze the incoming edges. */
    public Phi {
      incoming = Map.copyOf(incoming);
    }
  }

  /**
   * One source instruction, including stack shuffles which alias existing values.
   *
   * @param pc original byte offset
   * @param opcode unsigned opcode byte
   * @param name mnemonic from the selected fork
   * @param inputs operands in pop order, or the values referenced by a shuffle
   * @param output new definition, absent for shuffles and operations without a result
   */
  public record Instruction(
      int pc, int opcode, String name, List<Value> inputs, Optional<Value> output) {
    /** Freeze the operands. */
    public Instruction {
      inputs = List.copyOf(inputs);
    }
  }

  /** Possible transfer after the last instruction of a block. Halts have no successors. */
  public sealed interface Edge permits Jump, FallThrough, Exit {}

  /**
   * Taken edge to a validated JUMPDEST.
   *
   * @param pc destination byte offset
   */
  public record Jump(int pc) implements Edge {}

  /**
   * Sequential edge, including the false branch of JUMPI.
   *
   * @param pc next block's byte offset
   */
  public record FallThrough(int pc) implements Edge {}

  /** Transfers with no known in-program successor. */
  public enum Exit implements Edge {
    /** Execution falls off the end of the code (implicit STOP). */
    END_OF_CODE,
    /** The target is not a local literal. Analysis stops on this edge. */
    DYNAMIC_JUMP,
    /** The literal does not point to a valid JUMPDEST. */
    INVALID_JUMP
  }

  /**
   * A straight-line sequence with a single entry.
   *
   * @param phis entry definitions in stack order, bottom first
   * @param instructions ordered original instructions
   * @param exitStack live stack after the last instruction, bottom first
   * @param successors possible outgoing transfers
   */
  public record Block(
      List<Phi> phis,
      List<Instruction> instructions,
      List<Value> exitStack,
      List<Edge> successors) {
    /** Freeze all block contents. */
    public Block {
      phis = List.copyOf(phis);
      instructions = List.copyOf(instructions);
      exitStack = List.copyOf(exitStack);
      successors = List.copyOf(successors);
    }
  }
}
