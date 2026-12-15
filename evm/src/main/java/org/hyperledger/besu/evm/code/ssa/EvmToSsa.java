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

import static org.hyperledger.besu.evm.operation.PushOperation.PUSH_BASE;
import static org.hyperledger.besu.evm.operation.PushOperation.PUSH_MAX;

import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.Block;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.Edge;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.Exit;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.FallThrough;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.Instruction;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.Jump;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.Phi;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.Value;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.operation.DupNOperation;
import org.hyperledger.besu.evm.operation.Eip8024Decoder;
import org.hyperledger.besu.evm.operation.ExchangeOperation;
import org.hyperledger.besu.evm.operation.InvalidOperation;
import org.hyperledger.besu.evm.operation.JumpDestOperation;
import org.hyperledger.besu.evm.operation.Operation;
import org.hyperledger.besu.evm.operation.SwapNOperation;
import org.hyperledger.besu.evm.v2.operation.InvalidOperationV2;

import java.math.BigInteger;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Opt-in static analysis of stack dependencies, independent of the execution loop. */
public final class EvmToSsa {
  private static final int JUMP = 0x56;
  private static final int JUMPI = 0x57;
  // Bound expansion for code that carries deep stacks through many short blocks.
  private static final int MAX_PHIS = 65_536;

  private final Code code;
  private final byte[] bytecode;
  private final Operation[] operations;
  private final int stackLimit;
  private final Map<Integer, BlockBuilder> blocks = new HashMap<>();
  private final ArrayDeque<BlockBuilder> pending = new ArrayDeque<>();
  private int nextId;
  private int phiCount;

  private EvmToSsa(final Code code, final EVM evm) {
    this.code = code;
    bytecode = code.getBytes().toArrayUnsafe();
    operations = evm.getOperationsUnsafe();
    stackLimit =
        Objects.requireNonNullElse(
            evm.getEvmConfiguration().evmStackSize(), MessageFrame.DEFAULT_MAX_STACK_SIZE);
  }

  /**
   * Lift a program starting at PC zero with an empty stack. Both JUMPI paths are considered unless
   * the condition is a literal. Unresolved jump edges are explicit, not assumed to halt.
   *
   * @param code bytecode to inspect
   * @param evm selects the fork's operation table and stack limit
   * @return immutable stack dependencies and control flow
   * @throws IllegalArgumentException for inconsistent stack heights, stack faults, malformed
   *     extended shuffles or graphs exceeding the phi budget
   */
  public static SsaProgram convert(final Code code, final EVM evm) {
    return new EvmToSsa(code, evm).build();
  }

  // A compiled region never crosses a branch. Its entry definitions are actual runtime stack
  // parameters, even when reached via a dynamic jump that whole-program analysis cannot resolve.
  static Block region(
      final Code code, final EVM evm, final int start, final int end, final int inputs) {
    final EvmToSsa converter = new EvmToSsa(code, evm);
    final BlockBuilder block = converter.new BlockBuilder(start, inputs);
    while (block.pc < end) {
      final int opcode = Byte.toUnsignedInt(converter.bytecode[block.pc]);
      block.pc += block.translateInstruction(converter.operations[opcode]);
    }
    return block.freeze();
  }

  private SsaProgram build() {
    if (code.getSize() > 0) {
      discover(0, 0);
    }
    while (!pending.isEmpty()) {
      pending.removeFirst().translate();
    }
    final Map<Integer, Block> result = new HashMap<>();
    blocks.forEach((pc, block) -> result.put(pc, block.freeze()));
    return new SsaProgram(result);
  }

  private BlockBuilder discover(final int pc, final int height) {
    final BlockBuilder existing = blocks.get(pc);
    if (existing != null) {
      if (existing.entry.size() != height) {
        throw error(pc, "inconsistent incoming stack heights");
      }
      return existing;
    }
    if (height > MAX_PHIS - phiCount) {
      throw error(pc, "phi budget exceeded");
    }
    phiCount += height;
    final BlockBuilder block = new BlockBuilder(pc, height);
    blocks.put(pc, block);
    pending.addLast(block);
    return block;
  }

  private static IllegalArgumentException error(final int pc, final String reason) {
    return new IllegalArgumentException("Cannot lift PC " + pc + ": " + reason);
  }

  private final class BlockBuilder {
    private final int start;
    private final List<Value> entry = new ArrayList<>();
    private final Map<Integer, List<Value>> incoming = new HashMap<>();
    private final List<Value> stack;
    private final List<Instruction> instructions = new ArrayList<>();
    private final List<Edge> successors = new ArrayList<>(2);
    private int pc;

    private BlockBuilder(final int start, final int height) {
      this.start = start;
      pc = start;
      // Assign names before following successors. Back edges only add operands, never rename uses.
      for (int slot = 0; slot < height; slot++) {
        entry.add(new Value(nextId++, Optional.empty()));
      }
      stack = new ArrayList<>(entry);
    }

    private Block freeze() {
      final List<Phi> phis = new ArrayList<>(entry.size());
      for (int slot = 0; slot < entry.size(); slot++) {
        final Map<Integer, Value> arguments = new HashMap<>();
        for (final var predecessor : incoming.entrySet()) {
          arguments.put(predecessor.getKey(), predecessor.getValue().get(slot));
        }
        phis.add(new Phi(entry.get(slot), arguments));
      }
      return new Block(phis, instructions, stack, successors);
    }

    private void translate() {
      while (pc < code.getSize()) {
        final int opcode = Byte.toUnsignedInt(bytecode[pc]);
        if (pc != start && opcode == JumpDestOperation.OPCODE) {
          fallThrough();
          return;
        }
        final Operation operation = operations[opcode];
        if (operation == null
            || operation instanceof InvalidOperation
            || operation instanceof InvalidOperationV2) {
          instructions.add(new Instruction(pc, opcode, "INVALID", List.of(), Optional.empty()));
          return;
        }
        final int width = translateInstruction(operation);
        if (stack.size() > stackLimit) {
          throw error(pc, "stack overflow");
        }
        pc += width;
        switch (opcode) {
          case JUMP, JUMPI -> {
            branch(instructions.getLast().inputs());
            return;
          }
          case 0x00, 0xf3, 0xfd, 0xff -> {
            // STOP, RETURN, REVERT, SELFDESTRUCT
            return;
          }
          default -> {
            // Continue to the next opcode.
          }
        }
      }
      successors.add(Exit.END_OF_CODE);
    }

    private int translateInstruction(final Operation op) {
      final int opcode = op.getOpcode();
      if (opcode >= PUSH_BASE && opcode <= PUSH_MAX) {
        final int size = opcode - PUSH_BASE;
        final int available = Math.min(size, code.getSize() - pc - 1);
        final byte[] bytes = new byte[size];
        // A truncated PUSH reads zero bytes beyond the end, on the right.
        System.arraycopy(bytecode, pc + 1, bytes, 0, available);
        final Value value = new Value(nextId++, Optional.of(new BigInteger(1, bytes)));
        emit(op, List.of(), Optional.of(value));
        return size + 1;
      }
      if (opcode >= 0x80 && opcode <= 0x8f) {
        duplicate(op, opcode - 0x80);
      } else if (opcode >= 0x90 && opcode <= 0x9f) {
        swap(op, 0, opcode - 0x8f);
      } else if (opcode == DupNOperation.OPCODE
          || opcode == SwapNOperation.OPCODE
          || opcode == ExchangeOperation.OPCODE) {
        extendedShuffle(op);
        return 2;
      } else {
        // JumpOperation advertises two inputs but only pops the destination (unlike JUMPI).
        final int count = opcode == JUMP ? 1 : op.getStackItemsConsumed();
        if (count < 0 || op.getStackItemsProduced() < 0 || op.getStackItemsProduced() > 1) {
          throw error(pc, "unsupported stack effect for " + op.getName());
        }
        if (count > stack.size()) {
          throw error(pc, "stack underflow");
        }
        final List<Value> inputs = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
          inputs.add(stack.removeLast());
        }
        emit(
            op,
            inputs,
            op.getStackItemsProduced() == 0
                ? Optional.empty()
                : Optional.of(new Value(nextId++, Optional.empty())));
      }
      return 1;
    }

    private void emit(final Operation op, final List<Value> inputs, final Optional<Value> output) {
      instructions.add(new Instruction(pc, op.getOpcode(), op.getName(), inputs, output));
      output.ifPresent(stack::add);
    }

    private void extendedShuffle(final Operation op) {
      final int immediate = pc + 1 < code.getSize() ? Byte.toUnsignedInt(bytecode[pc + 1]) : 0;
      if (op.getOpcode() == ExchangeOperation.OPCODE) {
        final int[] pair = Eip8024Decoder.decodePair(immediate);
        if (pair == null) {
          throw error(pc, "invalid EXCHANGE immediate");
        }
        swap(op, pair[0], pair[1]);
      } else {
        final int depth = Eip8024Decoder.decodeSingle(immediate);
        if (depth < 0) {
          throw error(pc, "invalid shuffle immediate");
        }
        if (op.getOpcode() == DupNOperation.OPCODE) {
          duplicate(op, depth - 1);
        } else {
          swap(op, 0, depth);
        }
      }
    }

    private int index(final int depth) {
      if (depth >= stack.size()) {
        throw error(pc, "stack underflow");
      }
      return stack.size() - depth - 1;
    }

    private void duplicate(final Operation op, final int depth) {
      final Value value = stack.get(index(depth));
      emit(op, List.of(value), Optional.empty());
      stack.add(value);
    }

    private void swap(final Operation op, final int first, final int second) {
      final int a = index(first);
      final int b = index(second);
      emit(op, List.of(stack.get(a), stack.get(b)), Optional.empty());
      Collections.swap(stack, a, b);
    }

    private void branch(final List<Value> inputs) {
      final Optional<BigInteger> condition =
          inputs.size() == 2 ? inputs.get(1).literal() : Optional.of(BigInteger.ONE);
      if (condition.isEmpty() || condition.get().signum() != 0) {
        final Optional<BigInteger> target = inputs.getFirst().literal();
        if (target.isEmpty()) {
          successors.add(Exit.DYNAMIC_JUMP);
        } else if (target.get().bitLength() > 31
            || code.isJumpDestInvalid(target.get().intValue())) {
          successors.add(Exit.INVALID_JUMP);
        } else {
          final int destination = target.get().intValue();
          successors.add(new Jump(destination));
          discover(destination, stack.size()).incoming.put(start, stack);
        }
      }
      if (condition.isEmpty() || condition.get().signum() == 0) {
        fallThrough();
      }
    }

    private void fallThrough() {
      if (pc >= code.getSize()) {
        successors.add(Exit.END_OF_CODE);
      } else {
        successors.add(new FallThrough(pc));
        discover(pc, stack.size()).incoming.put(start, stack);
      }
    }
  }
}
