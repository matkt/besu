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

import static java.lang.classfile.ClassFile.ACC_STATIC;
import static java.lang.constant.ConstantDescs.CD_void;

import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.UInt256;
import org.hyperledger.besu.evm.code.ssa.SsaJit.Program;
import org.hyperledger.besu.evm.code.ssa.SsaJit.Span;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.Block;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.Instruction;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.Value;
import org.hyperledger.besu.evm.frame.MessageFrame;

import java.lang.classfile.ClassFile;
import java.lang.classfile.CodeBuilder;
import java.lang.constant.ClassDesc;
import java.lang.constant.MethodTypeDesc;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.tuweni.bytes.Bytes;

/** Lowers SSA names to JVM locals in one unloadable hidden class per hot contract. */
final class RegionCompiler {
  private static final ClassDesc OWNER = ClassDesc.of(RegionCompiler.class.getName());
  private static final ClassDesc FRAME = ClassDesc.of(MessageFrame.class.getName());
  private static final ClassDesc WORD = ClassDesc.of(UInt256.class.getName());
  private static final MethodTypeDesc SIGNATURE =
      MethodTypeDesc.of(CD_void, WORD.arrayType(), FRAME);
  // invokevirtual consumes the left operand as its receiver, not as a descriptor parameter.
  private static final MethodTypeDesc BINARY = MethodTypeDesc.of(WORD, WORD);

  private RegionCompiler() {}

  // Only these fixed names can enter the generated class. Contract data is never JVM bytecode.
  static String arithmetic(final int opcode) {
    return switch (opcode) {
      case 0x01 -> "add";
      case 0x02 -> "mul";
      case 0x03 -> "sub";
      case 0x04 -> "div";
      case 0x05 -> "signedDiv";
      case 0x06 -> "mod";
      case 0x07 -> "signedMod";
      case 0x16 -> "and";
      case 0x17 -> "or";
      case 0x18 -> "xor";
      case 0x1b -> "shl";
      case 0x1c -> "shr";
      case 0x1d -> "sar";
      default -> null;
    };
  }

  static Program compile(final EVM evm, final Code code, final List<Span> spans)
      throws ReflectiveOperationException {
    final boolean v2 = evm.getEvmConfiguration().enableEvmV2();
    final List<UInt256> pool = new ArrayList<>();
    final byte[] bytecode =
        ClassFile.of()
            .build(
                ClassDesc.of(RegionCompiler.class.getPackageName(), "ArithmeticRegions"),
                builder -> {
                  for (final Span span : spans) {
                    final Block block =
                        EvmToSsa.region(code, evm, span.start(), span.end(), span.inputs());
                    builder.withMethodBody(
                        "run" + span.start(),
                        SIGNATURE,
                        ACC_STATIC,
                        body -> emit(body, block, pool, v2));
                  }
                });
    final var lookup = MethodHandles.lookup().defineHiddenClass(bytecode, true);
    final MethodType type = MethodType.methodType(void.class, UInt256[].class, MessageFrame.class);
    final UInt256[] constants = pool.toArray(UInt256[]::new);
    final Program result = new Program(code);
    for (final Span span : spans) {
      final MethodHandle target =
          lookup.findStatic(lookup.lookupClass(), "run" + span.start(), type);
      result.install(span, target.bindTo(constants));
    }
    return result;
  }

  private static void emit(
      final CodeBuilder body, final Block block, final List<UInt256> pool, final boolean v2) {
    final Map<Value, UInt256> constants = fold(block);
    final Set<Value> live = new HashSet<>(block.exitStack());
    for (final Instruction op : block.instructions().reversed()) {
      if (op.output().isPresent()
          && live.contains(op.output().get())
          && !constants.containsKey(op.output().get())) {
        live.addAll(op.inputs());
      }
    }

    // Parameter 0 is the immutable constant pool, parameter 1 is the current frame.
    for (final var phi : block.phis().reversed()) {
      body.aload(1).invokestatic(OWNER, v2 ? "popV2" : "popV1", MethodTypeDesc.of(WORD, FRAME));
      body.astore(2 + phi.output().id());
    }
    for (final Instruction op : block.instructions()) {
      if (op.output().isEmpty() || !live.contains(op.output().get())) {
        continue;
      }
      final Value result = op.output().get();
      final UInt256 constant = constants.get(result);
      if (constant != null) {
        body.aload(0).loadConstant(pool.size()).aaload();
        pool.add(constant);
      } else {
        final List<Value> operands = operands(op);
        body.aload(2 + operands.getFirst().id()).aload(2 + operands.getLast().id());
        body.invokevirtual(WORD, arithmetic(op.opcode()), BINARY);
      }
      body.astore(2 + result.id());
    }
    for (final Value value : block.exitStack()) {
      body.aload(1)
          .aload(2 + value.id())
          .invokestatic(OWNER, v2 ? "pushV2" : "pushV1", MethodTypeDesc.of(CD_void, FRAME, WORD));
    }
    body.return_();
  }

  private static List<Value> operands(final Instruction op) {
    // For shifts the stack top is the shift amount, not the receiver.
    return op.opcode() >= 0x1b && op.opcode() <= 0x1d ? op.inputs().reversed() : op.inputs();
  }

  private static Map<Value, UInt256> fold(final Block block) {
    final Map<Value, UInt256> values = new HashMap<>();
    for (final Instruction op : block.instructions()) {
      if (op.output().isEmpty()) {
        continue;
      }
      final Value result = op.output().get();
      if (result.literal().isPresent()) {
        values.put(result, UInt256.fromBytesBE(result.literal().get().toByteArray()));
      } else {
        final List<Value> operands = operands(op);
        final UInt256 a = values.get(operands.getFirst());
        final UInt256 b = values.get(operands.getLast());
        if (a != null && b != null) {
          values.put(result, evaluate(op.opcode(), a, b));
        }
      }
    }
    return values;
  }

  private static UInt256 evaluate(final int opcode, final UInt256 a, final UInt256 b) {
    // Fold with exactly the same UInt256 method used in the generated bytecode.
    try {
      final MethodType type = MethodType.methodType(UInt256.class, UInt256.class);
      final MethodHandle method =
          MethodHandles.lookup().findVirtual(UInt256.class, arithmetic(opcode), type);
      return (UInt256) method.invokeExact(a, b);
    } catch (final RuntimeException | Error failure) {
      throw failure;
    } catch (final Throwable failure) {
      throw new IllegalStateException(failure);
    }
  }

  static UInt256 popV1(final MessageFrame frame) {
    return UInt256.fromBytesBE(frame.popStackItem().toArrayUnsafe());
  }

  static void pushV1(final MessageFrame frame, final UInt256 value) {
    frame.pushStackItem(Bytes.wrap(value.toBytesBE()));
  }

  static UInt256 popV2(final MessageFrame frame) {
    final long[] stack = frame.stackDataV2();
    final int top = frame.stackTopV2() - 1;
    frame.setTopV2(top);
    final int at = top << 2;
    return new UInt256(stack[at], stack[at + 1], stack[at + 2], stack[at + 3]);
  }

  static void pushV2(final MessageFrame frame, final UInt256 value) {
    final long[] stack = frame.stackDataV2();
    final int top = frame.stackTopV2();
    final int at = top << 2;
    stack[at] = value.u3();
    stack[at + 1] = value.u2();
    stack[at + 2] = value.u1();
    stack[at + 3] = value.u0();
    frame.setTopV2(top + 1);
  }
}
