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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.Block;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.Exit;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.FallThrough;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.Instruction;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.Jump;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.Phi;
import org.hyperledger.besu.evm.code.ssa.SsaProgram.Value;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.testutils.TestCodeExecutor;

import java.math.BigInteger;
import java.util.List;
import java.util.Map;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class EvmToSsaTest {
  private static final EVM CANCUN = MainnetEVMs.cancun(EvmConfiguration.DEFAULT);
  private static final EVM AMSTERDAM = MainnetEVMs.amsterdam(EvmConfiguration.DEFAULT);

  private static Map<Integer, Block> lift(final String hex) {
    return EvmToSsa.convert(new Code(Bytes.fromHexString(hex)), CANCUN).blocks();
  }

  private static Value result(final Block block, final int instruction) {
    return block.instructions().get(instruction).output().orElseThrow();
  }

  @Test
  void identifiesIndependentProductsAndTheirConsumer() {
    final Block block = lift("600260030260046005020300").get(0);
    final List<Instruction> ops = block.instructions();
    assertThat(ops).extracting(Instruction::pc).containsExactly(0, 2, 4, 5, 7, 9, 10, 11);
    assertThat(ops.get(2).inputs()).containsExactly(result(block, 1), result(block, 0));
    assertThat(ops.get(5).inputs()).containsExactly(result(block, 4), result(block, 3));
    assertThat(ops.get(6).inputs()).containsExactly(result(block, 5), result(block, 2));
    assertThat(block.exitStack()).containsExactly(result(block, 6));
    assertThat(block.successors()).isEmpty();
  }

  @Test
  void shufflesReuseExistingDefinitions() {
    final Block block = lift("60016002819050").get(0);
    final Value a = result(block, 0);
    final Value b = result(block, 1);
    assertThat(block.instructions().get(2).inputs()).containsExactly(a);
    assertThat(block.instructions().get(3).inputs()).containsExactly(a, b);
    assertThat(block.instructions().get(4).inputs()).containsExactly(b);
    assertThat(block.instructions().subList(2, 5)).allMatch(op -> op.output().isEmpty());
    assertThat(block.exitStack()).containsExactly(a, a);
    assertThat(block.successors()).containsExactly(Exit.END_OF_CODE);
  }

  @Test
  void mergesAlternativeDefinitionsAtADiamond() {
    // CALLVALUE; PUSH1 9; JUMPI; PUSH1 1; PUSH1 12; JUMP; JUMPDEST; PUSH1 2; JUMPDEST; DUP1; ADD
    final var graph = lift("346009576001600c565b60025b8001");
    assertThat(graph).containsOnlyKeys(0, 4, 9, 12);
    assertThat(graph.get(0).successors()).containsExactly(new Jump(9), new FallThrough(4));
    assertThat(graph.get(4).successors()).containsExactly(new Jump(12));
    assertThat(graph.get(9).successors()).containsExactly(new FallThrough(12));
    final Block join = graph.get(12);
    assertThat(join.phis()).hasSize(1);
    final Phi phi = join.phis().getFirst();
    assertThat(phi.incoming())
        .containsExactlyInAnyOrderEntriesOf(
            Map.of(4, result(graph.get(4), 0), 9, result(graph.get(9), 1)));
    assertThat(join.instructions().getLast().inputs()).containsExactly(phi.output(), phi.output());
  }

  @Test
  void loopBackEdgeUsesTheDefinitionFromTheLoopBody() {
    final var graph = lift("5f5b6001013460015700");
    final Block loop = graph.get(1);
    final Phi phi = loop.phis().getFirst();
    assertThat(loop.successors()).containsExactly(new Jump(1), new FallThrough(9));
    assertThat(phi.incoming())
        .containsEntry(0, result(graph.get(0), 0))
        .containsEntry(1, result(loop, 2));
    assertThat(loop.instructions().get(2).inputs()).containsExactly(result(loop, 1), phi.output());
    assertThat(graph.get(9).phis().getFirst().incoming()).containsEntry(1, result(loop, 2));
  }

  @Test
  void marksUnresolvedEdgesAndPreservesConditionalFallThrough() {
    assertThat(lift("3356").get(0).successors()).containsExactly(Exit.DYNAMIC_JUMP);
    assertThat(lift("34335700").get(0).successors())
        .containsExactly(Exit.DYNAMIC_JUMP, new FallThrough(3));
    assertThat(lift("600456605b").get(0).successors()).containsExactly(Exit.INVALID_JUMP);
    assertThat(lift("640100000007565b").get(0).successors()).containsExactly(Exit.INVALID_JUMP);
    assertThat(lift("5f60ff57").get(0).successors()).containsExactly(Exit.END_OF_CODE);
    assertThat(lift("6001600657015b00")).containsOnlyKeys(0, 6);
  }

  @Test
  void usesUnsignedPaddedPushImmediatesAndSkipsEmbeddedOpcodes() {
    final Block block = lift("5f7f" + "ff".repeat(32) + "625bfe").get(0);
    assertThat(result(block, 0).literal()).contains(BigInteger.ZERO);
    assertThat(result(block, 1).literal())
        .contains(BigInteger.ONE.shiftLeft(256).subtract(BigInteger.ONE));
    assertThat(result(block, 2).literal()).contains(BigInteger.valueOf(0x5bfe00));
    assertThat(block.instructions()).extracting(Instruction::pc).containsExactly(0, 1, 34);
    assertThat(lift("")).isEmpty();
  }

  @Test
  void consultsTheSelectedForkAndDoesNotInterpretInvalidTails() {
    final Code code = new Code(Bytes.fromHexString("5f00"));
    final EVM london = MainnetEVMs.london(EvmConfiguration.DEFAULT);
    assertThat(EvmToSsa.convert(code, london).blocks().get(0).instructions())
        .extracting(Instruction::name)
        .containsExactly("INVALID");
    assertThat(EvmToSsa.convert(code, CANCUN).blocks().get(0).instructions())
        .extracting(Instruction::name)
        .containsExactly("PUSH0", "STOP");
    assertThat(lift("fe01").get(0).instructions()).hasSize(1);
  }

  @Test
  void preservesMemoryStorageAndCallOperationsInProgramOrder() {
    final Block block = lift("5f5f5f395f545f55" + "5f".repeat(6) + "fa505f5ffd01").get(0);
    assertThat(block.instructions().get(3).output()).isEmpty();
    assertThat(block.instructions().get(7).inputs())
        .containsExactly(result(block, 6), result(block, 5));
    assertThat(block.instructions().get(14).inputs()).hasSize(6);
    assertThat(block.instructions().get(15).inputs()).containsExactly(result(block, 14));
    assertThat(block.instructions().getLast().name()).isEqualTo("REVERT");
    assertThat(block.exitStack()).isEmpty();
    assertThat(block.successors()).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(strings = {"6001600260039091", "60016002819050", "6001" + "5f808080", "5f61ff"})
  void matchesBesuStackForLiteralPrograms(final String hex) {
    final MessageFrame frame =
        new TestCodeExecutor(CANCUN).executeCode(hex, 100_000, account -> {});
    final List<Value> stack = lift(hex).get(0).exitStack();
    assertThat(stack).hasSize(frame.stackSize());
    for (int i = 0; i < stack.size(); i++) {
      assertThat(stack.get(i).literal())
          .contains(frame.getStackItem(stack.size() - i - 1).toUnsignedBigInteger());
    }
  }

  @Test
  void handlesExtendedShufflesOnlyOnSupportingForks() {
    // 0x80 decodes to depth 17. EXCHANGE 0x8e swaps depths 1 and 2.
    final String hex = "6001" + "5f".repeat(16) + "e680e780e88e00";
    final Block block =
        EvmToSsa.convert(new Code(Bytes.fromHexString(hex)), AMSTERDAM).blocks().get(0);
    assertThat(block.instructions().get(17).inputs()).containsExactly(result(block, 0));
    assertThat(block.instructions().get(18).inputs())
        .containsExactly(result(block, 0), result(block, 0));
    assertThat(block.instructions().get(19).inputs())
        .containsExactly(result(block, 16), result(block, 15));
    assertThat(block.exitStack().get(16)).isEqualTo(result(block, 15));
    assertThat(block.instructions().getLast().pc()).isEqualTo(24);
    assertThat(lift(hex).get(0).instructions().getLast().name()).isEqualTo("INVALID");
    assertThatIllegalArgumentException()
        .isThrownBy(() -> EvmToSsa.convert(new Code(Bytes.fromHexString("e65b")), AMSTERDAM))
        .withMessageContaining("invalid shuffle");
  }

  @ParameterizedTest
  @ValueSource(strings = {"01", "600181", "5f90", "56", "5f57"})
  void rejectsStackUnderflow(final String hex) {
    assertThatIllegalArgumentException()
        .isThrownBy(() -> lift(hex))
        .withMessageContaining("underflow");
  }

  @Test
  void rejectsUnrepresentableStackShapesAndExcessiveGraphs() {
    assertThatIllegalArgumentException()
        .isThrownBy(() -> lift("5b5f5f56"))
        .withMessageContaining("inconsistent incoming stack heights");
    assertThatIllegalArgumentException()
        .isThrownBy(() -> lift("5f".repeat(1025)))
        .withMessageContaining("overflow");
    assertThatIllegalArgumentException()
        .isThrownBy(() -> lift("5f".repeat(1024) + "5b".repeat(65)))
        .withMessageContaining("phi budget");
  }
}
