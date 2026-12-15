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
import static org.hyperledger.besu.evm.tracing.OperationTracer.NO_TRACING;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.UInt256;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.testutils.FakeBlockValues;
import org.hyperledger.besu.evm.testutils.TestEvmConfigurations;
import org.hyperledger.besu.evm.toy.ToyWorld;
import org.hyperledger.besu.evm.tracing.OperationTracer;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.RejectedExecutionException;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class SsaJitTest {
  private static final String PROPERTY = "besu.evm.ssaJit";
  private static final String ASYNC = "besu.evm.ssaJit.async";
  private static final String RETURN_WORD = "5f5260205ff3";
  private static final String EXPRESSION = "5f3560030260079003";
  private static final List<String> OPCODES =
      List.of("01", "02", "03", "04", "05", "06", "07", "16", "17", "18", "1b", "1c", "1d");
  // Zero, small values, shift amounts around 256, signed limits and -1, -2.
  private static final List<String> EDGES =
      List.of(
          "00",
          "01",
          "02",
          "ff",
          "0100",
          "0101",
          "7f" + "ff".repeat(31),
          "80" + "00".repeat(31),
          "ff".repeat(31) + "fe",
          "ff".repeat(32));

  private static EVM evm(final boolean v2, final boolean jit) {
    final String previous = System.setProperty(PROPERTY, Boolean.toString(jit));
    final String previousAsync = System.setProperty(ASYNC, "false");
    try {
      return MainnetEVMs.cancun(v2 ? TestEvmConfigurations.EVM_V2 : TestEvmConfigurations.EVM_V1);
    } finally {
      restore(PROPERTY, previous);
      restore(ASYNC, previousAsync);
    }
  }

  private static void restore(final String property, final String previous) {
    if (previous == null) {
      System.clearProperty(property);
    } else {
      System.setProperty(property, previous);
    }
  }

  private static MessageFrame frame(
      final EVM evm,
      final Code code,
      final Bytes input,
      final long gas,
      final OperationTracer tracer) {
    final MessageFrame frame =
        MessageFrame.builder()
            .enableEvmV2(evm.getEvmConfiguration().enableEvmV2())
            .type(MessageFrame.Type.MESSAGE_CALL)
            .worldUpdater(new ToyWorld())
            .initialGas(gas)
            .address(Address.ZERO)
            .originator(Address.ZERO)
            .gasPrice(Wei.ZERO)
            .blobGasPrice(Wei.ZERO)
            .inputData(input)
            .sender(Address.ZERO)
            .value(Wei.ZERO)
            .apparentValue(Wei.ZERO)
            .contract(Address.ZERO)
            .code(code)
            .blockValues(new FakeBlockValues(1))
            .completer(ignored -> {})
            .miningBeneficiary(Address.ZERO)
            .blockHashLookup((ignored, number) -> Hash.ZERO)
            .operationTracer(tracer)
            .build();
    frame.setState(MessageFrame.State.CODE_EXECUTING);
    return frame;
  }

  private record Outcome(
      MessageFrame.State state,
      int pc,
      long gas,
      Optional<ExceptionalHaltReason> halt,
      Bytes output,
      List<Bytes32> stack) {}

  private static Outcome run(
      final EVM evm,
      final Code code,
      final Bytes input,
      final long gas,
      final OperationTracer tracer) {
    final MessageFrame frame = frame(evm, code, input, gas, tracer);
    final boolean v2 = evm.getEvmConfiguration().enableEvmV2();
    try {
      evm.runToHalt(frame);
      final List<Bytes32> stack = new ArrayList<>();
      final int size = v2 ? frame.stackTopV2() : frame.stackSize();
      for (int i = 0; i < size; i++) {
        stack.add(Bytes32.leftPad(v2 ? frame.stackItemV2(i) : frame.getStackItem(i)).copy());
      }
      return new Outcome(
          frame.getState(),
          frame.getPC(),
          frame.getRemainingGas(),
          frame.getExceptionalHaltReason(),
          frame.getOutputData(),
          stack);
    } finally {
      if (v2) {
        frame.releaseStackV2();
      }
    }
  }

  private static Code warm(final EVM evm, final String hex) {
    final Code code = new Code(Bytes.fromHexString(hex));
    for (int i = 0; i < SsaJit.HOT_THRESHOLD; i++) {
      run(evm, code, Bytes32.ZERO, 50_000, NO_TRACING);
    }
    return code;
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void compilesAndInvokesActualJvmMethodWithRuntimeInput(final boolean v2) {
    final EVM evm = evm(v2, true);
    final Code code = new Code(Bytes.fromHexString(EXPRESSION + RETURN_WORD));
    final SsaJit cache = new SsaJit(Runnable::run);
    for (int i = 1; i < SsaJit.HOT_THRESHOLD; i++) {
      assertThat(cache.lookup(evm, code)).isNull();
    }
    final SsaJit.Program program = cache.lookup(evm, code);
    assertThat(program).isNotNull();
    assertThat(cache.lookup(evm, new Code(code.getBytes()))).isSameAs(program);
    assertThat(cache.lookup(evm, new Code(Bytes.fromHexString("6001600201"), code.getCodeHash())))
        .isNull();
    // MUL, SUB and three other non-PUSH0 opcodes cost 17; the PUSH0 for MSTORE costs 2.
    final SsaJit.Region region = program.at(2, 19, 1, 1024);
    assertThat(region).isNotNull();
    assertThat(region.gas()).isEqualTo(19);
    assertThat(program.at(2, 18, 1, 1024)).isNull();
    assertThat(program.at(2, 19, 0, 1024)).isNull();
    assertThat(program.at(2, 19, 1024, 1024)).isNull();
    final MessageFrame frame = frame(evm, code, Bytes.EMPTY, 19, NO_TRACING);
    if (v2) {
      RegionCompiler.pushV2(frame, UInt256.fromInt(6));
    } else {
      frame.pushStackItem(Bytes.of(6));
    }
    assertThat(region.execute(frame)).isEqualTo(10);
    assertThat((v2 ? frame.stackItemV2(1) : frame.getStackItem(1)).toUnsignedBigInteger())
        .isEqualTo(11);
    if (v2) {
      frame.releaseStackV2();
    }
  }

  @Test
  void interpretsUntilTheCompiledProgramIsInstalled() {
    final EVM evm = evm(true, true);
    final Code code = new Code(Bytes.fromHexString(EXPRESSION + RETURN_WORD));
    final List<Runnable> queued = new ArrayList<>();
    final SsaJit cache = new SsaJit(queued::add);
    for (int i = 0; i < 2 * SsaJit.HOT_THRESHOLD; i++) {
      assertThat(cache.lookup(evm, code)).isNull();
    }
    assertThat(queued).hasSize(1);
    queued.getFirst().run();
    assertThat(cache.lookup(evm, code)).isNotNull();
  }

  @Test
  void retriesWhenTheCompileQueueIsFull() {
    final EVM evm = evm(true, true);
    final Code code = new Code(Bytes.fromHexString(EXPRESSION + RETURN_WORD));
    final List<Runnable> accepted = new ArrayList<>();
    final boolean[] full = {true};
    final SsaJit cache =
        new SsaJit(
            task -> {
              if (full[0]) {
                throw new RejectedExecutionException();
              }
              accepted.add(task);
            });
    for (int i = 0; i < SsaJit.HOT_THRESHOLD; i++) {
      assertThat(cache.lookup(evm, code)).isNull();
    }
    full[0] = false;
    for (int i = 0; i < SsaJit.HOT_THRESHOLD; i++) {
      assertThat(cache.lookup(evm, code)).isNull();
    }
    assertThat(accepted).hasSize(1);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void matchesBothInterpretersWithDynamicAndConstantOperands(final boolean v2) {
    final EVM baseline = evm(v2, false);
    final EVM jit = evm(v2, true);
    final Random random = new Random(314159);
    final long regions = SsaJitStats.REGIONS_RUN.sum();
    for (final String op : OPCODES) {
      // Two calldata words, one dynamic operation and one constant expression, then merge.
      final Code code = warm(jit, "5f35602035" + op + "60036007" + op + "1800");
      for (int i = 0; i < 20; i++) {
        final byte[] input = new byte[64];
        random.nextBytes(input);
        if (i < 5) {
          java.util.Arrays.fill(input, 0, 32, (byte) 0);
          input[31] = (byte) i;
        }
        final Bytes data = Bytes.wrap(input);
        assertThat(run(jit, code, data, 1000, NO_TRACING))
            .as("opcode %s sample %d", op, i)
            .isEqualTo(run(baseline, code, data, 1000, NO_TRACING));
      }
    }
    assertRegionsRan(regions, OPCODES.size() * 20L);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void matchesBothInterpretersOnEdgeOperands(final boolean v2) {
    final EVM baseline = evm(v2, false);
    final EVM jit = evm(v2, true);
    final long regions = SsaJitStats.REGIONS_RUN.sum();
    for (final String op : OPCODES) {
      final Code code = warm(jit, "5f35602035" + op + "60036007" + op + "1800");
      for (final String a : EDGES) {
        for (final String b : EDGES) {
          final Bytes data =
              Bytes.concatenate(
                  Bytes32.leftPad(Bytes.fromHexString(a)), Bytes32.leftPad(Bytes.fromHexString(b)));
          assertThat(run(jit, code, data, 1000, NO_TRACING))
              .as("opcode %s, words %s and %s", op, a, b)
              .isEqualTo(run(baseline, code, data, 1000, NO_TRACING));
        }
      }
    }
    assertRegionsRan(regions, (long) OPCODES.size() * EDGES.size() * EDGES.size());
  }

  private static void assertRegionsRan(final long before, final long expected) {
    assertThat(SsaJitStats.ENABLED).as("tests run with -Dbesu.evm.ssaJit.stats=true").isTrue();
    assertThat(SsaJitStats.REGIONS_RUN.sum() - before).isGreaterThanOrEqualTo(expected);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void preservesGasHaltPcAndStackAcrossEveryGasBoundary(final boolean v2) {
    final EVM baseline = evm(v2, false);
    final EVM jit = evm(v2, true);
    for (final String hex :
        List.of(
            EXPRESSION + RETURN_WORD,
            "600260030260046005020300",
            "60026003026004600502035f5260205ffd",
            "60016002010301",
            "600460030150600656",
            "7f" + "ff".repeat(32) + "600101805001",
            "6003565b600260030260040100")) {
      final Code code = warm(jit, hex);
      for (int gas = 0; gas < 60; gas++) {
        assertThat(run(jit, code, Bytes32.ZERO, gas, NO_TRACING))
            .as("%s at gas %d", hex, gas)
            .isEqualTo(run(baseline, code, Bytes32.ZERO, gas, NO_TRACING));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void compiledRegionsPassResultsThroughMemoryAndAcrossSizeLimits(final boolean v2) {
    final EVM baseline = evm(v2, false);
    final EVM jit = evm(v2, true);
    final String recurrence = "600302600701".repeat(32);
    final Bytes32 input = Bytes32.leftPad(Bytes.of(11));
    final long regions = SsaJitStats.REGIONS_RUN.sum();
    for (final String hex :
        List.of(
            "5f35" + recurrence + RETURN_WORD,
            "600b" + recurrence + RETURN_WORD,
            "5f35" + recurrence + "5f525f51" + recurrence + RETURN_WORD,
            "5f35600302600790035a015f5260205ff3",
            "5f3560030260079003808101905000",
            "5f".repeat(1022) + "5b600160026003010100")) {
      final Code code = warm(jit, hex);
      final Outcome expected = run(baseline, code, input, 50000, NO_TRACING);
      assertThat(run(jit, code, input, 50000, NO_TRACING)).isEqualTo(expected);
      if (hex.startsWith("5f35" + recurrence + RETURN_WORD)) {
        assertThat(expected.output().size()).isEqualTo(32);
        assertThat(expected.output().isZero()).isFalse();
      }
    }
    assertRegionsRan(regions, 6);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void tracingSeesEveryOpcodeInHotCode(final boolean v2) {
    final EVM jit = evm(v2, true);
    final Code code = warm(jit, "600260030260040100");
    final List<Integer> pcs = new ArrayList<>();
    run(
        jit,
        code,
        Bytes.EMPTY,
        1000,
        new OperationTracer() {
          @Override
          public void tracePreExecution(final MessageFrame frame) {
            pcs.add(frame.getPC());
          }
        });
    assertThat(pcs).containsExactly(0, 2, 4, 5, 7, 8);
  }

  @Test
  void respectsForkAndTruncatedPushBoundaries() {
    final EVM london = MainnetEVMs.london(EvmConfiguration.DEFAULT);
    for (final String hex : List.of("5f600101600201", "600160020161ff", "7f6001600201600301")) {
      final SsaJit cache = new SsaJit(Runnable::run);
      final Code code = new Code(Bytes.fromHexString(hex));
      for (int i = 0; i <= SsaJit.HOT_THRESHOLD; i++) {
        assertThat(cache.lookup(london, code)).isNull();
      }
    }
  }
}
