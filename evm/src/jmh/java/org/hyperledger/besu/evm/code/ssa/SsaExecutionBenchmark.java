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

import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.EvmSpecVersion;
import org.hyperledger.besu.evm.fluent.EVMExecutor;
import org.hyperledger.besu.evm.fluent.EvmSpec;
import org.hyperledger.besu.evm.internal.EvmConfiguration;

import java.math.BigInteger;
import java.util.concurrent.TimeUnit;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Compare complete calls after warmup. Includes frame creation, lookup and interpreter fallback.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class SsaExecutionBenchmark {
  @Param({"DYNAMIC", "CONSTANT", "FALLBACK"})
  public String caseName;

  @Param({"false", "true"})
  public boolean jit;

  @Param({"false", "true"})
  public boolean v2;

  private EVMExecutor executor;

  @Setup
  public void setup() {
    final String expression =
        switch (caseName) {
          case "DYNAMIC" -> "5f35" + "600302600701".repeat(32);
          case "CONSTANT" -> "6001" + "600302600701".repeat(32);
          case "FALLBACK" -> "5f35";
          default -> throw new IllegalArgumentException(caseName);
        };
    final Code code = new Code(Bytes.fromHexString(expression + "5f5260205ff3"));
    final EvmConfiguration config =
        new EvmConfiguration(32_000L, EvmConfiguration.WorldUpdaterMode.STACKED, true, v2);
    final String old = System.setProperty("besu.evm.ssaJit", Boolean.toString(jit));
    try {
      executor =
          new EVMExecutor(EvmSpec.evmSpec(EvmSpecVersion.CANCUN, BigInteger.ONE, config))
              .code(code)
              .callData(Bytes32.leftPad(Bytes.of(1)));
    } finally {
      if (old == null) {
        System.clearProperty("besu.evm.ssaJit");
      } else {
        System.setProperty("besu.evm.ssaJit", old);
      }
    }
    for (int i = 0; i <= SsaJit.HOT_THRESHOLD; i++) {
      executor.execute();
    }
  }

  @Benchmark
  public Bytes execute() {
    return executor.execute();
  }
}
