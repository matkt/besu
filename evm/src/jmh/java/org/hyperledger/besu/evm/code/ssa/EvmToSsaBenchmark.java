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
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.internal.EvmConfiguration;

import java.util.concurrent.TimeUnit;

import org.apache.tuweni.bytes.Bytes;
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

/** Measures conversion, not execution. Reuse Besu's jump destination cache between invocations. */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class EvmToSsaBenchmark {
  @Param({"ARITHMETIC", "DIAMOND", "LOOP"})
  public String caseName;

  private EVM evm;
  private Code code;

  @Setup
  public void setup() {
    evm = MainnetEVMs.cancun(EvmConfiguration.DEFAULT);
    final String hex =
        switch (caseName) {
          case "ARITHMETIC" -> "600260030260046005020150".repeat(128);
          case "DIAMOND" -> "346009576001600c565b60025b8001";
          case "LOOP" -> "5f5b6001013460015700";
          default -> throw new IllegalArgumentException(caseName);
        };
    code = new Code(Bytes.fromHexString(hex));
  }

  @Benchmark
  public SsaProgram convert() {
    return EvmToSsa.convert(code, evm);
  }
}
