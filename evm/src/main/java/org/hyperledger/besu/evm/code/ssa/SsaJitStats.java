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

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

/** Process-wide JIT counters, off unless the JVM starts with -Dbesu.evm.ssaJit.stats=true. */
public final class SsaJitStats {
  static final boolean ENABLED = Boolean.getBoolean("besu.evm.ssaJit.stats");

  static final LongAdder LOOKUPS = new LongAdder();
  static final LongAdder COMPILED = new LongAdder();
  static final LongAdder NO_REGION = new LongAdder();
  static final LongAdder FAILED = new LongAdder();
  static final LongAdder COMPILE_NANOS = new LongAdder();
  static final LongAdder EVICTED = new LongAdder();
  static final LongAdder REGIONS_RUN = new LongAdder();
  static final LongAdder OPCODES_RUN = new LongAdder();
  static final LongAdder GAS_RUN = new LongAdder();
  static final LongAdder GUARD_REFUSED = new LongAdder();

  private SsaJitStats() {}

  /**
   * Current values, by name.
   *
   * @return the counters, in a fixed order
   */
  public static Map<String, Long> snapshot() {
    final Map<String, Long> values = new LinkedHashMap<>();
    values.put("lookups", LOOKUPS.sum());
    values.put("compiled", COMPILED.sum());
    values.put("noRegion", NO_REGION.sum());
    values.put("failed", FAILED.sum());
    values.put("compileNanos", COMPILE_NANOS.sum());
    values.put("evicted", EVICTED.sum());
    values.put("regionsRun", REGIONS_RUN.sum());
    values.put("opcodesRun", OPCODES_RUN.sum());
    values.put("gasRun", GAS_RUN.sum());
    values.put("guardRefused", GUARD_REFUSED.sum());
    return values;
  }

  /** Set every counter to zero. */
  public static void reset() {
    for (final LongAdder adder :
        new LongAdder[] {
          LOOKUPS,
          COMPILED,
          NO_REGION,
          FAILED,
          COMPILE_NANOS,
          EVICTED,
          REGIONS_RUN,
          OPCODES_RUN,
          GAS_RUN,
          GUARD_REFUSED
        }) {
      adder.reset();
    }
  }
}
