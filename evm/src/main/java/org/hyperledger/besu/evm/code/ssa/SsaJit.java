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

import org.hyperledger.besu.datatypes.Hash;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.frame.MessageFrame;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Experimental per-EVM cache of hot arithmetic regions. A program belongs to one fork and stack
 * representation. Traced executions never enter this cache.
 */
public final class SsaJit {
  private static final Logger LOG = LoggerFactory.getLogger(SsaJit.class);
  static final int HOT_THRESHOLD = Integer.getInteger("besu.evm.ssaJit.threshold", 32);
  private static final int MAX_CODE_BYTES = 32_768;
  private static final int MAX_CONTRACTS = Integer.getInteger("besu.evm.ssaJit.contracts", 4_096);
  private static final int MAX_REGIONS = 4_096;
  private static final int MAX_INSTRUCTIONS = 64;
  private static final int MIN_INSTRUCTIONS = 5;

  // One daemon thread compiles off the execution threads. A full queue drops the request.
  private static final Executor BACKGROUND =
      new ThreadPoolExecutor(
          1,
          1,
          0L,
          TimeUnit.MILLISECONDS,
          new ArrayBlockingQueue<>(256),
          Thread.ofPlatform().daemon().name("evm-ssa-jit").factory());

  private final Cache<Hash, Site> sites = newCache();
  private final Executor compiler;

  /** Compile in the background, or on the calling thread with -Dbesu.evm.ssaJit.async=false. */
  public SsaJit() {
    this(
        Boolean.parseBoolean(System.getProperty("besu.evm.ssaJit.async", "true"))
            ? BACKGROUND
            : Runnable::run);
  }

  SsaJit(final Executor compiler) {
    this.compiler = compiler;
  }

  private static Cache<Hash, Site> newCache() {
    final Caffeine<Object, Object> builder = Caffeine.newBuilder().maximumSize(MAX_CONTRACTS);
    if (!SsaJitStats.ENABLED) {
      return builder.build();
    }
    return builder
        .<Hash, Site>removalListener(
            (hash, site, cause) -> {
              if (cause.wasEvicted()) {
                SsaJitStats.EVICTED.increment();
              }
            })
        .build();
  }

  private static final class Site {
    final AtomicInteger visits = new AtomicInteger();
    volatile Program program;
  }

  /**
   * Look up compiled regions, and request their compilation on the threshold visit. Callers keep
   * interpreting until the program is installed.
   *
   * @param evm the owning EVM
   * @param code current frame's code
   * @return a program, or null to use the standard loop
   */
  public Program lookup(final EVM evm, final Code code) {
    if (code.getSize() < MIN_INSTRUCTIONS || code.getSize() > MAX_CODE_BYTES) {
      return null;
    }
    if (SsaJitStats.ENABLED) {
      SsaJitStats.LOOKUPS.increment();
    }
    final Site site = sites.get(code.getCodeHash(), ignored -> new Site());
    Program program = site.program;
    if (program == null && site.visits.incrementAndGet() == HOT_THRESHOLD) {
      try {
        compiler.execute(() -> site.program = compile(evm, code));
      } catch (final RejectedExecutionException full) {
        // count the visits again, so that a later threshold visit retries
        site.visits.set(0);
      }
      program = site.program;
    }
    return program != null
            && program != Program.EMPTY
            && Arrays.equals(program.source, code.getBytes().toArrayUnsafe())
        ? program
        : null;
  }

  private static Program compile(final EVM evm, final Code code) {
    final long start = System.nanoTime();
    Program program;
    try {
      final List<Span> spans = scan(code, evm);
      program = spans.isEmpty() ? Program.EMPTY : RegionCompiler.compile(evm, code, spans);
      if (SsaJitStats.ENABLED) {
        (program == Program.EMPTY ? SsaJitStats.NO_REGION : SsaJitStats.COMPILED).increment();
      }
    } catch (final ReflectiveOperationException | RuntimeException | LinkageError failure) {
      // No frame has been touched. Never retry an invocation after it has begun mutating a frame.
      LOG.debug("SSA compilation failed; interpreting {}", code.getCodeHash(), failure);
      program = Program.EMPTY;
      if (SsaJitStats.ENABLED) {
        SsaJitStats.FAILED.increment();
      }
    }
    if (SsaJitStats.ENABLED) {
      SsaJitStats.COMPILE_NANOS.add(System.nanoTime() - start);
    }
    return program;
  }

  /** A jump table indexed by original bytecode PC. */
  public static final class Program {
    private static final Program EMPTY = new Program(Code.EMPTY_CODE);
    private final byte[] source;
    private final Region[] regions;

    Program(final Code code) {
      source = code.getBytes().toArray();
      regions = new Region[source.length];
    }

    void install(final Span span, final MethodHandle method) {
      regions[span.start()] = new Region(span, method);
    }

    /**
     * Check all failure conditions before skipping any interpreter steps.
     *
     * @param pc instruction offset
     * @param gas current remaining gas
     * @param height current stack height
     * @param limit maximum stack height
     * @return executable region, or null to interpret the next opcode normally
     */
    public Region at(final int pc, final long gas, final int height, final int limit) {
      final Region region = pc < regions.length ? regions[pc] : null;
      if (region == null) {
        return null;
      }
      final Span span = region.span;
      if (gas >= span.gas && height >= span.inputs && limit - height >= span.growth) {
        return region;
      }
      if (SsaJitStats.ENABLED) {
        SsaJitStats.GUARD_REFUSED.increment();
      }
      return null;
    }
  }

  /** An immutable compiled straight-line stack transformation. */
  public static final class Region {
    private final Span span;
    private final MethodHandle method;

    private Region(final Span span, final MethodHandle method) {
      this.span = span;
      this.method = method;
    }

    /**
     * Execute after the caller has checked the stack and gas guards.
     *
     * @param frame active frame
     * @return next program counter
     */
    public int execute(final MessageFrame frame) {
      try {
        method.invokeExact(frame);
      } catch (final RuntimeException | Error failure) {
        throw failure;
      } catch (final Throwable failure) {
        throw new IllegalStateException("Unexpected checked exception in SSA region", failure);
      }
      if (SsaJitStats.ENABLED) {
        SsaJitStats.REGIONS_RUN.increment();
        SsaJitStats.OPCODES_RUN.add(span.instructions);
        SsaJitStats.GAS_RUN.add(span.gas);
      }
      return span.end;
    }

    /**
     * Charge the original region, independently of JVM optimizations.
     *
     * @return fixed gas cost of all source instructions, including eliminated operations
     */
    public int gas() {
      return span.gas;
    }
  }

  record Span(int start, int end, int inputs, int growth, int gas, int instructions) {}

  // Only instructions with fixed gas and no effects beyond the stack are admitted. PUSH data
  // must be skipped even in unreachable code; JUMPDEST is always left to the interpreter.
  private static List<Span> scan(final Code code, final EVM evm) {
    final byte[] bytes = code.getBytes().toArrayUnsafe();
    final List<Span> spans = new ArrayList<>();
    int pc = 0;
    while (pc < bytes.length && spans.size() < MAX_REGIONS) {
      final int start = pc;
      int count = 0;
      int inputs = 0;
      int height = 0;
      int growth = 0;
      int gas = 0;
      boolean arithmetic = false;
      while (pc < bytes.length && count < MAX_INSTRUCTIONS) {
        final int opcode = Byte.toUnsignedInt(bytes[pc]);
        final int width = opcode >= 0x60 && opcode <= 0x7f ? opcode - 0x5e : 1;
        final var operation = evm.getOperationsUnsafe()[opcode];
        if (operation == null
            || operation.getStackItemsConsumed() < 0
            || pc + width > bytes.length) {
          break;
        }
        if ((opcode >= 0x5f && opcode <= 0x9f) || opcode == 0x50) {
          gas += opcode == 0x5f || opcode == 0x50 ? 2 : 3;
        } else if (RegionCompiler.arithmetic(opcode) != null) {
          arithmetic = true;
          gas += opcode >= 0x02 && opcode <= 0x07 && opcode != 0x03 ? 5 : 3;
        } else {
          break;
        }
        inputs = Math.max(inputs, operation.getStackItemsConsumed() - height);
        height += operation.getStackItemsProduced() - operation.getStackItemsConsumed();
        growth = Math.max(growth, height);
        pc += width;
        count++;
      }
      if (arithmetic && count >= MIN_INSTRUCTIONS) {
        spans.add(new Span(start, pc, inputs, growth, gas, count));
      }
      if (pc == start) {
        final int opcode = Byte.toUnsignedInt(bytes[pc]);
        pc += opcode >= 0x60 && opcode <= 0x7f ? opcode - 0x5e : 1;
      }
    }
    return spans;
  }
}
