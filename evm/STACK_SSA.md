# EVM stack SSA and experimental region JIT

The interpreter is the default. To opt in, set the JVM property **before**
creating the EVM, for example on a local replay node built from this branch:

```sh
JAVA_TOOL_OPTIONS="-Dbesu.evm.ssaJit=true" bin/besu --help
```

Replace `--help` with the usual replay arguments. Remove the property and
restart to return to the baseline. This is experimental consensus-sensitive
code. Validate it against the same chain data and state roots before considering
production use.

## Execution path

On the 32nd untraced visit to a code hash (`-Dbesu.evm.ssaJit.threshold`), Besu
queues the code for compilation on one background thread, and scans it for straight-line
regions containing arithmetic. Each candidate is lifted to SSA with parameters
for its live-in stack words. Its JVM method uses locals for SSA names, folds
literal expressions and omits dead calculations. The JDK 25 class-file API
defines a hidden class; HotSpot decides when to compile its methods to native
code. The cache is local to each EVM and holds up to 4,096 code hashes
(`-Dbesu.evm.ssaJit.contracts`). A code byte comparison guards reuse.

- Both interpreter loops can execute regions. Supported instructions are
  complete `PUSH0`–`PUSH32`, `POP`, `DUP1`–`DUP16`, `SWAP1`–`SWAP16`,
  `ADD`, `SUB`, `MUL`, `DIV`, `SDIV`, `MOD`, `SMOD`, `AND`, `OR`, `XOR`,
  `SHL`, `SHR` and `SAR` when defined by the fork.
- Regions contain 5–64 instructions and never cross control flow, memory,
  storage, `GAS`, calls or any other unlisted opcode. The interpreter handles
  those opcodes and can re-enter compiled code at another region boundary.
  No calls are speculated or reordered.
- The stack input count, peak growth and original gas cost are checked before
  entry. A failed guard falls back at the original PC so that the interpreter
  reports the exact exceptional halt. Tracing always uses the interpreter.
- Code longer than 32 KiB is interpreted, and at most 4,096 regions are
  compiled per contract. A full compile queue drops the request and the code is
  retried after another 32 visits. `-Dbesu.evm.ssaJit.async=false` compiles on
  the calling thread. Failed compilation leaves the original interpreter in use.
- `-Dbesu.evm.ssaJit.stats=true` turns on process-wide counters
  (`SsaJitStats`): compilations, compile time, evictions, regions and opcodes
  run, refused guards.

## Results on mainnet blocks

On 63 mainnet blocks replayed from their prestate, gas, receipts root, post
state root and transaction outputs are identical with the JIT off and on. It is
still slower than the interpreter: each region is one JVM method, and HotSpot
compiles a method only after thousands of calls, so most regions run in the JVM
bytecode interpreter. With the limits above, 27% of executed opcodes ran in
regions and a block took 57 ms instead of 30 ms (EVM v2).

## Inspecting the graph

`EvmToSsa.convert(code, evm)` lifts bytecode into an immutable control-flow graph
without executing it, loading world state or registering an execution hook. Use
the EVM for the target fork: for example, `0x5f` is invalid in London but is
`PUSH0` in Cancun.

```java
import org.apache.tuweni.bytes.Bytes;
import org.hyperledger.besu.evm.Code;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.code.ssa.EvmToSsa;
import org.hyperledger.besu.evm.internal.EvmConfiguration;

var evm = MainnetEVMs.cancun(EvmConfiguration.DEFAULT);
var code = new Code(Bytes.fromHexString("0x600260030260046005020300"));
var graph = EvmToSsa.convert(code, evm);
graph.blocks().get(0).instructions().forEach(System.out::println);
```

The two `MUL` instructions at PCs 4 and 9 have disjoint stack inputs. The
`SUB` at PC 10 takes the second product first (top of the EVM stack), then
the first. Follow `Instruction.inputs()` to definitions by `Value.id()`.
`DUP` and `SWAP` reuse definitions; they never create new values. Stack
snapshots are ordered bottom to top.

At a block entry, each stack slot has a phi whose incoming values are indexed
by predecessor block PC. For `0x5f5b6001013460015700`, the phi at PC 1
selects the initial zero from block 0 or the `ADD` result from block 1 itself.
This graph can contain cycles. Single-input phis are deliberately not folded.

## Boundaries

- Analysis starts with an empty stack at PC 0. Only locally pushed literals
  (including aliases) resolve jumps. `DYNAMIC_JUMP` marks an **incomplete**
  graph; it is not a halt. An invalid literal target yields `INVALID_JUMP`.
- Unknown `JUMPI` conditions retain both alternatives. A stack fault on any
  explored path, different stack heights at a join, an invalid extended
  shuffle or more than 65,536 phi definitions abort conversion. This is an
  analysis limitation, not a verdict on contract validity.
- Stack independence is not execution independence. The graph preserves
  source order but does not model memory aliasing, state, gas, exceptions or
  call effects as SSA values. The JIT only consumes local, pure regions and
  never assumes the whole-program graph is complete.

## Verification (JDK 25)

```sh
./gradlew :evm:test --tests '*code.ssa.*' :evm:spotlessCheck
./gradlew :evm:jmh -Pincludes=EvmToSsaBenchmark -PgcProfiler=true
./gradlew :evm:jmh -Pincludes=SsaExecutionBenchmark -PgcProfiler=true
```

`EvmToSsaBenchmark` times graph construction. `SsaExecutionBenchmark` compares
full warmed calls (including frame creation) with the JIT disabled and enabled,
on both stacks. It exercises dynamic calldata, constants and an ineligible
program to expose lookup overhead. These microbenchmarks exclude compilation
latency and do not measure block import throughput.
