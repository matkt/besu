# Inspect EVM stack dependencies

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
  call effects as SSA values. It is neither a JIT nor a scheduler.

## Verification (JDK 25)

```sh
./gradlew :evm:test --tests '*EvmToSsaTest' :evm:spotlessCheck
./gradlew :evm:jmh -Pincludes=EvmToSsaBenchmark -PgcProfiler=true
```

JMH measures conversion of a straight-line arithmetic program, a conditional
join and a loop using an existing `Code` object. It does not measure transaction
throughput or claim a speedup for block execution.
