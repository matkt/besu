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
package org.hyperledger.besu.evm.v2.operation;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.EVM;
import org.hyperledger.besu.evm.MainnetEVMs;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.frame.MessageFrame;
import org.hyperledger.besu.evm.gascalculator.GasCalculator;
import org.hyperledger.besu.evm.gascalculator.PragueGasCalculator;
import org.hyperledger.besu.evm.testutils.TestEvmConfigurations;
import org.hyperledger.besu.evm.toy.ToyWorld;
import org.hyperledger.besu.evm.v2.testutils.TestMessageFrameBuilderV2;
import org.hyperledger.besu.evm.worldstate.CodeDelegationHelper;

import java.math.BigInteger;

import org.apache.tuweni.bytes.Bytes;
import org.apache.tuweni.bytes.Bytes32;
import org.junit.jupiter.api.Test;

class CallOperationV2Test {

  private static final Address CALLER = Address.fromHexString("0xca11e5");
  private static final Address DELEGATED = Address.fromHexString("0xe7");
  private static final Address DELEGATION_TARGET = Address.fromHexString("0xc3");
  private static final Bytes DELEGATION_CODE =
      Bytes.concatenate(CodeDelegationHelper.CODE_DELEGATION_PREFIX, DELEGATION_TARGET.getBytes());

  private final GasCalculator gasCalculator = new PragueGasCalculator();
  private final EVM evm =
      MainnetEVMs.prague(gasCalculator, BigInteger.ONE, TestEvmConfigurations.EVM_V2);

  @Test
  void callToDelegatedAccountWithInsufficientBalanceStillLoadsTheTargetCode() {
    final ToyWorld world =
        new ToyWorld() {
          @Override
          public Account get(final Address address) {
            if (DELEGATION_TARGET.equals(address)) {
              final Account target = mock(Account.class);
              when(target.getAddress()).thenReturn(DELEGATION_TARGET);
              when(target.getOrCreateCachedCode())
                  .thenThrow(new IllegalStateException("Target code is missing"));
              return target;
            }
            return super.get(address);
          }
        };
    world.createAccount(CALLER, 1L, Wei.ONE);
    world.createAccount(DELEGATED, 0L, Wei.ZERO).setCode(DELEGATION_CODE);

    final MessageFrame frame =
        new TestMessageFrameBuilderV2()
            .worldUpdater(world)
            .address(CALLER)
            .contract(CALLER)
            .initialGas(1_000_000L)
            .pushStackItem(Bytes32.ZERO) // output size
            .pushStackItem(Bytes32.ZERO) // output offset
            .pushStackItem(Bytes32.ZERO) // input size
            .pushStackItem(Bytes32.ZERO) // input offset
            .pushStackItem(Bytes32.leftPad(Wei.of(2))) // more value than the caller has
            .pushStackItem(Bytes32.leftPad(DELEGATED.getBytes()))
            .pushStackItem(Bytes32.leftPad(Bytes.ofUnsignedLong(100_000L)))
            .build();

    assertThatThrownBy(() -> new CallOperationV2(gasCalculator).execute(frame, evm))
        .hasMessage("Target code is missing");
  }
}
