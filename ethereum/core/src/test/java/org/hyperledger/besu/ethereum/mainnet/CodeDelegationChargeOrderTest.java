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
package org.hyperledger.besu.ethereum.mainnet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

import org.hyperledger.besu.crypto.KeyPair;
import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.ethereum.core.Transaction;
import org.hyperledger.besu.ethereum.processing.TransactionProcessingResult;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.frame.ExceptionalHaltReason;
import org.hyperledger.besu.evm.tracing.OperationTracer;
import org.hyperledger.besu.evm.worldstate.WorldUpdater;

import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

/**
 * The spec reads, charges and applies the authorizations one by one, and stops at the first miss.
 */
class CodeDelegationChargeOrderTest {

  private static final TopFrameHaltTestFixture FIXTURE = new TopFrameHaltTestFixture();

  @Test
  void authoritiesAfterTheFirstUnaffordableChargeAreNotRead() {
    final List<KeyPair> authorities =
        List.of(FIXTURE.newAuthority(), FIXTURE.newAuthority(), FIXTURE.newAuthority());
    // gas for the first authority only: the second runs out of gas, the third is never reached
    final Transaction tx = FIXTURE.delegationTransaction(authorities, 1);
    final WorldUpdater world =
        failingOnRead(FIXTURE.newWorldUpdater(), Set.of(address(authorities.get(2))));

    final TransactionProcessingResult result =
        FIXTURE.process(world, tx, OperationTracer.NO_TRACING);

    assertThat(result.isInvalid()).as(result.getValidationResult().toString()).isFalse();
    assertThat(result.getExceptionalHaltReason()).contains(ExceptionalHaltReason.INSUFFICIENT_GAS);
    // the out-of-gas rolls the delegations back
    final Account first = world.get(address(authorities.get(0)));
    assertThat(first == null || first.getCode().isEmpty()).isTrue();
  }

  @Test
  void everyAffordedAuthorityIsApplied() {
    final List<KeyPair> authorities = List.of(FIXTURE.newAuthority(), FIXTURE.newAuthority());
    final Transaction tx = FIXTURE.delegationTransaction(authorities, 4);
    final WorldUpdater world = FIXTURE.newWorldUpdater();

    final TransactionProcessingResult result =
        FIXTURE.process(world, tx, OperationTracer.NO_TRACING);

    assertThat(result.getExceptionalHaltReason())
        .isNotEqualTo(java.util.Optional.of(ExceptionalHaltReason.INSUFFICIENT_GAS));
    for (final KeyPair authority : authorities) {
      assertThat(world.get(address(authority)).getCode().isEmpty()).isFalse();
    }
  }

  private static Address address(final KeyPair keyPair) {
    return Address.extract(keyPair.getPublicKey());
  }

  /** A world updater, and its children, that fail on any read of the given accounts. */
  private static WorldUpdater failingOnRead(
      final WorldUpdater delegate, final Set<Address> addresses) {
    final WorldUpdater guarded = mock(WorldUpdater.class, delegatesTo(delegate));
    for (final Address address : addresses) {
      final IllegalStateException unexpectedRead =
          new IllegalStateException("Unexpected read of account " + address);
      doThrow(unexpectedRead).when(guarded).get(address);
      doThrow(unexpectedRead).when(guarded).getAccount(address);
    }
    doAnswer(invocation -> failingOnRead(delegate.updater(), addresses)).when(guarded).updater();
    return guarded;
  }
}
