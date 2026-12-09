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
package org.hyperledger.besu.evm.worldstate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.hyperledger.besu.datatypes.Address;
import org.hyperledger.besu.datatypes.Wei;
import org.hyperledger.besu.evm.account.Account;
import org.hyperledger.besu.evm.account.MutableAccount;
import org.hyperledger.besu.evm.fluent.SimpleAccount;
import org.hyperledger.besu.evm.internal.EvmConfiguration;
import org.hyperledger.besu.evm.v2.worldstate.JournaledWorldUpdaterV2;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import org.apache.tuweni.bytes.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A code the account lacks, as in a stateless witness, is found by its hash in what was written.
 */
class CodeByHashTest {

  private static final Address HOLDER = Address.fromHexString("0x1234");
  private static final Address WRITER = Address.fromHexString("0x5678");
  private static final Bytes CODE = Bytes.fromHexString("0x6001600055");

  private final Root root = new Root();

  @BeforeEach
  void setUp() {
    root.stored.put(HOLDER, new AccountWithoutCode(HOLDER));
  }

  @Test
  void stackedUpdaterReadsTheCodeItWrote() {
    final StackedUpdater<WorldView, MutableAccount> updater =
        new StackedUpdater<>(root, EvmConfiguration.DEFAULT);
    assertThatThrownBy(() -> updater.getAccount(HOLDER).getCode())
        .isInstanceOf(IllegalStateException.class);

    updater.createAccount(WRITER).setCode(CODE);

    assertThat(updater.getAccount(HOLDER).getCode()).isEqualTo(CODE);
    assertThat(updater.getAccount(HOLDER).getOrCreateCachedCode().getBytes()).isEqualTo(CODE);
    assertThat(updater.get(HOLDER).getCode()).isEqualTo(CODE);
  }

  @Test
  void stackedUpdaterForgetsARevertedCodeAndKeepsACommittedOne() {
    final StackedUpdater<WorldView, MutableAccount> transaction =
        new StackedUpdater<>(root, EvmConfiguration.DEFAULT);

    final WorldUpdater reverted = transaction.updater();
    reverted.createAccount(WRITER).setCode(CODE);
    assertThat(reverted.getAccount(HOLDER).getCode()).isEqualTo(CODE);
    reverted.revert();
    assertThatThrownBy(() -> transaction.getAccount(HOLDER).getCode())
        .isInstanceOf(IllegalStateException.class);

    final WorldUpdater committed = transaction.updater();
    committed.createAccount(WRITER).setCode(CODE);
    committed.commit();
    assertThat(transaction.getAccount(HOLDER).getCode()).isEqualTo(CODE);
  }

  @Test
  void journaledUpdaterReadsTheCodeItWrote() {
    final WorldUpdater transaction = new JournaledUpdater<>(root, EvmConfiguration.DEFAULT);
    assertThatThrownBy(() -> transaction.getAccount(HOLDER).getCode())
        .isInstanceOf(IllegalStateException.class);

    transaction.createAccount(WRITER).setCode(CODE);

    assertThat(transaction.getAccount(HOLDER).getCode()).isEqualTo(CODE);
    assertThat(transaction.getAccount(HOLDER).getOrCreateCachedCode().getBytes()).isEqualTo(CODE);
  }

  @Test
  void journaledUpdaterForgetsARevertedCodeAndKeepsACommittedOne() {
    final WorldUpdater transaction = new JournaledUpdater<>(root, EvmConfiguration.DEFAULT);

    final WorldUpdater reverted = transaction.updater();
    reverted.createAccount(WRITER).setCode(CODE);
    assertThat(reverted.getAccount(HOLDER).getCode()).isEqualTo(CODE);
    reverted.revert();
    assertThatThrownBy(() -> transaction.getAccount(HOLDER).getCode())
        .isInstanceOf(IllegalStateException.class);

    final WorldUpdater committed = transaction.updater();
    committed.createAccount(WRITER).setCode(CODE);
    committed.commit();
    assertThat(transaction.getAccount(HOLDER).getCode()).isEqualTo(CODE);
  }

  @Test
  void journalV2ReadsTheCodeACreateWroteInTheSameTransaction() {
    final JournaledWorldUpdaterV2 transaction = new JournaledWorldUpdaterV2(root);
    assertThatThrownBy(() -> transaction.get(HOLDER).getCode())
        .isInstanceOf(IllegalStateException.class);

    transaction.createAccount(WRITER, 1, Wei.ZERO).setCode(CODE);

    assertThat(transaction.get(HOLDER).getCode()).isEqualTo(CODE);
    assertThat(transaction.get(HOLDER).getOrCreateCachedCode().getBytes()).isEqualTo(CODE);
  }

  @Test
  void journalV2ForgetsARevertedCodeAndKeepsACommittedOne() {
    final JournaledWorldUpdaterV2 transaction = new JournaledWorldUpdaterV2(root);

    final WorldUpdater reverted = transaction.updater();
    reverted.createAccount(WRITER, 1, Wei.ZERO).setCode(CODE);
    assertThat(reverted.get(HOLDER).getCode()).isEqualTo(CODE);
    reverted.revert();
    assertThatThrownBy(() -> transaction.get(HOLDER).getCode())
        .isInstanceOf(IllegalStateException.class);

    final WorldUpdater committed = transaction.updater();
    committed.createAccount(WRITER, 1, Wei.ZERO).setCode(CODE);
    committed.commit();
    assertThat(transaction.get(HOLDER).getCode()).isEqualTo(CODE);
  }

  @Test
  void stackedUpdaterReadsACodeSetThenClearedInTheSameFrame() {
    final StackedUpdater<WorldView, MutableAccount> transaction =
        new StackedUpdater<>(root, EvmConfiguration.DEFAULT);

    final WorldUpdater reverted = transaction.updater();
    setThenClear(reverted.createAccount(WRITER));
    assertThat(reverted.getAccount(HOLDER).getCode()).isEqualTo(CODE);
    reverted.revert();
    assertThatThrownBy(() -> transaction.getAccount(HOLDER).getCode())
        .isInstanceOf(IllegalStateException.class);

    final WorldUpdater committed = transaction.updater();
    setThenClear(committed.createAccount(WRITER));
    committed.commit();
    assertThat(transaction.getAccount(HOLDER).getCode()).isEqualTo(CODE);
  }

  @Test
  void journaledUpdaterReadsACodeSetThenClearedInTheSameFrame() {
    final WorldUpdater transaction = new JournaledUpdater<>(root, EvmConfiguration.DEFAULT);

    final WorldUpdater reverted = transaction.updater();
    setThenClear(reverted.createAccount(WRITER));
    assertThat(reverted.getAccount(HOLDER).getCode()).isEqualTo(CODE);
    reverted.revert();
    assertThatThrownBy(() -> transaction.getAccount(HOLDER).getCode())
        .isInstanceOf(IllegalStateException.class);

    final WorldUpdater committed = transaction.updater();
    setThenClear(committed.createAccount(WRITER));
    committed.commit();
    assertThat(transaction.getAccount(HOLDER).getCode()).isEqualTo(CODE);
  }

  @Test
  void journalV2ReadsACodeSetThenClearedInTheSameFrame() {
    final JournaledWorldUpdaterV2 transaction = new JournaledWorldUpdaterV2(root);

    final WorldUpdater reverted = transaction.updater();
    setThenClear(reverted.createAccount(WRITER, 1, Wei.ZERO));
    assertThat(reverted.get(HOLDER).getCode()).isEqualTo(CODE);
    reverted.revert();
    assertThatThrownBy(() -> transaction.get(HOLDER).getCode())
        .isInstanceOf(IllegalStateException.class);

    final WorldUpdater committed = transaction.updater();
    setThenClear(committed.createAccount(WRITER, 1, Wei.ZERO));
    committed.commit();
    assertThat(transaction.get(HOLDER).getCode()).isEqualTo(CODE);
  }

  @Test
  void journalV2PassesACodeSetThenClearedToItsParentOnCommit() {
    final StackedUpdater<WorldView, MutableAccount> parent =
        new StackedUpdater<>(root, EvmConfiguration.DEFAULT);
    final JournaledWorldUpdaterV2 transaction = new JournaledWorldUpdaterV2(parent);
    setThenClear(transaction.createAccount(WRITER, 1, Wei.ZERO));
    transaction.commit();

    assertThat(parent.getAccount(HOLDER).getCode()).isEqualTo(CODE);
  }

  private static void setThenClear(final MutableAccount account) {
    account.setCode(CODE);
    account.setCode(Bytes.EMPTY);
  }

  /** An account whose code hash is known but whose code is not, as a witness without it. */
  private static final class AccountWithoutCode extends SimpleAccount {
    AccountWithoutCode(final Address address) {
      super(address, 1, Wei.ONE);
      super.setCode(CODE);
    }

    @Override
    public Bytes getCode() {
      throw new IllegalStateException("Missing code of " + getAddress());
    }

    @Override
    public Optional<Bytes> getCodeIfAvailable() {
      return Optional.empty();
    }
  }

  private static final class Root extends AbstractWorldUpdater<WorldView, MutableAccount> {
    private final Map<Address, MutableAccount> stored = new HashMap<>();

    Root() {
      super(WorldView.EMPTY, EvmConfiguration.DEFAULT);
    }

    @Override
    protected MutableAccount getForMutation(final Address address) {
      return stored.get(address);
    }

    @Override
    public Collection<? extends Account> getTouchedAccounts() {
      return getUpdatedAccounts();
    }

    @Override
    public Collection<Address> getDeletedAccountAddresses() {
      return getDeletedAccounts();
    }

    @Override
    public void revert() {
      reset();
    }

    @Override
    public void commit() {
      throw new UnsupportedOperationException();
    }
  }
}
