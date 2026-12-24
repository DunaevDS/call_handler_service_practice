package ru.example.cdr.account;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.DataAccessResourceFailureException;
import ru.example.cdr.billing.RedisBalanceStore;
import ru.example.cdr.domain.LedgerEntryType;
import ru.example.cdr.persistence.Account;
import ru.example.cdr.persistence.AccountRepository;
import ru.example.cdr.persistence.BillingWriteRepository;
import ru.example.cdr.replication.BillingReplicationService;
import ru.example.cdr.replication.LedgerWrite;
import ru.example.cdr.web.ResourceNotFoundException;

import java.util.Optional;
import java.util.concurrent.RejectedExecutionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Проверяет создание, чтение и пополнение счетов в сервисе счетов. */
class AccountServiceTest {

    private static final String SUBSCRIBER = "79001112233";

    private final AccountRepository accounts = mock(AccountRepository.class);
    private final BillingWriteRepository writes = mock(BillingWriteRepository.class);
    private final RedisBalanceStore balances = mock(RedisBalanceStore.class);
    private final BillingReplicationService replication = mock(BillingReplicationService.class);
    private final AccountService service = new AccountService(accounts, writes, balances, replication);

    private static Account account(long balanceMinor, long lastSeq) {
        Account account = mock(Account.class);
        when(account.getBalanceMinor()).thenReturn(balanceMinor);
        when(account.getLastSeq()).thenReturn(lastSeq);
        return account;
    }

    @Test
    void upsertResetsBalanceAndSyncsSnapshot() {
        Account existing = account(0, 42);
        when(accounts.findById(SUBSCRIBER)).thenReturn(Optional.of(existing));
        when(balances.reset(SUBSCRIBER, 1000L, 42L)).thenReturn(new RedisBalanceStore.Mutation(1000, true, 43));

        AccountView view = service.upsert(new AccountRequest(SUBSCRIBER, 1000L));

        assertThat(view.subscriberId()).isEqualTo(SUBSCRIBER);
        assertThat(view.balanceMinor()).isEqualTo(1000);
        verify(writes).syncAccountBalance(SUBSCRIBER, 1000, 43);
    }

    /** Проверяет нулевой исходный номер операции при создании счёта. */
    @Test
    void upsertOfNewAccountUsesZeroSequence() {
        when(accounts.findById(SUBSCRIBER)).thenReturn(Optional.empty());
        when(balances.reset(SUBSCRIBER, 500L, 0L)).thenReturn(new RedisBalanceStore.Mutation(500, true, 1));

        AccountView view = service.upsert(new AccountRequest(SUBSCRIBER, 500L));

        assertThat(view.balanceMinor()).isEqualTo(500);
        verify(balances).reset(SUBSCRIBER, 500L, 0L);
    }

    @Test
    void getReturnsBalanceFromRedis() {
        when(balances.read(SUBSCRIBER)).thenReturn(Optional.of(1234L));

        AccountView view = service.get(SUBSCRIBER);

        assertThat(view.balanceMinor()).isEqualTo(1234);
        verifyNoInteractions(accounts);
    }

    @Test
    void getFallsBackToDatabaseWhenRedisFails() {
        when(balances.read(SUBSCRIBER)).thenThrow(new DataAccessResourceFailureException("redis down"));
        Account stored = account(700, 3);
        when(accounts.findById(SUBSCRIBER)).thenReturn(Optional.of(stored));

        AccountView view = service.get(SUBSCRIBER);

        assertThat(view.balanceMinor()).isEqualTo(700);
    }

    @Test
    void getThrowsWhenAccountIsUnknown() {
        when(balances.read(SUBSCRIBER)).thenReturn(Optional.empty());
        when(accounts.findById(SUBSCRIBER)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.get(SUBSCRIBER)).isInstanceOf(ResourceNotFoundException.class);
    }

    @Test
    void topUpReplicatesLedgerEntry() {
        Account stored = account(1000, 4);
        when(accounts.findById(SUBSCRIBER)).thenReturn(Optional.of(stored));
        when(balances.topUp(SUBSCRIBER, 500L, stored))
                .thenReturn(new RedisBalanceStore.Mutation(1500, true, 5));

        AccountView view = service.topUp(SUBSCRIBER, new TopUpRequest(500L));

        assertThat(view.balanceMinor()).isEqualTo(1500);
        ArgumentCaptor<LedgerWrite> ledger = ArgumentCaptor.forClass(LedgerWrite.class);
        verify(replication).replicateTopUp(ledger.capture());
        assertThat(ledger.getValue().subscriberId()).isEqualTo(SUBSCRIBER);
        assertThat(ledger.getValue().type()).isEqualTo(LedgerEntryType.TOP_UP);
        assertThat(ledger.getValue().deltaMinor()).isEqualTo(500);
        assertThat(ledger.getValue().balanceMinor()).isEqualTo(1500);
        assertThat(ledger.getValue().sequence()).isEqualTo(5);
    }

    @Test
    void topUpThrowsWhenAccountIsUnknown() {
        when(accounts.findById(SUBSCRIBER)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.topUp(SUBSCRIBER, new TopUpRequest(500L)))
                .isInstanceOf(ResourceNotFoundException.class);
        verify(balances, never()).topUp(anyString(), anyLong(), any());
    }

    /** Проверяет возврат пополненного баланса при отказе принять задачу репликации. */
    @Test
    void topUpSurvivesRejectedReplication() {
        Account stored = account(1000, 4);
        when(accounts.findById(SUBSCRIBER)).thenReturn(Optional.of(stored));
        when(balances.topUp(SUBSCRIBER, 500L, stored))
                .thenReturn(new RedisBalanceStore.Mutation(1500, true, 5));
        doThrow(new RejectedExecutionException("executor stopped"))
                .when(replication).replicateTopUp(any(LedgerWrite.class));

        assertThatCode(() -> service.topUp(SUBSCRIBER, new TopUpRequest(500L)))
                .doesNotThrowAnyException();
    }
}
