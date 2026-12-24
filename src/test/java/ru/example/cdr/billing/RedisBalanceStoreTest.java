package ru.example.cdr.billing;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.ListOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.RedisScript;
import ru.example.cdr.config.BillingProperties;
import ru.example.cdr.persistence.Account;
import ru.example.cdr.persistence.AccountRepository;
import ru.example.cdr.persistence.BillingWriteRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Проверяет чтение балансов, обработку результатов списания и загрузку состояния счёта. */
@SuppressWarnings("unchecked")
class RedisBalanceStoreTest {

    private static final String SUBSCRIBER = "79001112233";
    private static final UUID EVENT_ID = UUID.fromString("3a0d1c62-4f0f-4c33-8c6f-7f5c1f7a2b90");
    private static final String BALANCE_KEY = "cdr:balance:" + SUBSCRIBER;
    private static final String SEQUENCE_KEY = "cdr:balance-seq";
    private static final String RESULT_KEY = "cdr:event-result:" + EVENT_ID;
    private static final long OVERDRAFT_LIMIT = 5000L;

    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final ValueOperations<String, String> values = mock(ValueOperations.class);
    private final ListOperations<String, String> lists = mock(ListOperations.class);
    private final AccountRepository accounts = mock(AccountRepository.class);
    private final BillingWriteRepository writes = mock(BillingWriteRepository.class);
    private final RedisBalanceStore store = new RedisBalanceStore(redis, accounts, writes,
            new BillingProperties(OVERDRAFT_LIMIT));

    @BeforeEach
    void setUp() {
        when(redis.opsForValue()).thenReturn(values);
        when(redis.opsForList()).thenReturn(lists);
    }

    private static Account account(long balanceMinor, long lastSeq) {
        Account account = mock(Account.class);
        when(account.getBalanceMinor()).thenReturn(balanceMinor);
        when(account.getLastSeq()).thenReturn(lastSeq);
        return account;
    }

    @Test
    void readParsesStoredBalance() {
        when(values.get(BALANCE_KEY)).thenReturn("1500");

        assertThat(store.read(SUBSCRIBER)).contains(1500L);
    }

    @Test
    void readReturnsEmptyForMissingKey() {
        when(values.get(BALANCE_KEY)).thenReturn(null);

        assertThat(store.read(SUBSCRIBER)).isEmpty();
        verify(accounts, never()).findById(SUBSCRIBER);
    }

    @Test
    void readPropagatesRedisFailure() {
        when(values.get(BALANCE_KEY)).thenThrow(new DataAccessResourceFailureException("redis down"));

        assertThatThrownBy(() -> store.read(SUBSCRIBER))
                .isInstanceOf(DataAccessResourceFailureException.class);
    }

    @Test
    void findChargeReturnsEmptyWhenNoResultStored() {
        when(lists.range(RESULT_KEY, 0L, -1L)).thenReturn(List.of());

        assertThat(store.findCharge(EVENT_ID)).isEmpty();
    }

    @Test
    void findChargeReturnsEmptyWhenRedisReturnsNull() {
        when(lists.range(RESULT_KEY, 0L, -1L)).thenReturn(null);

        assertThat(store.findCharge(EVENT_ID)).isEmpty();
    }

    @Test
    void findChargeParsesAppliedCharge() {
        when(lists.range(RESULT_KEY, 0L, -1L)).thenReturn(List.of("900", "1", "7", "DEFAULT", "60", "100"));

        var result = store.findCharge(EVENT_ID).orElseThrow();

        assertThat(result.mutation().balanceMinor()).isEqualTo(900);
        assertThat(result.mutation().applied()).isTrue();
        assertThat(result.mutation().sequence()).isEqualTo(7);
        assertThat(result.quote().tariffCode()).isEqualTo("DEFAULT");
        assertThat(result.quote().billedSeconds()).isEqualTo(60);
        assertThat(result.quote().amountMinor()).isEqualTo(100);
    }

    /** Проверяет разбор сохранённого отказа со стоимостью звонка и неприменённым списанием. */
    @Test
    void findChargeParsesRejectedCharge() {
        when(lists.range(RESULT_KEY, 0L, -1L)).thenReturn(List.of("100", "0", "0", "BUSINESS", "720", "6000"));

        var result = store.findCharge(EVENT_ID).orElseThrow();

        assertThat(result.mutation().balanceMinor()).isEqualTo(100);
        assertThat(result.mutation().applied()).isFalse();
        assertThat(result.mutation().sequence()).isZero();
        assertThat(result.quote().tariffCode()).isEqualTo("BUSINESS");
        assertThat(result.quote().billedSeconds()).isEqualTo(720);
        assertThat(result.quote().amountMinor()).isEqualTo(6000);
    }

    @Test
    void chargeSkipsDatabaseWhenBothRedisKeysExist() {
        when(redis.hasKey(BALANCE_KEY)).thenReturn(true);
        when(redis.hasKey(SEQUENCE_KEY)).thenReturn(true);
        when(redis.execute(any(RedisScript.class), anyList(), any(Object[].class)))
                .thenReturn(List.of("800", "1", "11"));
        ChargeQuote quote = new ChargeQuote("DEFAULT", 60, 200);

        var result = store.charge(SUBSCRIBER, EVENT_ID, quote);

        assertThat(result.mutation().balanceMinor()).isEqualTo(800);
        assertThat(result.mutation().applied()).isTrue();
        assertThat(result.mutation().sequence()).isEqualTo(11);
        assertThat(result.quote()).isEqualTo(quote);
        verifyNoInteractions(accounts, writes);
        verify(redis).execute(any(RedisScript.class), eq(List.of(BALANCE_KEY, SEQUENCE_KEY, RESULT_KEY)),
                eq("-200"), eq("0"), eq("5000"), eq("0"), eq("delta"), eq("86400000"),
                eq("DEFAULT"), eq("60"), eq("200"));
    }

    /** Проверяет передачу максимального номера операции из базы при отставании номера счёта. */
    @Test
    void chargeUsesGlobalSequenceWhenAccountSequenceIsLower() {
        when(redis.hasKey(BALANCE_KEY)).thenReturn(false);
        Account stored = account(700, 3);
        when(accounts.findById(SUBSCRIBER)).thenReturn(Optional.of(stored));
        when(accounts.maxLastSeq()).thenReturn(10L);
        when(redis.execute(any(RedisScript.class), anyList(), any(Object[].class)))
                .thenReturn(List.of("500", "1", "11"));
        ChargeQuote quote = new ChargeQuote("DEFAULT", 60, 200);

        var result = store.charge(SUBSCRIBER, EVENT_ID, quote);

        assertThat(result.mutation().balanceMinor()).isEqualTo(500);
        assertThat(result.mutation().sequence()).isEqualTo(11);
        verify(writes, never()).ensureAccount(anyString());
        verify(redis).execute(any(RedisScript.class), eq(List.of(BALANCE_KEY, SEQUENCE_KEY, RESULT_KEY)),
                eq("-200"), eq("700"), eq("5000"), eq("10"), eq("delta"), eq("86400000"),
                eq("DEFAULT"), eq("60"), eq("200"));
    }

    /** Проверяет создание отсутствующего счёта и передачу максимального номера операции. */
    @Test
    void chargeCreatesMissingAccountAndUsesGlobalSequence() {
        when(redis.hasKey(BALANCE_KEY)).thenReturn(false);
        when(accounts.findById(SUBSCRIBER)).thenReturn(Optional.empty());
        when(accounts.maxLastSeq()).thenReturn(12L);
        when(redis.execute(any(RedisScript.class), anyList(), any(Object[].class)))
                .thenReturn(List.of("0", "0", "0"));
        ChargeQuote quote = new ChargeQuote("DEFAULT", 60, 200);

        var result = store.charge(SUBSCRIBER, EVENT_ID, quote);

        assertThat(result.mutation().balanceMinor()).isZero();
        assertThat(result.mutation().applied()).isFalse();
        verify(writes).ensureAccount(SUBSCRIBER);
        verify(redis).execute(any(RedisScript.class), eq(List.of(BALANCE_KEY, SEQUENCE_KEY, RESULT_KEY)),
                eq("-200"), eq("0"), eq("5000"), eq("12"), eq("delta"), eq("86400000"),
                eq("DEFAULT"), eq("60"), eq("200"));
    }

    @Test
    void chargeKeepsAccountSequenceWhenItIsAboveGlobalMaximum() {
        when(redis.hasKey(BALANCE_KEY)).thenReturn(false);
        Account stored = account(700, 25);
        when(accounts.findById(SUBSCRIBER)).thenReturn(Optional.of(stored));
        when(accounts.maxLastSeq()).thenReturn(10L);
        when(redis.execute(any(RedisScript.class), anyList(), any(Object[].class)))
                .thenReturn(List.of("500", "1", "26"));
        ChargeQuote quote = new ChargeQuote("DEFAULT", 60, 200);

        store.charge(SUBSCRIBER, EVENT_ID, quote);

        verify(redis).execute(any(RedisScript.class), eq(List.of(BALANCE_KEY, SEQUENCE_KEY, RESULT_KEY)),
                eq("-200"), eq("700"), eq("5000"), eq("25"), eq("delta"), eq("86400000"),
                eq("DEFAULT"), eq("60"), eq("200"));
    }
}
