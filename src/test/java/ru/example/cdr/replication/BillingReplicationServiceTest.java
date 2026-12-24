package ru.example.cdr.replication;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.transaction.support.TransactionTemplate;
import ru.example.cdr.domain.CallStatus;
import ru.example.cdr.domain.LedgerEntryType;
import ru.example.cdr.kafka.CdrEvent;
import ru.example.cdr.persistence.BillingWriteRepository;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Проверяет запись биллинговых данных, синхронизацию баланса и повторные попытки записи. */
class BillingReplicationServiceTest {

    private static final UUID EVENT_ID = UUID.fromString("c14f8b0e-2d3a-4c9f-9a77-1b2c3d4e5f60");
    private static final String SUBSCRIBER = "79001112233";
    private static final Instant CREATED_AT = Instant.parse("2026-01-01T10:00:00Z");

    private final TransactionTemplate transactions = mock(TransactionTemplate.class);
    private final BillingWriteRepository writes = mock(BillingWriteRepository.class);
    private final BillingReplicationService service = new BillingReplicationService(transactions, writes);

    @BeforeEach
    void passThroughTransactionTemplate() {
        doAnswer(invocation -> {
            Consumer<org.springframework.transaction.TransactionStatus> action = invocation.getArgument(0);
            action.accept(null);
            return null;
        }).when(transactions).executeWithoutResult(any());
    }

    private static CallWrite callWrite(long amountMinor, long balanceMinor, long sequence, CallStatus status) {
        CdrEvent event = new CdrEvent(EVENT_ID, SUBSCRIBER, "79001112233", "79002223344",
                Instant.parse("2026-01-01T09:59:00Z"), 60, "DEFAULT");
        return new CallWrite(event, "DEFAULT", 60, amountMinor, balanceMinor, sequence, status, CREATED_AT);
    }

    @Test
    void writesCallLedgerAndSyncsAccount() {
        when(writes.insertCall(any())).thenReturn(true);
        when(writes.insertLedger(any())).thenReturn(true);

        service.replicateCall(callWrite(200, 800, 5, CallStatus.CHARGED));

        verify(writes).insertCall(any(CallWrite.class));
        ArgumentCaptor<LedgerWrite> ledger = ArgumentCaptor.forClass(LedgerWrite.class);
        verify(writes).insertLedger(ledger.capture());
        assertThat(ledger.getValue().eventId()).isEqualTo(EVENT_ID);
        assertThat(ledger.getValue().subscriberId()).isEqualTo(SUBSCRIBER);
        assertThat(ledger.getValue().type()).isEqualTo(LedgerEntryType.CHARGE);
        assertThat(ledger.getValue().deltaMinor()).isEqualTo(-200);
        assertThat(ledger.getValue().balanceMinor()).isEqualTo(800);
        assertThat(ledger.getValue().sequence()).isEqualTo(5);
        verify(writes).syncAccountBalance(SUBSCRIBER, 800, 5);
    }

    @Test
    void skipsLedgerWhenCallAlreadyStored() {
        when(writes.insertCall(any())).thenReturn(false);

        service.replicateCall(callWrite(200, 800, 5, CallStatus.CHARGED));

        verify(writes, never()).insertLedger(any());
        verify(writes, never()).syncAccountBalance(anyString(), anyLong(), anyLong());
    }

    /** Проверяет запись в журнал без синхронизации счёта при нулевом номере операции. */
    @Test
    void skipsAccountSyncWhenSequenceIsZero() {
        when(writes.insertCall(any())).thenReturn(true);
        when(writes.insertLedger(any())).thenReturn(true);

        service.replicateCall(callWrite(0, 100, 0, CallStatus.REJECTED_INSUFFICIENT_FUNDS));

        verify(writes, never()).syncAccountBalance(anyString(), anyLong(), anyLong());
    }

    /** Проверяет успешную запись на третьей попытке после двух ошибок базы данных. */
    @Test
    void retriesUntilWriteSucceeds() {
        AtomicInteger attempts = new AtomicInteger();
        when(writes.insertCall(any())).thenAnswer(invocation -> {
            if (attempts.incrementAndGet() < 3) {
                throw new IllegalStateException("database is down");
            }
            return true;
        });
        when(writes.insertLedger(any())).thenReturn(true);

        service.replicateCall(callWrite(200, 800, 5, CallStatus.CHARGED));

        verify(writes, times(3)).insertCall(any());
        verify(writes, times(1)).insertLedger(any());
        verify(writes).syncAccountBalance(SUBSCRIBER, 800, 5);
    }

    @Test
    void givesUpAfterThreeFailedAttempts() {
        when(writes.insertCall(any())).thenThrow(new IllegalStateException("database is down"));

        assertThatCode(() -> service.replicateCall(callWrite(200, 800, 5, CallStatus.CHARGED)))
                .doesNotThrowAnyException();

        verify(writes, times(3)).insertCall(any());
        verify(writes, never()).insertLedger(any());
    }

    @Test
    void replicatesTopUpLedgerAndSyncsAccount() {
        LedgerWrite write = new LedgerWrite(UUID.randomUUID(), SUBSCRIBER, LedgerEntryType.TOP_UP,
                500, 1500, 3, CREATED_AT);
        when(writes.insertLedger(any())).thenReturn(true);

        service.replicateTopUp(write);

        ArgumentCaptor<LedgerWrite> ledger = ArgumentCaptor.forClass(LedgerWrite.class);
        verify(writes).insertLedger(ledger.capture());
        assertThat(ledger.getValue().type()).isEqualTo(LedgerEntryType.TOP_UP);
        assertThat(ledger.getValue().deltaMinor()).isEqualTo(500);
        verify(writes).syncAccountBalance(SUBSCRIBER, 1500, 3);
    }
}
