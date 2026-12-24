package ru.example.cdr.billing;

import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import ru.example.cdr.domain.CallStatus;
import ru.example.cdr.kafka.CdrEvent;
import ru.example.cdr.kafka.KafkaTopics;
import ru.example.cdr.kafka.ServiceBlockEvent;
import ru.example.cdr.replication.BillingReplicationService;
import ru.example.cdr.replication.CallWrite;
import ru.example.cdr.tariff.TariffService;
import ru.example.cdr.tariff.TariffView;
import ru.example.cdr.web.ResourceNotFoundException;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Проверяет обработку событий о звонках, повторную доставку и публикацию уведомлений о блокировке. */
@SuppressWarnings("unchecked")
class CdrProcessingServiceTest {

    private static final UUID EVENT_ID = UUID.fromString("5d1b0f52-8c4f-4d2a-9a0e-1f6a2c9d3b71");
    private static final String SUBSCRIBER = "79001112233";
    private static final String DEFAULT_TARIFF_CODE = "DEFAULT";

    private final Validator validator = Validation.buildDefaultValidatorFactory().getValidator();
    private final EventDeduplicator deduplicator = mock(EventDeduplicator.class);
    private final TariffService tariffs = mock(TariffService.class);
    private final ChargeCalculator calculator = mock(ChargeCalculator.class);
    private final RedisBalanceStore balances = mock(RedisBalanceStore.class);
    private final KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);
    private final BillingReplicationService replication = mock(BillingReplicationService.class);

    private final CdrProcessingService service = new CdrProcessingService(validator, deduplicator, tariffs,
            calculator, balances, kafka, replication);

    private final TariffView tariff = new TariffView(DEFAULT_TARIFF_CODE, "Default", 200, 60, "RUB", true);

    @BeforeEach
    void setUp() {
        when(deduplicator.isCompleted(EVENT_ID)).thenReturn(false);
        when(kafka.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.<SendResult<String, Object>>completedFuture(null));
    }

    private static CdrEvent event() {
        return event(EVENT_ID, DEFAULT_TARIFF_CODE);
    }

    private static CdrEvent event(UUID eventId, String tariffCode) {
        return new CdrEvent(eventId, SUBSCRIBER, "79001112233", "79002223344",
                Instant.parse("2026-01-01T10:00:00Z"), 60, tariffCode);
    }

    private void stubChargeResult(long balanceMinor, boolean applied, long sequence) {
        ChargeQuote quote = new ChargeQuote(DEFAULT_TARIFF_CODE, 60, 200);
        when(tariffs.forCharge(DEFAULT_TARIFF_CODE)).thenReturn(tariff);
        when(balances.findCharge(EVENT_ID)).thenReturn(Optional.empty());
        when(calculator.calculate(60, tariff)).thenReturn(quote);
        when(balances.charge(SUBSCRIBER, EVENT_ID, quote)).thenReturn(
                new RedisBalanceStore.ChargeResult(new RedisBalanceStore.Mutation(balanceMinor, applied, sequence), quote));
    }

    @Test
    void chargesCallWithinBalance() {
        stubChargeResult(800, true, 1);

        service.process(event());

        ArgumentCaptor<CallWrite> call = ArgumentCaptor.forClass(CallWrite.class);
        verify(replication).replicateCall(call.capture());
        assertThat(call.getValue().status()).isEqualTo(CallStatus.CHARGED);
        assertThat(call.getValue().amountMinor()).isEqualTo(200);
        assertThat(call.getValue().balanceMinor()).isEqualTo(800);
        assertThat(call.getValue().billedSeconds()).isEqualTo(60);
        assertThat(call.getValue().tariffCode()).isEqualTo(DEFAULT_TARIFF_CODE);
        assertThat(call.getValue().sequence()).isEqualTo(1);
        assertThat(call.getValue().event().eventId()).isEqualTo(EVENT_ID);
        verify(kafka, never()).send(anyString(), anyString(), any());
        verify(deduplicator).markCompleted(EVENT_ID);
    }

    @Test
    void marksCallAsOverdraftAndPublishesBlockEvent() {
        stubChargeResult(-100, true, 2);

        service.process(event());

        ArgumentCaptor<CallWrite> call = ArgumentCaptor.forClass(CallWrite.class);
        verify(replication).replicateCall(call.capture());
        assertThat(call.getValue().status()).isEqualTo(CallStatus.CHARGED_OVERDRAFT);
        assertThat(call.getValue().amountMinor()).isEqualTo(200);
        assertThat(call.getValue().balanceMinor()).isEqualTo(-100);

        ArgumentCaptor<ServiceBlockEvent> block = ArgumentCaptor.forClass(ServiceBlockEvent.class);
        verify(kafka).send(eq(KafkaTopics.BLOCK_SERVICES), eq(SUBSCRIBER), block.capture());
        assertThat(block.getValue().reason()).isEqualTo(ServiceBlockEvent.Reason.OVERDRAFT);
        assertThat(block.getValue().subscriberId()).isEqualTo(SUBSCRIBER);
        assertThat(block.getValue().eventId()).isEqualTo(EVENT_ID);
        assertThat(block.getValue().balanceMinor()).isEqualTo(-100);
        assertThat(block.getValue().requiredMinor()).isEqualTo(200);
        verify(deduplicator).markCompleted(EVENT_ID);
    }

    @Test
    void rejectsCallWhenOverdraftLimitExceeded() {
        stubChargeResult(100, false, 0);

        service.process(event());

        ArgumentCaptor<CallWrite> call = ArgumentCaptor.forClass(CallWrite.class);
        verify(replication).replicateCall(call.capture());
        assertThat(call.getValue().status()).isEqualTo(CallStatus.REJECTED_INSUFFICIENT_FUNDS);
        assertThat(call.getValue().amountMinor()).isZero();
        assertThat(call.getValue().balanceMinor()).isEqualTo(100);

        ArgumentCaptor<ServiceBlockEvent> block = ArgumentCaptor.forClass(ServiceBlockEvent.class);
        verify(kafka).send(eq(KafkaTopics.BLOCK_SERVICES), eq(SUBSCRIBER), block.capture());
        assertThat(block.getValue().reason()).isEqualTo(ServiceBlockEvent.Reason.INSUFFICIENT_FUNDS);
        assertThat(block.getValue().requiredMinor()).isEqualTo(200);
        assertThat(block.getValue().balanceMinor()).isEqualTo(100);
        verify(deduplicator).markCompleted(EVENT_ID);
    }

    @Test
    void skipsDuplicateEvent() {
        when(deduplicator.isCompleted(EVENT_ID)).thenReturn(true);

        service.process(event());

        verifyNoInteractions(tariffs, calculator, balances, replication, kafka);
        verify(deduplicator, never()).markCompleted(any());
    }

    @Test
    void doesNotMarkCompletedWhenTariffIsUnknown() {
        when(balances.findCharge(EVENT_ID)).thenReturn(Optional.empty());
        when(tariffs.forCharge("UNKNOWN")).thenThrow(new ResourceNotFoundException("unknown tariff"));

        assertThatThrownBy(() -> service.process(event(EVENT_ID, "UNKNOWN")))
                .isInstanceOf(ResourceNotFoundException.class);

        verify(deduplicator, never()).markCompleted(any());
        verifyNoInteractions(replication, kafka);
    }

    /** Проверяет отсутствие отметки о завершении при ошибке отправки уведомления. */
    @Test
    void doesNotMarkCompletedWhenPublishFails() {
        stubChargeResult(-100, true, 2);
        when(kafka.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("kafka down")));

        assertThatThrownBy(() -> service.process(event()))
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(IllegalStateException.class);

        verify(deduplicator, never()).markCompleted(any());
    }

    @Test
    void doesNotMarkCompletedWhenProcessingThrowsRuntimeError() {
        when(balances.findCharge(EVENT_ID)).thenReturn(Optional.empty());
        when(tariffs.forCharge(DEFAULT_TARIFF_CODE)).thenThrow(new IllegalStateException("tariff cache broken"));

        assertThatThrownBy(() -> service.process(event()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("tariff cache broken");

        verify(deduplicator, never()).markCompleted(any());
        verifyNoInteractions(replication, kafka);
    }

    /** Проверяет обработку сохранённого результата списания без повторной операции по счёту. */
    @Test
    void reusesStoredChargeResultWithoutSecondCharge() {
        ChargeQuote quote = new ChargeQuote(DEFAULT_TARIFF_CODE, 60, 200);
        when(balances.findCharge(EVENT_ID)).thenReturn(Optional.of(
                new RedisBalanceStore.ChargeResult(new RedisBalanceStore.Mutation(800, true, 7), quote)));

        service.process(event());

        verify(balances, never()).charge(anyString(), any(), any());
        verifyNoInteractions(calculator, tariffs);

        ArgumentCaptor<CallWrite> call = ArgumentCaptor.forClass(CallWrite.class);
        verify(replication).replicateCall(call.capture());
        assertThat(call.getValue().status()).isEqualTo(CallStatus.CHARGED);
        assertThat(call.getValue().amountMinor()).isEqualTo(200);
        assertThat(call.getValue().sequence()).isEqualTo(7);
        verify(kafka, never()).send(anyString(), anyString(), any());
        verify(deduplicator).markCompleted(EVENT_ID);
    }

    /** Проверяет публикацию блокировки и отметку о завершении при сохранённом отказе в списании. */
    @Test
    void reusesStoredRejectedResultPublishesBlockAndMarksCompleted() {
        ChargeQuote quote = new ChargeQuote(DEFAULT_TARIFF_CODE, 60, 200);
        when(balances.findCharge(EVENT_ID)).thenReturn(Optional.of(
                new RedisBalanceStore.ChargeResult(new RedisBalanceStore.Mutation(100, false, 0), quote)));

        service.process(event());

        verify(balances, never()).charge(anyString(), any(), any());
        verifyNoInteractions(calculator, tariffs);

        ArgumentCaptor<CallWrite> call = ArgumentCaptor.forClass(CallWrite.class);
        verify(replication).replicateCall(call.capture());
        assertThat(call.getValue().status()).isEqualTo(CallStatus.REJECTED_INSUFFICIENT_FUNDS);
        assertThat(call.getValue().amountMinor()).isZero();
        assertThat(call.getValue().balanceMinor()).isEqualTo(100);

        ArgumentCaptor<ServiceBlockEvent> block = ArgumentCaptor.forClass(ServiceBlockEvent.class);
        verify(kafka).send(eq(KafkaTopics.BLOCK_SERVICES), eq(SUBSCRIBER), block.capture());
        assertThat(block.getValue().reason()).isEqualTo(ServiceBlockEvent.Reason.INSUFFICIENT_FUNDS);
        verify(deduplicator).markCompleted(EVENT_ID);
    }

    /** Проверяет отклонение невалидного события до проверки отметки об обработке. */
    @Test
    void rejectsInvalidEventBeforeDeduplication() {
        CdrEvent invalid = new CdrEvent(null, SUBSCRIBER, "79001112233", "79002223344",
                Instant.parse("2026-01-01T10:00:00Z"), 60, DEFAULT_TARIFF_CODE);

        assertThatThrownBy(() -> service.process(invalid))
                .isInstanceOf(ConstraintViolationException.class);

        verifyNoInteractions(deduplicator, tariffs, calculator, balances, replication);
    }

    @Test
    void rejectsDurationAboveMaximumBeforeDeduplication() {
        CdrEvent invalid = new CdrEvent(EVENT_ID, SUBSCRIBER, "79001112233", "79002223344",
                Instant.parse("2026-01-01T10:00:00Z"), 86401, DEFAULT_TARIFF_CODE);

        assertThatThrownBy(() -> service.process(invalid))
                .isInstanceOf(ConstraintViolationException.class);

        verifyNoInteractions(deduplicator, tariffs, calculator, balances, replication);
    }
}
