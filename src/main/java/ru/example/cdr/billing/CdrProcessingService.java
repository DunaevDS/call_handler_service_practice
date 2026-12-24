package ru.example.cdr.billing;

import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import ru.example.cdr.domain.CallStatus;
import ru.example.cdr.kafka.CdrEvent;
import ru.example.cdr.kafka.KafkaTopics;
import ru.example.cdr.kafka.ServiceBlockEvent;
import ru.example.cdr.replication.BillingReplicationService;
import ru.example.cdr.replication.CallWrite;
import ru.example.cdr.tariff.TariffService;

import java.time.Instant;

/** Обрабатывает события звонков: тарифицирует их, передаёт результаты на запись и публикует уведомления о блокировке. */
@Service
public class CdrProcessingService {

    private static final Logger log = LoggerFactory.getLogger(CdrProcessingService.class);

    private final Validator validator;
    private final EventDeduplicator deduplicator;
    private final TariffService tariffs;
    private final ChargeCalculator calculator;
    private final RedisBalanceStore balances;
    private final KafkaTemplate<String, Object> kafka;
    private final BillingReplicationService replication;

    /** Инициализирует сервис компонентами валидации, тарификации, репликации и публикации событий. */
    public CdrProcessingService(Validator validator, EventDeduplicator deduplicator, TariffService tariffs,
                                ChargeCalculator calculator, RedisBalanceStore balances, KafkaTemplate<String, Object> kafka,
                                BillingReplicationService replication) {
        this.validator = validator;
        this.deduplicator = deduplicator;
        this.tariffs = tariffs;
        this.calculator = calculator;
        this.balances = balances;
        this.kafka = kafka;
        this.replication = replication;
    }

    /**
     * Проверяет событие, пропускает события с отметкой об обработке и отмечает завершение.
     * Kafka даёт at-least-once, поэтому защита от повторного списания строится на
     * сохранённом результате в Redis (findCharge/charge), а отметка done — лишь ускоряет пропуск дублей.
     */
    public void process(CdrEvent event) {
        var violations = validator.validate(event);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations);
        }
        if (deduplicator.isCompleted(event.eventId())) {
            log.debug("Skipping duplicate CDR: eventId={}", event.eventId());
            return;
        }

        handle(event);
        deduplicator.markCompleted(event.eventId());
    }

    /** Получает результат списания, определяет статус звонка и передаёт данные на запись и публикацию. */
    private void handle(CdrEvent event) {
        log.info("Processing CDR: eventId={}", event.eventId());
        var result = balances.findCharge(event.eventId()).orElseGet(() -> {
            var tariff = tariffs.forCharge(event.tariffCode());
            return balances.charge(event.subscriberId(), event.eventId(), calculator.calculate(event.durationSeconds(), tariff));
        });
        var mutation = result.mutation();
        var quote = result.quote();
        CallStatus status;
        ServiceBlockEvent.Reason reason = null;
        if (!mutation.applied()) {
            status = CallStatus.REJECTED_INSUFFICIENT_FUNDS;
            reason = ServiceBlockEvent.Reason.INSUFFICIENT_FUNDS;
        } else if (mutation.balanceMinor() < 0) {
            status = CallStatus.CHARGED_OVERDRAFT;
            reason = ServiceBlockEvent.Reason.OVERDRAFT;
        } else {
            status = CallStatus.CHARGED;
        }

        long amount = mutation.applied() ? quote.amountMinor() : 0;
        Instant now = Instant.now();
        if (mutation.applied()) {
            log.info("CDR charged: eventId={}, amountMinor={}, balanceMinor={}", event.eventId(), amount, mutation.balanceMinor());
        }
        replication.replicateCall(new CallWrite(event, quote.tariffCode(), quote.billedSeconds(), amount,
                mutation.balanceMinor(), mutation.sequence(), status, now));
        if (reason != null) {
            var notification = new ServiceBlockEvent(event.eventId(), event.subscriberId(), reason,
                    mutation.balanceMinor(), quote.amountMinor(), now);
            kafka.send(KafkaTopics.BLOCK_SERVICES, event.subscriberId(), notification).join();
            log.info("Service blocked: eventId={}, reason={}, balanceMinor={}", event.eventId(), reason, mutation.balanceMinor());
        }
    }
}
