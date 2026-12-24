package ru.example.cdr.kafka;

import java.time.Instant;
import java.util.UUID;

/** Представляет уведомление о блокировке услуг с данными события, баланса и требуемой суммы. */
public record ServiceBlockEvent(UUID eventId, String subscriberId, Reason reason, long balanceMinor,
                                long requiredMinor, Instant occurredAt) {

    /** Перечисляет причины блокировки услуг абонента. */
    public enum Reason {
        OVERDRAFT,
        INSUFFICIENT_FUNDS
    }
}
