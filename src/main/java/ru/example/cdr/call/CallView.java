package ru.example.cdr.call;

import ru.example.cdr.domain.CallStatus;
import ru.example.cdr.persistence.CallRecord;

import java.time.Instant;
import java.util.UUID;

/** Представляет данные звонка и результат его тарификации в ответе API. */
public record CallView(UUID id, UUID eventId, String subscriberId, String callerNumber, String calleeNumber,
                       Instant startedAt, int durationSeconds, int billedSeconds, String tariffCode, long amountMinor,
                       long balanceAfterMinor, CallStatus status, Instant createdAt) {

    /** Преобразует запись о звонке в представление для ответа API. */
    static CallView from(CallRecord record) {
        return new CallView(record.getId(), record.getEventId(), record.getSubscriberId(), record.getCallerNumber(),
                record.getCalleeNumber(), record.getStartedAt(), record.getDurationSeconds(), record.getBilledSeconds(),
                record.getTariffCode(), record.getAmountMinor(), record.getBalanceAfterMinor(), record.getStatus(),
                record.getCreatedAt());
    }
}
