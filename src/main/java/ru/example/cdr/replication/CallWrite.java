package ru.example.cdr.replication;

import ru.example.cdr.domain.CallStatus;
import ru.example.cdr.kafka.CdrEvent;

import java.time.Instant;

/** Содержит сведения о звонке и его тарификации для записи в базу данных. */
public record CallWrite(CdrEvent event, String tariffCode, int billedSeconds, long amountMinor,
                        long balanceMinor, long sequence, CallStatus status, Instant createdAt) {
}
