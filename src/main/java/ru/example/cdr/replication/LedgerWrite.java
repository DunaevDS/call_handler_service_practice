package ru.example.cdr.replication;

import ru.example.cdr.domain.LedgerEntryType;

import java.time.Instant;
import java.util.UUID;

/** Содержит данные операции по счёту для записи в журнал. */
public record LedgerWrite(UUID eventId, String subscriberId, LedgerEntryType type, long deltaMinor,
                          long balanceMinor, long sequence, Instant createdAt) {
}
