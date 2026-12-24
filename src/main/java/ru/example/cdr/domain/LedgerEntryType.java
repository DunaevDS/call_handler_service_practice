package ru.example.cdr.domain;

/** Перечисляет виды операций в журнале счёта: списание и пополнение. */
public enum LedgerEntryType {
    CHARGE,
    TOP_UP
}
