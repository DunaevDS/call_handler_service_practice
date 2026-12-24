package ru.example.cdr.domain;

/** Перечисляет результаты тарификации звонка: списание, списание с овердрафтом и отказ. */
public enum CallStatus {
    CHARGED,
    CHARGED_OVERDRAFT,
    REJECTED_INSUFFICIENT_FUNDS
}
