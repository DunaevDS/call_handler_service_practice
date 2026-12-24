package ru.example.cdr.billing;

/** Содержит код тарифа, тарифицируемую длительность и рассчитанную стоимость звонка. */
public record ChargeQuote(String tariffCode, int billedSeconds, long amountMinor) {
}
