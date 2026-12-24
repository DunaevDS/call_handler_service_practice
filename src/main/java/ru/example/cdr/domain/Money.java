package ru.example.cdr.domain;

/** Определяет границу точного представления денежных сумм. */
public final class Money {

    // Максимальная сумма в минимальных единицах валюты.
    public static final long MAX_EXACT_MINOR = 9_007_199_254_740_991L;

    private Money() {
    }
}
