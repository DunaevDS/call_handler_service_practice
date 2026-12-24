package ru.example.cdr.domain;

/**
 * Определяет границу точного представления денежных сумм.
 * Суммы хранятся в целых копейках (long/BIGINT), а не BigDecimal — для точной
 * арифметики без округления и совместимости с числами Lua; граница 2^53−1 — предел
 * точных целых в Lua-скрипте Redis.
 */
public final class Money {

    // Максимальная сумма в минимальных единицах валюты.
    public static final long MAX_EXACT_MINOR = 9_007_199_254_740_991L;

    private Money() {
    }
}
