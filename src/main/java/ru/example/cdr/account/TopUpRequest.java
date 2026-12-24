package ru.example.cdr.account;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import ru.example.cdr.domain.Money;

/** Содержит сумму пополнения счёта в минимальных единицах валюты. */
public record TopUpRequest(@NotNull @Positive @Max(Money.MAX_EXACT_MINOR) Long amountMinor) {
}
