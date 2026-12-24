package ru.example.cdr.account;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;
import jakarta.validation.constraints.Size;
import ru.example.cdr.domain.Money;

/** Содержит идентификатор абонента и баланс для создания или обновления счёта. */
public record AccountRequest(@NotBlank @Size(max = 32) String subscriberId,
                             @NotNull @PositiveOrZero @Max(Money.MAX_EXACT_MINOR) Long initialBalanceMinor) {
}
