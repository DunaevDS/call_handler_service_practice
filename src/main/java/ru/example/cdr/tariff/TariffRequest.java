package ru.example.cdr.tariff;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;
import jakarta.validation.constraints.Size;
import ru.example.cdr.domain.Money;

/** Содержит параметры создания или обновления тарифа. */
public record TariffRequest(
        @NotBlank @Size(max = 32) String code,
        @NotBlank @Size(max = 128) String name,
        @NotNull @PositiveOrZero @Max(Money.MAX_EXACT_MINOR) Long pricePerMinuteMinor,
        @NotNull @Positive @Max(3600) Integer billingIncrementSeconds,
        @NotNull @Pattern(regexp = "RUB", message = "Поддерживается только RUB") String currency,
        Boolean active) {
}
