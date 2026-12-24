package ru.example.cdr.config;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.PositiveOrZero;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;
import ru.example.cdr.domain.Money;

/** Содержит настройки тарификации, включая лимит овердрафта. */
@Validated
@ConfigurationProperties("app.billing")
public record BillingProperties(
        @DefaultValue("5000") @PositiveOrZero @Max(Money.MAX_EXACT_MINOR) long overdraftLimitMinor) {
}
