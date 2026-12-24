package ru.example.cdr.billing;

import org.springframework.stereotype.Component;
import ru.example.cdr.domain.Money;
import ru.example.cdr.tariff.TariffView;

import java.math.BigDecimal;
import java.math.RoundingMode;

/** Рассчитывает тарифицируемую длительность и стоимость звонка. */
@Component
public class ChargeCalculator {

    /** Округляет длительность до шага тарификации и рассчитывает стоимость в минимальных единицах валюты. */
    public ChargeQuote calculate(int durationSeconds, TariffView tariff) {
        int increment = tariff.billingIncrementSeconds();
        long billedSeconds = Math.ceilDiv((long) durationSeconds, increment) * increment;
        if (billedSeconds > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Тарифицируемая длительность превышает допустимый диапазон");
        }
        int billedSecondsAsInt = Math.toIntExact(billedSeconds);
        BigDecimal amount = BigDecimal.valueOf(tariff.pricePerMinuteMinor())
                .multiply(BigDecimal.valueOf(billedSeconds))
                .divide(BigDecimal.valueOf(60), 0, RoundingMode.HALF_UP);
        if (amount.compareTo(BigDecimal.valueOf(Money.MAX_EXACT_MINOR)) > 0) {
            throw new IllegalArgumentException("Стоимость звонка превышает поддерживаемый диапазон");
        }
        return new ChargeQuote(tariff.code(), billedSecondsAsInt, amount.longValueExact());
    }
}
