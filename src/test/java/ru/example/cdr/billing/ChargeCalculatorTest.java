package ru.example.cdr.billing;

import org.junit.jupiter.api.Test;
import ru.example.cdr.domain.Money;
import ru.example.cdr.tariff.TariffView;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Проверяет расчёт длительности и стоимости звонков, округление и граничные значения. */
class ChargeCalculatorTest {

    private final ChargeCalculator calculator = new ChargeCalculator();

    private static TariffView tariff(String code, long pricePerMinuteMinor, int increment) {
        return new TariffView(code, "Test tariff", pricePerMinuteMinor, increment, "RUB", true);
    }

    @Test
    void zeroDurationProducesZeroCharge() {
        ChargeQuote quote = calculator.calculate(0, tariff("DEFAULT", 200, 60));

        assertThat(quote.billedSeconds()).isZero();
        assertThat(quote.amountMinor()).isZero();
        assertThat(quote.tariffCode()).isEqualTo("DEFAULT");
    }

    @Test
    void fiftyNineSecondsRoundsUpToOneMinute() {
        ChargeQuote quote = calculator.calculate(59, tariff("DEFAULT", 200, 60));

        assertThat(quote.billedSeconds()).isEqualTo(60);
        assertThat(quote.amountMinor()).isEqualTo(200);
    }

    @Test
    void exactlyOneMinuteIsBilledAsOneMinute() {
        ChargeQuote quote = calculator.calculate(60, tariff("DEFAULT", 200, 60));

        assertThat(quote.billedSeconds()).isEqualTo(60);
        assertThat(quote.amountMinor()).isEqualTo(200);
    }

    @Test
    void sixtyOneSecondsRoundsUpToTwoMinutes() {
        ChargeQuote quote = calculator.calculate(61, tariff("DEFAULT", 200, 60));

        assertThat(quote.billedSeconds()).isEqualTo(120);
        assertThat(quote.amountMinor()).isEqualTo(400);
    }

    @Test
    void thirtySecondIncrementRoundsToFullIncrements() {
        ChargeQuote quote = calculator.calculate(125, tariff("BUSINESS", 200, 30));

        assertThat(quote.billedSeconds()).isEqualTo(150);
        assertThat(quote.amountMinor()).isEqualTo(500);
    }

    @Test
    void oneSecondIncrementBillsEachSecond() {
        ChargeQuote quote = calculator.calculate(125, tariff("PRECISE", 200, 1));

        assertThat(quote.billedSeconds()).isEqualTo(125);
        assertThat(quote.amountMinor()).isEqualTo(417);
    }

    /** Проверяет округление суммы на границе половины минимальной денежной единицы. */
    @Test
    void amountIsRoundedHalfUp() {
        assertThat(calculator.calculate(29, tariff("CENT", 1, 1)).amountMinor()).isZero();
        assertThat(calculator.calculate(30, tariff("CENT", 1, 1)).amountMinor()).isEqualTo(1);
        assertThat(calculator.calculate(1, tariff("CENT", 1, 30)).amountMinor()).isEqualTo(1);
    }

    @Test
    void zeroPriceProducesZeroAmountButKeepsBilledSeconds() {
        ChargeQuote quote = calculator.calculate(61, tariff("FREE", 0, 60));

        assertThat(quote.billedSeconds()).isEqualTo(120);
        assertThat(quote.amountMinor()).isZero();
    }

    @Test
    void amountAtExactMoneyLimitIsAccepted() {
        ChargeQuote quote = calculator.calculate(60, tariff("MAX", Money.MAX_EXACT_MINOR, 60));

        assertThat(quote.amountMinor()).isEqualTo(Money.MAX_EXACT_MINOR);
    }

    @Test
    void amountAboveMoneyLimitIsRejected() {
        assertThatThrownBy(() -> calculator.calculate(120, tariff("MAX", Money.MAX_EXACT_MINOR, 60)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void negativeDurationIsBilledAsZero() {
        ChargeQuote quote = calculator.calculate(-10, tariff("DEFAULT", 200, 60));

        assertThat(quote.billedSeconds()).isZero();
        assertThat(quote.amountMinor()).isZero();
    }

    @Test
    void zeroIncrementIsRejected() {
        // Проверка отклонения расчёта с нулевым шагом тарификации.
        assertThatThrownBy(() -> calculator.calculate(60, tariff("BROKEN", 100, 0)))
                .isInstanceOf(ArithmeticException.class);
    }

    /** Проверяет отклонение расчёта при превышении диапазона тарифицируемой длительности. */
    @Test
    void billedSecondsOverflowIsRejected() {
        assertThatThrownBy(() -> calculator.calculate(Integer.MAX_VALUE, tariff("DEFAULT", 200, 60)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Тарифицируемая длительность");
    }

    @Test
    void largeBillingIncrementOverflowIsRejected() {
        assertThatThrownBy(() -> calculator.calculate(Integer.MAX_VALUE, tariff("HOURLY", 200, 3600)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Тарифицируемая длительность");
    }
}
