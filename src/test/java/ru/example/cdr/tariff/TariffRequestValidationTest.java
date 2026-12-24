package ru.example.cdr.tariff;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Проверяет валидацию валюты и шага тарификации в запросах на сохранение тарифа. */
class TariffRequestValidationTest {

    private final Validator validator = Validation.buildDefaultValidatorFactory().getValidator();

    @Test
    void acceptsValidRubTariff() {
        TariffRequest request = new TariffRequest("DEFAULT", "Default", 200L, 3600, "RUB", true);

        assertThat(validator.validate(request)).isEmpty();
    }

    @Test
    void rejectsNonRubCurrency() {
        TariffRequest request = new TariffRequest("USD", "Dollar", 200L, 60, "USD", true);

        Set<ConstraintViolation<TariffRequest>> violations = validator.validate(request);

        assertThat(violations).extracting(violation -> violation.getPropertyPath().toString())
                .contains("currency");
    }

    @Test
    void rejectsBillingIncrementAboveMaximum() {
        TariffRequest request = new TariffRequest("LONG", "Long increment", 200L, 3601, "RUB", true);

        Set<ConstraintViolation<TariffRequest>> violations = validator.validate(request);

        assertThat(violations).extracting(violation -> violation.getPropertyPath().toString())
                .contains("billingIncrementSeconds");
    }
}
