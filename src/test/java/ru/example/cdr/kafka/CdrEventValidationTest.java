package ru.example.cdr.kafka;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Проверяет валидацию длительности звонка во входном событии. */
class CdrEventValidationTest {

    private final Validator validator = Validation.buildDefaultValidatorFactory().getValidator();

    private static CdrEvent event(Integer durationSeconds) {
        return new CdrEvent(UUID.fromString("5d1b0f52-8c4f-4d2a-9a0e-1f6a2c9d3b71"), "79001112233",
                "79001112233", "79002223344", Instant.parse("2026-01-01T10:00:00Z"), durationSeconds, "DEFAULT");
    }

    @Test
    void acceptsDurationAtUpperBound() {
        assertThat(validator.validate(event(86400))).isEmpty();
    }

    @Test
    void rejectsNullDuration() {
        Set<ConstraintViolation<CdrEvent>> violations = validator.validate(event(null));

        assertThat(violations).extracting(violation -> violation.getPropertyPath().toString())
                .contains("durationSeconds");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1, 86401})
    void rejectsDurationOutsideAllowedRange(int durationSeconds) {
        Set<ConstraintViolation<CdrEvent>> violations = validator.validate(event(durationSeconds));

        assertThat(violations).extracting(violation -> violation.getPropertyPath().toString())
                .contains("durationSeconds");
    }
}
