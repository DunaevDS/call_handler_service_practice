package ru.example.cdr.kafka;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;

import java.time.Instant;
import java.util.UUID;

/** Представляет входное событие о звонке с данными абонента, длительностью и кодом тарифа. */
public record CdrEvent(@NotNull UUID eventId,
                       @NotBlank @Size(max = 32) String subscriberId,
                       @NotBlank @Size(max = 32) String callerNumber,
                       @NotBlank @Size(max = 32) String calleeNumber,
                       @NotNull Instant startedAt,
                       @NotNull @Positive @Max(86400) Integer durationSeconds,
                       @Size(max = 32) String tariffCode) {
}
