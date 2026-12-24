package ru.example.cdr.config;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

import java.util.List;

/** Содержит настройки генератора CDR: признак включения, интервал и список абонентов. */
@Validated
@ConfigurationProperties("app.generator")
public record GeneratorProperties(boolean enabled, @DefaultValue("2000") @Positive long intervalMs,
                                  List<@NotBlank @Size(max = 32) String> subscribers) {

    /** Проверяет наличие абонентов при включённом генераторе. */
    @AssertTrue(message = "При включённом генераторе нужен хотя бы один subscriberId")
    public boolean isSubscriberConfigurationValid() {
        return !enabled || (subscribers != null && !subscribers.isEmpty());
    }
}
