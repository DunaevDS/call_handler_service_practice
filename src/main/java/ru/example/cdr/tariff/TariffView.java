package ru.example.cdr.tariff;

import ru.example.cdr.persistence.Tariff;

/** Представляет параметры тарифа в ответе API и при расчёте стоимости звонка. */
public record TariffView(String code, String name, long pricePerMinuteMinor, int billingIncrementSeconds,
                         String currency, boolean active) {

    /** Преобразует JPA-сущность тарифа в представление параметров тарификации. */
    static TariffView from(Tariff tariff) {
        return new TariffView(tariff.getCode(), tariff.getName(), tariff.getPricePerMinuteMinor(),
                tariff.getBillingIncrementSeconds(), tariff.getCurrency(), tariff.isActive());
    }
}
