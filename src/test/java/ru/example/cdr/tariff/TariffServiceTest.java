package ru.example.cdr.tariff;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.domain.Sort;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;
import ru.example.cdr.persistence.Tariff;
import ru.example.cdr.persistence.TariffRepository;
import ru.example.cdr.web.ResourceNotFoundException;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Проверяет получение, сохранение и кеширование тарифов. */
class TariffServiceTest {

    private final TariffRepository repository = mock(TariffRepository.class);
    private final TransactionTemplate transactions = mock(TransactionTemplate.class);
    private final TariffService service = new TariffService(repository, transactions);

    @BeforeEach
    void executeTransactionalCallbacks() {
        when(transactions.execute(any())).thenAnswer(invocation -> {
            TransactionCallback<?> callback = invocation.getArgument(0);
            return callback.doInTransaction(null);
        });
    }

    private static Tariff tariff(String code, long price, int increment, boolean active) {
        Tariff tariff = mock(Tariff.class);
        when(tariff.getCode()).thenReturn(code);
        when(tariff.getName()).thenReturn(code + " name");
        when(tariff.getPricePerMinuteMinor()).thenReturn(price);
        when(tariff.getBillingIncrementSeconds()).thenReturn(increment);
        when(tariff.getCurrency()).thenReturn("RUB");
        when(tariff.isActive()).thenReturn(active);
        return tariff;
    }

    @Test
    void listMapsEntitiesToViews() {
        Tariff business = tariff("BUSINESS", 500, 60, true);
        Tariff standard = tariff("DEFAULT", 200, 60, true);
        when(repository.findAll(any(Sort.class))).thenReturn(List.of(business, standard));

        List<TariffView> views = service.list();

        assertThat(views).hasSize(2);
        assertThat(views.get(0).code()).isEqualTo("BUSINESS");
        assertThat(views.get(0).pricePerMinuteMinor()).isEqualTo(500);
        assertThat(views.get(1).code()).isEqualTo("DEFAULT");
    }

    @Test
    void getMapsAllFields() {
        Tariff standard = tariff("DEFAULT", 200, 60, true);
        when(repository.findByCode("DEFAULT")).thenReturn(Optional.of(standard));

        TariffView view = service.get("DEFAULT");

        assertThat(view).isEqualTo(new TariffView("DEFAULT", "DEFAULT name", 200, 60, "RUB", true));
    }

    @Test
    void getThrowsWhenTariffMissing() {
        when(repository.findByCode("NOPE")).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.get("NOPE")).isInstanceOf(ResourceNotFoundException.class);
    }

    @Test
    void forChargeCachesTariffAfterFirstLookup() {
        Tariff standard = tariff("DEFAULT", 200, 60, true);
        when(repository.findByCode("DEFAULT")).thenReturn(Optional.of(standard));

        assertThat(service.forCharge("DEFAULT").pricePerMinuteMinor()).isEqualTo(200);
        assertThat(service.forCharge("DEFAULT").pricePerMinuteMinor()).isEqualTo(200);

        verify(repository, times(1)).findByCode("DEFAULT");
    }

    @Test
    void forChargeFallsBackToDefaultTariff() {
        Tariff standard = tariff("DEFAULT", 200, 60, true);
        when(repository.findByCode("DEFAULT")).thenReturn(Optional.of(standard));

        assertThat(service.forCharge(null).code()).isEqualTo("DEFAULT");
        assertThat(service.forCharge("   ").code()).isEqualTo("DEFAULT");

        verify(repository, times(1)).findByCode("DEFAULT");
    }

    @Test
    void forChargeThrowsForUnknownTariff() {
        when(repository.findByCode("UNKNOWN")).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.forCharge("UNKNOWN")).isInstanceOf(ResourceNotFoundException.class);
    }

    @Test
    void forChargeRejectsInactiveTariff() {
        Tariff disabled = tariff("DISABLED", 100, 60, false);
        when(repository.findByCode("DISABLED")).thenReturn(Optional.of(disabled));

        assertThatThrownBy(() -> service.forCharge("DISABLED")).isInstanceOf(IllegalArgumentException.class);
    }

    /** Проверяет доступность обновлённой стоимости в кеше после сохранения тарифа. */
    @Test
    void upsertStoresTariffAndRefreshesCache() {
        Tariff initial = tariff("DEFAULT", 200, 60, true);
        when(repository.findByCode("DEFAULT")).thenReturn(Optional.of(initial));
        assertThat(service.forCharge("DEFAULT").pricePerMinuteMinor()).isEqualTo(200);

        Tariff updated = tariff("DEFAULT", 900, 30, true);
        when(repository.findByCode("DEFAULT")).thenReturn(Optional.of(updated));
        TariffView saved = service.upsert(new TariffRequest("DEFAULT", "Default", 900L, 30, "RUB", null));

        assertThat(saved.pricePerMinuteMinor()).isEqualTo(900);
        verify(repository).upsert("DEFAULT", "Default", 900L, 30, "RUB", true);
        assertThat(service.forCharge("DEFAULT").pricePerMinuteMinor()).isEqualTo(900);
        verify(repository, times(2)).findByCode("DEFAULT");
    }

    @Test
    void upsertWithInactiveFlagDisablesTariffInCache() {
        Tariff disabled = tariff("DEFAULT", 200, 60, false);
        when(repository.findByCode("DEFAULT")).thenReturn(Optional.of(disabled));

        service.upsert(new TariffRequest("DEFAULT", "Default", 200L, 60, "RUB", false));

        verify(repository).upsert(eq("DEFAULT"), eq("Default"), eq(200L), eq(60), eq("RUB"), eq(false));
        assertThatThrownBy(() -> service.forCharge("DEFAULT")).isInstanceOf(IllegalArgumentException.class);
        verify(repository, times(1)).findByCode("DEFAULT");
    }

    /** Проверяет чтение обновлённого тарифа после полной перезагрузки кеша. */
    @Test
    void reloadReplacesCacheSnapshot() {
        Tariff first = tariff("DEFAULT", 100, 60, true);
        when(repository.findAll()).thenReturn(List.of(first));
        service.reload();
        assertThat(service.forCharge("DEFAULT").pricePerMinuteMinor()).isEqualTo(100);

        Tariff second = tariff("DEFAULT", 700, 60, true);
        when(repository.findAll()).thenReturn(List.of(second));
        service.reload();

        assertThat(service.forCharge("DEFAULT").pricePerMinuteMinor()).isEqualTo(700);
        verify(repository, never()).findByCode(anyString());
    }
}
