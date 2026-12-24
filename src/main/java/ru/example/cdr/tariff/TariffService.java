package ru.example.cdr.tariff;

import org.springframework.data.domain.Sort;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import ru.example.cdr.persistence.TariffRepository;
import ru.example.cdr.web.ResourceNotFoundException;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Управляет тарифами и обслуживает кеш тарифов для расчёта стоимости звонков.
 * Тарифы меняются редко, поэтому читаются из in-memory кэша (горячий путь не ходит в БД);
 * upsert обновляет кэш сразу, а периодический reload раз в минуту подхватывает внешние правки.
 */
@Service
public class TariffService {

    private static final String DEFAULT_CODE = "DEFAULT";

    private final TariffRepository repository;
    private final TransactionTemplate transactions;
    private volatile ConcurrentHashMap<String, TariffView> cache = new ConcurrentHashMap<>();

    /** Инициализирует сервис репозиторием тарифов и шаблоном транзакций. */
    public TariffService(TariffRepository repository, TransactionTemplate transactions) {
        this.repository = repository;
        this.transactions = transactions;
    }

    /** Возвращает тарифы в порядке их кодов. */
    public List<TariffView> list() {
        return repository.findAll(Sort.by("code")).stream().map(TariffView::from).toList();
    }

    /** Загружает тариф по коду из базы данных. */
    public TariffView get(String code) {
        return repository.findByCode(code).map(TariffView::from)
                .orElseThrow(() -> new ResourceNotFoundException("Тариф не найден: " + code));
    }

    /** Сохраняет тариф и обновляет соответствующую запись в кеше. */
    public synchronized TariffView upsert(TariffRequest request) {
        TariffView saved = Objects.requireNonNull(transactions.execute(status -> {
            repository.upsert(request.code(), request.name(), request.pricePerMinuteMinor(),
                    request.billingIncrementSeconds(), request.currency(), !Boolean.FALSE.equals(request.active()));
            return get(request.code());
        }));
        cache.put(saved.code(), saved);
        return saved;
    }

    /** Возвращает активный тариф для расчёта; при пустом коде использует тариф по умолчанию. */
    public TariffView forCharge(String requestedCode) {
        String code = requestedCode == null || requestedCode.isBlank() ? DEFAULT_CODE : requestedCode;
        TariffView tariff = cache.get(code);
        if (tariff == null) {
            tariff = loadMissing(code);
        }
        if (!tariff.active()) {
            throw new IllegalArgumentException("Тариф неактивен: " + code);
        }
        return tariff;
    }

    private synchronized TariffView loadMissing(String code) {
        return cache.computeIfAbsent(code, this::get);
    }

    /** Перезагружает кеш тарифов из базы данных. */
    @Scheduled(fixedDelay = 60_000)
    public synchronized void reload() {
        var snapshot = new ConcurrentHashMap<String, TariffView>();
        repository.findAll().forEach(entity -> snapshot.put(entity.getCode(), TariffView.from(entity)));
        cache = snapshot;
    }
}
