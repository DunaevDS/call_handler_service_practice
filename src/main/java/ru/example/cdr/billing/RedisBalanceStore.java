package ru.example.cdr.billing;

import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;
import ru.example.cdr.config.BillingProperties;
import ru.example.cdr.persistence.Account;
import ru.example.cdr.persistence.AccountRepository;
import ru.example.cdr.persistence.BillingWriteRepository;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Хранит балансы и результаты списаний в Redis; применяет списания и пополнения.
 * Баланс — в Redis, а не в PostgreSQL, ради низкой задержки real-time списаний;
 * проверка overdraft, списание и запись результата объединены в один Lua-скрипт,
 * чтобы исключить гонку между чтением и изменением баланса.
 */
@Component
public class RedisBalanceStore {

    private static final String SEQUENCE_KEY = "cdr:balance-seq";
    private static final String MONEY_OVERFLOW = "Balance arithmetic outside exact integer range";
    private static final RedisScript<List> APPLY_DELTA = RedisScript.of(
            new ClassPathResource("redis/apply-delta.lua"), List.class);

    private final StringRedisTemplate redis;
    private final AccountRepository accounts;
    private final BillingWriteRepository writes;
    private final BillingProperties properties;

    /** Инициализирует хранилище клиентом Redis, репозиториями и настройками тарификации. */
    public RedisBalanceStore(StringRedisTemplate redis, AccountRepository accounts, BillingWriteRepository writes,
                             BillingProperties properties) {
        this.redis = redis;
        this.accounts = accounts;
        this.writes = writes;
        this.properties = properties;
    }

    /** Читает текущий баланс абонента из Redis. */
    public Optional<Long> read(String subscriberId) {
        return Optional.ofNullable(redis.opsForValue().get(balanceKey(subscriberId))).map(Long::valueOf);
    }

    /** Читает сохранённый результат списания по идентификатору события. */
    public Optional<ChargeResult> findCharge(UUID eventId) {
        List<String> stored = redis.opsForList().range(resultKey(eventId), 0, -1);
        if (stored == null || stored.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(chargeResult(stored));
    }

    /** Применяет списание в Redis с учётом лимита овердрафта и возвращает результат тарификации. */
    public ChargeResult charge(String subscriberId, UUID eventId, ChargeQuote quote) {
        Snapshot fallback = snapshotIfNeeded(subscriberId);
        List<?> stored = execute(List.of(balanceKey(subscriberId), SEQUENCE_KEY, resultKey(eventId)),
                Long.toString(-quote.amountMinor()), Long.toString(fallback.balanceMinor()),
                Long.toString(properties.overdraftLimitMinor()), Long.toString(fallback.lastSeq()), "delta",
                Long.toString(EventDeduplicator.TTL.toMillis()), quote.tariffCode(),
                Integer.toString(quote.billedSeconds()), Long.toString(quote.amountMinor()));
        return stored.size() == 3 ? new ChargeResult(mutation(stored), quote) : chargeResult(stored);
    }

    /** Зачисляет сумму пополнения и возвращает результат изменения баланса. */
    public Mutation topUp(String subscriberId, long amountMinor, Account account) {
        return mutation(execute(List.of(balanceKey(subscriberId), SEQUENCE_KEY), Long.toString(amountMinor),
                Long.toString(account.getBalanceMinor()), Long.toString(properties.overdraftLimitMinor()),
                Long.toString(account.getLastSeq()), "topup"));
    }

    /** Устанавливает заданный баланс и возвращает результат изменения. */
    public Mutation reset(String subscriberId, long balanceMinor, long lastSeq) {
        return mutation(execute(List.of(balanceKey(subscriberId), SEQUENCE_KEY), Long.toString(balanceMinor),
                "0", "0", Long.toString(lastSeq), "reset"));
    }

    /** Загружает баланс и номер операции из базы при отсутствии ключей в Redis; при необходимости создаёт счёт. */
    private Snapshot snapshotIfNeeded(String subscriberId) {
        if (Boolean.TRUE.equals(redis.hasKey(balanceKey(subscriberId)))
                && Boolean.TRUE.equals(redis.hasKey(SEQUENCE_KEY))) {
            return new Snapshot(0, 0);
        }
        var account = accounts.findById(subscriberId);
        long globalMax = accounts.maxLastSeq();
        return account.map(saved -> new Snapshot(saved.getBalanceMinor(), Math.max(saved.getLastSeq(), globalMax)))
                .orElseGet(() -> {
                    writes.ensureAccount(subscriberId);
                    return new Snapshot(0, globalMax);
                });
    }

    private List<?> execute(List<String> keys, String... args) {
        try {
            return Objects.requireNonNull(redis.execute(APPLY_DELTA, keys, (Object[]) args));
        } catch (DataAccessException exception) {
            Throwable root = exception.getMostSpecificCause();
            if (root.getMessage() != null && root.getMessage().contains(MONEY_OVERFLOW)) {
                throw new IllegalArgumentException("Баланс выходит за поддерживаемый диапазон", exception);
            }
            throw exception;
        }
    }

    private ChargeResult chargeResult(List<?> values) {
        return new ChargeResult(mutation(values), new ChargeQuote(values.get(3).toString(),
                Integer.parseInt(values.get(4).toString()), Long.parseLong(values.get(5).toString())));
    }

    private Mutation mutation(List<?> values) {
        return new Mutation(Long.parseLong(values.get(0).toString()), "1".equals(values.get(1).toString()),
                Long.parseLong(values.get(2).toString()));
    }

    private String balanceKey(String subscriberId) {
        return "cdr:balance:" + subscriberId;
    }

    private String resultKey(UUID eventId) {
        return "cdr:event-result:" + eventId;
    }

    /** Содержит итоговый баланс, признак применения и порядковый номер операции. */
    public record Mutation(long balanceMinor, boolean applied, long sequence) {
    }

    /** Объединяет результат изменения баланса и рассчитанную стоимость звонка. */
    public record ChargeResult(Mutation mutation, ChargeQuote quote) {
    }

    /** Содержит исходный баланс и номер последней операции. */
    private record Snapshot(long balanceMinor, long lastSeq) {
    }
}
