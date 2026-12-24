package ru.example.cdr.account;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;
import ru.example.cdr.billing.RedisBalanceStore;
import ru.example.cdr.domain.LedgerEntryType;
import ru.example.cdr.persistence.Account;
import ru.example.cdr.persistence.AccountRepository;
import ru.example.cdr.persistence.BillingWriteRepository;
import ru.example.cdr.replication.BillingReplicationService;
import ru.example.cdr.replication.LedgerWrite;
import ru.example.cdr.web.ResourceNotFoundException;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;

/** Управляет счетами абонентов: устанавливает, читает и пополняет баланс. */
@Service
public class AccountService {

    private static final Logger log = LoggerFactory.getLogger(AccountService.class);

    private final AccountRepository accounts;
    private final BillingWriteRepository writes;
    private final RedisBalanceStore balances;
    private final BillingReplicationService replication;

    /** Инициализирует сервис счетов хранилищами и сервисом репликации. */
    public AccountService(AccountRepository accounts, BillingWriteRepository writes,
                          RedisBalanceStore balances, BillingReplicationService replication) {
        this.accounts = accounts;
        this.writes = writes;
        this.balances = balances;
        this.replication = replication;
    }

    /** Устанавливает указанный баланс в Redis и синхронизирует счёт в базе данных. */
    public AccountView upsert(AccountRequest request) {
        String subscriberId = request.subscriberId();
        long lastSeq = accounts.findById(subscriberId).map(Account::getLastSeq).orElse(0L);
        var reset = balances.reset(subscriberId, request.initialBalanceMinor(), lastSeq);
        writes.syncAccountBalance(subscriberId, reset.balanceMinor(), reset.sequence());
        return new AccountView(subscriberId, reset.balanceMinor());
    }

    /** Читает баланс абонента из Redis или базы данных. */
    public AccountView get(String subscriberId) {
        Optional<Long> redisBalance;
        try {
            redisBalance = balances.read(subscriberId);
        } catch (DataAccessException exception) {
            log.warn("Redis balance unavailable; using PostgreSQL snapshot", exception);
            redisBalance = Optional.empty();
        }
        return new AccountView(subscriberId, redisBalance.orElseGet(() -> requireAccount(subscriberId).getBalanceMinor()));
    }

    /** Пополняет баланс и передаёт запись операции сервису репликации. */
    public AccountView topUp(String subscriberId, TopUpRequest request) {
        var result = balances.topUp(subscriberId, request.amountMinor(), requireAccount(subscriberId));
        LedgerWrite write = new LedgerWrite(UUID.randomUUID(), subscriberId, LedgerEntryType.TOP_UP,
                request.amountMinor(), result.balanceMinor(), result.sequence(), Instant.now());
        try {
            replication.replicateTopUp(write);
        } catch (RejectedExecutionException exception) {
            log.error("Top-up replication not accepted: eventId={}", write.eventId(), exception);
        }
        return new AccountView(subscriberId, result.balanceMinor());
    }

    private Account requireAccount(String subscriberId) {
        return accounts.findById(subscriberId)
                .orElseThrow(() -> new ResourceNotFoundException("Счёт не найден"));
    }
}
