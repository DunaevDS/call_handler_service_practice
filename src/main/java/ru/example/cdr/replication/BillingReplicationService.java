package ru.example.cdr.replication;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import ru.example.cdr.domain.LedgerEntryType;
import ru.example.cdr.persistence.BillingWriteRepository;

import java.util.UUID;

/**
 * Асинхронно сохраняет обработанные звонки и операции по счетам в базе данных.
 * Запись в PostgreSQL вынесена из горячего пути (списание уже прошло в Redis), чтобы
 * consumer не ждал БД; повторные попытки и идемпотентность реализованы на уровне SQL (ON CONFLICT),
 * а порядок применения баланса защищён seq_no.
 */
@Service
public class BillingReplicationService {

    private static final Logger log = LoggerFactory.getLogger(BillingReplicationService.class);
    private static final int MAX_ATTEMPTS = 3;

    private final TransactionTemplate transactions;
    private final BillingWriteRepository writes;

    /** Инициализирует сервис репозиторием записи и шаблоном транзакций. */
    public BillingReplicationService(TransactionTemplate transactions, BillingWriteRepository writes) {
        this.transactions = transactions;
        this.writes = writes;
    }

    /** Асинхронно записывает звонок и связанную с ним операцию по счёту. */
    @Async("replicationExecutor")
    public void replicateCall(CallWrite call) {
        UUID eventId = call.event().eventId();
        retry(eventId, () -> {
            if (writes.insertCall(call)) {
                writeLedger(new LedgerWrite(eventId, call.event().subscriberId(), LedgerEntryType.CHARGE,
                        -call.amountMinor(), call.balanceMinor(), call.sequence(), call.createdAt()));
            }
        });
    }

    /** Асинхронно записывает пополнение в журнал и синхронизирует баланс счёта. */
    @Async("replicationExecutor")
    public void replicateTopUp(LedgerWrite write) {
        retry(write.eventId(), () -> writeLedger(write));
    }

    /** Записывает операцию и синхронизирует баланс для новой записи с положительным номером операции. */
    private void writeLedger(LedgerWrite write) {
        if (writes.insertLedger(write) && write.sequence() > 0) {
            writes.syncAccountBalance(write.subscriberId(), write.balanceMinor(), write.sequence());
        }
    }

    /** Выполняет запись в транзакции и повторяет попытку при ошибке. */
    private void retry(UUID eventId, Runnable write) {
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            try {
                transactions.executeWithoutResult(status -> write.run());
                return;
            } catch (RuntimeException exception) {
                if (attempt == MAX_ATTEMPTS) {
                    log.error("Replication failed: eventId={}, attempts={}", eventId, attempt, exception);
                } else {
                    log.warn("Replication failed: eventId={}, attempt={}/{}", eventId, attempt, MAX_ATTEMPTS, exception);
                    if (!pause(attempt * 100L)) {
                        log.error("Replication interrupted: eventId={}", eventId);
                        return;
                    }
                }
            }
        }
    }

    private boolean pause(long delayMillis) {
        try {
            Thread.sleep(delayMillis);
            return true;
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
