package ru.example.cdr.persistence;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import ru.example.cdr.replication.CallWrite;
import ru.example.cdr.replication.LedgerWrite;

import java.sql.Timestamp;
import java.util.UUID;

/** Записывает сведения о звонках, операции журнала и балансы счетов через JDBC. */
@Repository
public class BillingWriteRepository {

    private final JdbcTemplate jdbc;

    /** Инициализирует репозиторий JDBC-клиентом. */
    public BillingWriteRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Добавляет запись о звонке и сообщает, была ли создана новая строка. */
    public boolean insertCall(CallWrite write) {
        var event = write.event();
        return jdbc.update("""
                INSERT INTO call_record (id, event_id, subscriber_id, caller_number, callee_number, started_at,
                    duration_seconds, billed_seconds, tariff_code, amount_minor, balance_after_minor, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (event_id) DO NOTHING
                """, UUID.randomUUID(), event.eventId(), event.subscriberId(), event.callerNumber(), event.calleeNumber(),
                Timestamp.from(event.startedAt()), event.durationSeconds(), write.billedSeconds(), write.tariffCode(),
                write.amountMinor(), write.balanceMinor(), write.status().name(), Timestamp.from(write.createdAt())) == 1;
    }

    /** Добавляет операцию в журнал и сообщает, была ли создана новая строка. */
    public boolean insertLedger(LedgerWrite write) {
        return jdbc.update("""
                INSERT INTO ledger_entry (event_id, subscriber_id, entry_type, amount_minor,
                                          balance_after_minor, seq_no, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (event_id, entry_type) DO NOTHING
                """, write.eventId(), write.subscriberId(), write.type().name(), write.deltaMinor(),
                write.balanceMinor(), write.sequence(), Timestamp.from(write.createdAt())) == 1;
    }

    /** Создаёт счёт с нулевым балансом, если счёта абонента ещё нет. */
    public void ensureAccount(String subscriberId) {
        jdbc.update("""
                INSERT INTO account (subscriber_id, balance_minor, last_seq, created_at, updated_at)
                VALUES (?, 0, 0, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                ON CONFLICT DO NOTHING
                """, subscriberId);
    }

    /**
     * Создаёт счёт или обновляет его баланс по операции с более новым порядковым номером.
     * Условие last_seq < EXCLUDED.last_seq не даёт опоздавшей асинхронной записи
     * откатить баланс к более старому значению.
     */
    public void syncAccountBalance(String subscriberId, long balanceMinor, long sequence) {
        jdbc.update("""
                INSERT INTO account (subscriber_id, balance_minor, last_seq, created_at, updated_at)
                VALUES (?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                ON CONFLICT (subscriber_id) DO UPDATE SET balance_minor = EXCLUDED.balance_minor,
                    last_seq = EXCLUDED.last_seq, updated_at = EXCLUDED.updated_at
                WHERE account.last_seq < EXCLUDED.last_seq
                """, subscriberId, balanceMinor, sequence);
    }
}
