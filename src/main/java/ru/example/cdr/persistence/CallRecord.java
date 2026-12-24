package ru.example.cdr.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.hibernate.annotations.Immutable;
import ru.example.cdr.domain.CallStatus;

import java.time.Instant;
import java.util.UUID;

/** Представляет неизменяемую JPA-сущность обработанного звонка и результата его тарификации. */
@Entity
@Immutable
@Table(name = "call_record")
public class CallRecord {

    @Id
    private UUID id;
    @Column(name = "event_id", nullable = false, unique = true)
    private UUID eventId;
    @Column(name = "subscriber_id", nullable = false, length = 32)
    private String subscriberId;
    @Column(name = "caller_number", nullable = false, length = 32)
    private String callerNumber;
    @Column(name = "callee_number", nullable = false, length = 32)
    private String calleeNumber;
    @Column(name = "started_at", nullable = false)
    private Instant startedAt;
    @Column(name = "duration_seconds", nullable = false)
    private int durationSeconds;
    @Column(name = "billed_seconds", nullable = false)
    private int billedSeconds;
    @Column(name = "tariff_code", nullable = false, length = 32)
    private String tariffCode;
    @Column(name = "amount_minor", nullable = false)
    private long amountMinor;
    @Column(name = "balance_after_minor", nullable = false)
    private long balanceAfterMinor;
    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    private CallStatus status;
    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    protected CallRecord() {
    }

    public UUID getId() { return id; }
    public UUID getEventId() { return eventId; }
    public String getSubscriberId() { return subscriberId; }
    public String getCallerNumber() { return callerNumber; }
    public String getCalleeNumber() { return calleeNumber; }
    public Instant getStartedAt() { return startedAt; }
    public int getDurationSeconds() { return durationSeconds; }
    public int getBilledSeconds() { return billedSeconds; }
    public String getTariffCode() { return tariffCode; }
    public long getAmountMinor() { return amountMinor; }
    public long getBalanceAfterMinor() { return balanceAfterMinor; }
    public CallStatus getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
}
