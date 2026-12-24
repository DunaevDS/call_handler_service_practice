package ru.example.cdr.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;

import java.time.Instant;

/** Представляет JPA-сущность счёта абонента с балансом и номером последней операции. */
@Entity
@Table(name = "account")
public class Account {

    @Id
    @Column(name = "subscriber_id", length = 32)
    private String subscriberId;
    @Column(name = "balance_minor", nullable = false)
    private long balanceMinor;
    @Column(name = "last_seq", nullable = false)
    private long lastSeq;
    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;
    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected Account() {
    }

    /** Заполняет время создания и обновления счёта перед первой записью. */
    @PrePersist
    void setCreatedAt() {
        createdAt = Instant.now();
        updatedAt = createdAt;
    }

    /** Обновляет время изменения счёта перед сохранением. */
    @PreUpdate
    void setUpdatedAt() {
        updatedAt = Instant.now();
    }

    public long getBalanceMinor() {
        return balanceMinor;
    }

    public long getLastSeq() {
        return lastSeq;
    }
}
