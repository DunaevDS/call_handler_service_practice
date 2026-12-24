package ru.example.cdr.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;

import java.time.Instant;

/** Представляет JPA-сущность тарифа с ценой, шагом тарификации и признаком активности. */
@Entity
@Table(name = "tariff")
public class Tariff {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    @Column(nullable = false, unique = true, length = 32)
    private String code;
    @Column(nullable = false, length = 128)
    private String name;
    @Column(name = "price_per_minute_minor", nullable = false)
    private long pricePerMinuteMinor;
    @Column(name = "billing_increment_seconds", nullable = false)
    private int billingIncrementSeconds;
    @Column(nullable = false, length = 3)
    private String currency;
    @Column(nullable = false)
    private boolean active;
    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;
    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected Tariff() {
    }

    /** Заполняет время создания и обновления тарифа перед первой записью. */
    @PrePersist
    void setCreatedAt() {
        createdAt = Instant.now();
        updatedAt = createdAt;
    }

    /** Обновляет время изменения тарифа перед сохранением. */
    @PreUpdate
    void setUpdatedAt() {
        updatedAt = Instant.now();
    }

    public String getCode() { return code; }
    public String getName() { return name; }
    public long getPricePerMinuteMinor() { return pricePerMinuteMinor; }
    public int getBillingIncrementSeconds() { return billingIncrementSeconds; }
    public String getCurrency() { return currency; }
    public boolean isActive() { return active; }
}
