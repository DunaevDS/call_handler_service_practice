package ru.example.cdr.persistence;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Optional;

/** Предоставляет JPA-доступ к тарифам и запись тарифа по коду. */
public interface TariffRepository extends JpaRepository<Tariff, Long> {

    /** Ищет тариф по коду. */
    Optional<Tariff> findByCode(String code);

    /** Создаёт тариф или обновляет его параметры по коду. */
    @Modifying
    @Query(value = """
            INSERT INTO tariff (code, name, price_per_minute_minor, billing_increment_seconds,
                                currency, active, created_at, updated_at)
            VALUES (:code, :name, :price, :increment, :currency, :active, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            ON CONFLICT (code) DO UPDATE SET name = EXCLUDED.name,
                price_per_minute_minor = EXCLUDED.price_per_minute_minor,
                billing_increment_seconds = EXCLUDED.billing_increment_seconds,
                currency = EXCLUDED.currency, active = EXCLUDED.active, updated_at = EXCLUDED.updated_at
            """, nativeQuery = true)
    void upsert(@Param("code") String code, @Param("name") String name, @Param("price") long price,
                @Param("increment") int increment, @Param("currency") String currency, @Param("active") boolean active);
}
