package ru.example.cdr.persistence;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

/** Предоставляет JPA-доступ к счетам и номерам операций. */
public interface AccountRepository extends JpaRepository<Account, String> {

    /** Возвращает максимальный номер последней операции по счетам или ноль при отсутствии счетов. */
    @Query("select coalesce(max(a.lastSeq), 0) from Account a")
    long maxLastSeq();
}
