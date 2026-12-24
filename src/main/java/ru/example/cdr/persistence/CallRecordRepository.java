package ru.example.cdr.persistence;

import org.springframework.data.domain.Pageable;
import org.springframework.data.repository.Repository;

import java.util.List;
import java.util.UUID;

/** Предоставляет постраничную выборку обработанных звонков. */
public interface CallRecordRepository extends Repository<CallRecord, UUID> {

    /** Выбирает записи о звонках абонента с заданными параметрами страницы. */
    List<CallRecord> findBySubscriberId(String subscriberId, Pageable pageable);

    /** Выбирает записи о звонках всех абонентов с заданными параметрами страницы. */
    List<CallRecord> findAllBy(Pageable pageable);
}
