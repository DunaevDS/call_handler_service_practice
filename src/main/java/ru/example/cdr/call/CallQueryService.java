package ru.example.cdr.call;

import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import ru.example.cdr.persistence.CallRecordRepository;

import java.util.List;

/** Загружает последние записи о звонках с необязательным фильтром по абоненту. */
@Service
public class CallQueryService {

    private static final Sort RECENT_FIRST = Sort.by(Sort.Direction.DESC, "createdAt", "id");

    private final CallRecordRepository calls;

    /** Инициализирует сервис репозиторием записей о звонках. */
    public CallQueryService(CallRecordRepository calls) {
        this.calls = calls;
    }

    /** Выбирает последние записи с учётом лимита и необязательного идентификатора абонента. */
    public List<CallView> recent(String subscriberId, int limit) {
        var page = PageRequest.of(0, limit, RECENT_FIRST);
        var records = subscriberId == null
                ? calls.findAllBy(page)
                : calls.findBySubscriberId(subscriberId, page);
        return records.stream().map(CallView::from).toList();
    }
}
