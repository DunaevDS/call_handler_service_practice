package ru.example.cdr.call;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import ru.example.cdr.persistence.CallRecordRepository;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Проверяет фильтрацию, сортировку и ограничение списка последних звонков. */
class CallQueryServiceTest {

    private static final String SUBSCRIBER = "79001112233";
    private static final Sort RECENT_FIRST = Sort.by(Sort.Direction.DESC, "createdAt", "id");

    private final CallRecordRepository calls = mock(CallRecordRepository.class);
    private final CallQueryService service = new CallQueryService(calls);

    /** Проверяет параметры первой страницы и порядок сортировки в запросе без фильтра по абоненту. */
    @Test
    void recentWithoutSubscriberPassesLimitToFindAll() {
        when(calls.findAllBy(any(Pageable.class))).thenReturn(List.of());

        List<CallView> views = service.recent(null, 25);

        assertThat(views).isEmpty();
        ArgumentCaptor<Pageable> pageable = ArgumentCaptor.forClass(Pageable.class);
        verify(calls).findAllBy(pageable.capture());
        assertThat(pageable.getValue().getPageNumber()).isZero();
        assertThat(pageable.getValue().getPageSize()).isEqualTo(25);
        assertThat(pageable.getValue().getSort()).isEqualTo(RECENT_FIRST);
        verify(calls, never()).findBySubscriberId(any(), any());
    }

    @Test
    void recentWithSubscriberPassesLimitToSubscriberQuery() {
        when(calls.findBySubscriberId(eq(SUBSCRIBER), any(Pageable.class))).thenReturn(List.of());

        List<CallView> views = service.recent(SUBSCRIBER, 7);

        assertThat(views).isEmpty();
        ArgumentCaptor<Pageable> pageable = ArgumentCaptor.forClass(Pageable.class);
        verify(calls).findBySubscriberId(eq(SUBSCRIBER), pageable.capture());
        assertThat(pageable.getValue().getPageNumber()).isZero();
        assertThat(pageable.getValue().getPageSize()).isEqualTo(7);
        assertThat(pageable.getValue().getSort()).isEqualTo(RECENT_FIRST);
        verify(calls, never()).findAllBy(any());
    }
}
