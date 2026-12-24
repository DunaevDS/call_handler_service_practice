package ru.example.cdr.billing;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Проверяет чтение и запись отметок об обработке событий в Redis. */
@SuppressWarnings("unchecked")
class EventDeduplicatorTest {

    private static final UUID EVENT_ID = UUID.fromString("0b7d4e26-1f6d-4a1c-9a3b-6c6f4d2ee1a1");
    private static final String KEY = "cdr:event-done:" + EVENT_ID;

    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final ValueOperations<String, String> values = mock(ValueOperations.class);
    private final EventDeduplicator deduplicator = new EventDeduplicator(redis);

    @BeforeEach
    void setUp() {
        when(redis.opsForValue()).thenReturn(values);
    }

    @Test
    void isCompletedReturnsTrueWhenDoneKeyExists() {
        when(redis.hasKey(KEY)).thenReturn(true);

        assertThat(deduplicator.isCompleted(EVENT_ID)).isTrue();
    }

    @Test
    void isCompletedReturnsFalseWhenDoneKeyMissing() {
        when(redis.hasKey(KEY)).thenReturn(false);

        assertThat(deduplicator.isCompleted(EVENT_ID)).isFalse();
    }

    /** Проверяет трактовку ответа Redis без значения как отсутствия отметки. */
    @Test
    void isCompletedReturnsFalseWhenRedisReturnsNull() {
        when(redis.hasKey(KEY)).thenReturn(null);

        assertThat(deduplicator.isCompleted(EVENT_ID)).isFalse();
    }

    @Test
    void isCompletedPropagatesRedisFailure() {
        when(redis.hasKey(KEY)).thenThrow(new DataAccessResourceFailureException("redis down"));

        assertThatThrownBy(() -> deduplicator.isCompleted(EVENT_ID))
                .isInstanceOf(DataAccessResourceFailureException.class);
    }

    @Test
    void markCompletedStoresDoneKeyWithTtl() {
        deduplicator.markCompleted(EVENT_ID);

        verify(values).set(KEY, "1", EventDeduplicator.TTL);
        assertThat(EventDeduplicator.TTL).isEqualTo(Duration.ofHours(24));
    }

    @Test
    void markCompletedPropagatesRedisFailure() {
        org.mockito.Mockito.doThrow(new DataAccessResourceFailureException("redis down"))
                .when(values).set(eq(KEY), eq("1"), eq(EventDeduplicator.TTL));

        assertThatThrownBy(() -> deduplicator.markCompleted(EVENT_ID))
                .isInstanceOf(DataAccessResourceFailureException.class);
    }
}
