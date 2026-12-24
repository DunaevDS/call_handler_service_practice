package ru.example.cdr.billing;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.UUID;

/** Хранит в Redis отметки о завершённой обработке событий звонков. */
@Component
public class EventDeduplicator {

    static final Duration TTL = Duration.ofHours(24);

    private final StringRedisTemplate redis;

    /** Инициализирует компонент клиентом Redis. */
    public EventDeduplicator(StringRedisTemplate redis) {
        this.redis = redis;
    }

    /** Проверяет наличие отметки о завершённой обработке события. */
    boolean isCompleted(UUID eventId) {
        return Boolean.TRUE.equals(redis.hasKey(key(eventId)));
    }

    /** Записывает отметку о завершённой обработке события с ограниченным сроком действия. */
    void markCompleted(UUID eventId) {
        redis.opsForValue().set(key(eventId), "1", TTL);
    }

    private String key(UUID eventId) {
        return "cdr:event-done:" + eventId;
    }
}
