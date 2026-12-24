package ru.example.cdr.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ru.example.cdr.config.GeneratorProperties;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/** По расписанию формирует и публикует синтетические события о звонках в Kafka. */
@Component
@ConditionalOnProperty(prefix = "app.generator", name = "enabled", havingValue = "true")
public class CdrEventGenerator {

    private static final Logger log = LoggerFactory.getLogger(CdrEventGenerator.class);

    private final KafkaTemplate<String, Object> kafka;
    private final GeneratorProperties properties;

    /** Инициализирует генератор клиентом Kafka и настройками. */
    public CdrEventGenerator(KafkaTemplate<String, Object> kafka, GeneratorProperties properties) {
        this.kafka = kafka;
        this.properties = properties;
    }

    /** Формирует и отправляет синтетическое событие о звонке в Kafka. */
    @Scheduled(fixedDelayString = "${app.generator.interval-ms:2000}")
    public void generate() {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        String subscriber = properties.subscribers().get(random.nextInt(properties.subscribers().size()));
        int duration = random.nextInt(5, 601);
        var event = new CdrEvent(UUID.randomUUID(), subscriber, subscriber,
                "79" + random.nextInt(100_000_000, 1_000_000_000), Instant.now().minusSeconds(duration), duration,
                random.nextInt(4) == 0 ? "BUSINESS" : "DEFAULT");
        kafka.send(KafkaTopics.CDR_EVENTS, subscriber, event).whenComplete((result, exception) -> {
            if (exception != null) {
                log.warn("Failed to publish generated CDR: eventId={}", event.eventId(), exception);
            }
        });
    }
}
