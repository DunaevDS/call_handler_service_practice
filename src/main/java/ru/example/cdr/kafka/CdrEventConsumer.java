package ru.example.cdr.kafka;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.example.cdr.billing.CdrProcessingService;

/** Принимает события о звонках из Kafka и передаёт их сервису обработки. */
@Component
public class CdrEventConsumer {

    private final CdrProcessingService processing;

    /** Инициализирует слушатель сервисом обработки звонков. */
    public CdrEventConsumer(CdrProcessingService processing) {
        this.processing = processing;
    }

    /** Принимает событие о звонке и передаёт его на обработку. */
    @KafkaListener(topics = KafkaTopics.CDR_EVENTS, groupId = "cdr-processor",
            concurrency = "${spring.kafka.listener.concurrency:3}")
    public void consume(CdrEvent event) {
        processing.process(event);
    }
}
