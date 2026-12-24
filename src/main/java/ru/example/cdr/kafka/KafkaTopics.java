package ru.example.cdr.kafka;

/** Содержит имена топиков Kafka для событий звонков, блокировок и ошибок обработки. */
public final class KafkaTopics {

    public static final String CDR_EVENTS = "cdr-events";
    public static final String BLOCK_SERVICES = "block-services";
    public static final String CDR_DLT = "cdr-events.DLT";

    private KafkaTopics() {
    }
}
