package ru.example.cdr.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaProducerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.util.backoff.FixedBackOff;
import ru.example.cdr.kafka.KafkaTopics;

/**
 * Настраивает топики Kafka, обработку ошибок слушателя и сериализацию сообщений.
 * JSON без type headers (принимаем сообщения от любых продюсеров); после ретраев
 * сообщение уходит в DLT с исходными байтами, чтобы ошибку можно было разобрать вручную;
 * партиционирование по ключу subscriberId сохраняет порядок событий одного абонента.
 */
@Configuration(proxyBeanMethods = false)
public class KafkaConfig {

    /** Описывает топик входных событий о звонках. */
    @Bean
    NewTopic cdrEvents() {
        return TopicBuilder.name(KafkaTopics.CDR_EVENTS).partitions(3).build();
    }

    /** Описывает топик уведомлений о блокировке услуг. */
    @Bean
    NewTopic blockServices() {
        return TopicBuilder.name(KafkaTopics.BLOCK_SERVICES).partitions(3).build();
    }

    /** Описывает топик событий звонков, обработанных с ошибкой. */
    @Bean
    NewTopic cdrEventsDlt() {
        return TopicBuilder.name(KafkaTopics.CDR_DLT).partitions(3).build();
    }

    /** Настраивает повторные попытки обработки сообщений и отправку в DLT. */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, Object> kafka) {
        var recoverer = new DeadLetterPublishingRecoverer(kafka,
                (record, exception) -> new TopicPartition(KafkaTopics.CDR_DLT, -1));
        recoverer.setFailIfSendResultIsError(true);
        return new DefaultErrorHandler(recoverer, new FixedBackOff(1_000, 2));
    }

    /** Регистрирует сериализатор значений Kafka, сохраняющий исходные массивы байтов. */
    @Bean
    DefaultKafkaProducerFactoryCustomizer dltPayloadSerializer() {
        return KafkaConfig::configureSerializer;
    }

    private static <V> void configureSerializer(DefaultKafkaProducerFactory<?, V> factory) {
        factory.setValueSerializerSupplier(() -> new JacksonJsonSerializer<V>() {
            /** Передаёт массивы байтов без преобразования, остальные значения сериализует в JSON. */
            @Override
            public byte[] serialize(String topic, Headers headers, V value) {
                // Сохранение исходных байт сообщения в DLT при ошибке десериализации.
                return value instanceof byte[] bytes ? bytes : super.serialize(topic, headers, value);
            }
        });
    }
}
