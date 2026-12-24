package ru.example.cdr;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import ru.example.cdr.account.AccountView;
import ru.example.cdr.call.CallView;
import ru.example.cdr.domain.CallStatus;
import ru.example.cdr.kafka.CdrEvent;
import ru.example.cdr.kafka.KafkaTopics;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Сквозной тест: Kafka -> расчёт -> PostgreSQL (Flyway/JPA) -> Redis -> REST/Actuator.
 * Реальные PostgreSQL/Redis/Kafka в Testcontainers вместо моков, чтобы проверять Lua-скрипт,
 * ON CONFLICT и сериализацию Kafka; disabledWithoutDocker пропускает тест без Docker локально.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers(disabledWithoutDocker = true)
class CdrProcessorIntegrationTest {

    private static final String DEFAULT_TARIFF = "DEFAULT";
    private static final String BUSINESS_TARIFF = "BUSINESS";
    private static final Duration CONTAINER_DATA_TIMEOUT = Duration.ofSeconds(60);

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @DynamicPropertySource
    static void registerContainerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
    }

    @Autowired
    private KafkaTemplate<String, Object> kafka;
    @Autowired
    private JdbcTemplate jdbc;
    @Autowired
    private StringRedisTemplate redis;
    @LocalServerPort
    private int port;

    private RestClient client;

    @BeforeEach
    void createRestClient() {
        client = RestClient.create("http://localhost:" + port);
    }

    @Test
    void chargesCallAndPersistsItWithinBalance() {
        String subscriber = uniqueSubscriber();
        createAccount(subscriber, 1000L);
        UUID eventId = UUID.randomUUID();

        sendEvent(eventId, subscriber, 60, DEFAULT_TARIFF);
        awaitCallRecord(eventId);

        Map<String, Object> row = callRecord(eventId);
        assertThat(row.get("status")).isEqualTo(CallStatus.CHARGED.name());
        assertThat(number(row, "amount_minor")).isEqualTo(200L);
        assertThat(number(row, "balance_after_minor")).isEqualTo(800L);
        assertThat(number(row, "billed_seconds")).isEqualTo(60L);
        assertThat(row.get("tariff_code")).isEqualTo(DEFAULT_TARIFF);
        assertThat(redisBalance(subscriber)).isEqualTo("800");
    }

    @Test
    void publishesOverdraftBlockEventWhenBalanceGoesNegative() {
        String subscriber = uniqueSubscriber();
        createAccount(subscriber, 100L);
        UUID eventId = UUID.randomUUID();

        try (KafkaConsumer<String, String> consumer = blockEventsConsumer()) {
            consumer.subscribe(List.of(KafkaTopics.BLOCK_SERVICES));

            sendEvent(eventId, subscriber, 60, DEFAULT_TARIFF);
            awaitCallRecord(eventId);

            ConsumerRecord<String, String> record = awaitBlockEvent(consumer, subscriber, CONTAINER_DATA_TIMEOUT);
            assertThat(record.key()).isEqualTo(subscriber);
            assertThat(record.value()).contains("\"reason\"").contains("OVERDRAFT").contains(subscriber);
        }

        Map<String, Object> row = callRecord(eventId);
        assertThat(row.get("status")).isEqualTo(CallStatus.CHARGED_OVERDRAFT.name());
        assertThat(number(row, "amount_minor")).isEqualTo(200L);
        assertThat(number(row, "balance_after_minor")).isEqualTo(-100L);
        assertThat(redisBalance(subscriber)).isEqualTo("-100");
    }

    @Test
    void rejectsCallWhenOverdraftLimitIsExceeded() {
        String subscriber = uniqueSubscriber();
        createAccount(subscriber, 100L);
        UUID eventId = UUID.randomUUID();

        try (KafkaConsumer<String, String> consumer = blockEventsConsumer()) {
            consumer.subscribe(List.of(KafkaTopics.BLOCK_SERVICES));

            // BUSINESS: 500 копеек/минуту, 720 секунд = 6000 копеек, лимит овердрафта 5000
            sendEvent(eventId, subscriber, 720, BUSINESS_TARIFF);
            awaitCallRecord(eventId);

            ConsumerRecord<String, String> record = awaitBlockEvent(consumer, subscriber, CONTAINER_DATA_TIMEOUT);
            assertThat(record.key()).isEqualTo(subscriber);
            assertThat(record.value()).contains("INSUFFICIENT_FUNDS").contains(subscriber);
        }

        Map<String, Object> row = callRecord(eventId);
        assertThat(row.get("status")).isEqualTo(CallStatus.REJECTED_INSUFFICIENT_FUNDS.name());
        assertThat(number(row, "amount_minor")).isZero();
        assertThat(number(row, "balance_after_minor")).isEqualTo(100L);
        assertThat(number(row, "billed_seconds")).isEqualTo(720L);
        assertThat(redisBalance(subscriber)).isEqualTo("100");
    }

    /** Проверяет отсутствие повторного списания при повторной доставке события с тем же идентификатором. */
    @Test
    void ignoresDuplicateEventIdWithoutSecondCharge() {
        String subscriber = uniqueSubscriber();
        createAccount(subscriber, 1000L);
        UUID eventId = UUID.randomUUID();

        sendEvent(eventId, subscriber, 60, DEFAULT_TARIFF);
        awaitCallRecord(eventId);
        assertThat(redisBalance(subscriber)).isEqualTo("800");

        // Повторная отправка события и маркерного события с тем же ключом.
        UUID markerEventId = UUID.randomUUID();
        sendEvent(eventId, subscriber, 60, DEFAULT_TARIFF);
        sendEvent(markerEventId, subscriber, 60, DEFAULT_TARIFF);
        awaitCallRecord(markerEventId);

        assertThat(countCalls(eventId)).isEqualTo(1);
        assertThat(countLedger(eventId)).isEqualTo(1);
        assertThat(number(callRecord(markerEventId), "balance_after_minor")).isEqualTo(600L);
        assertThat(redisBalance(subscriber)).isEqualTo("600");
    }

    @Test
    void exposesAccountsTopUpAndCallsOverRest() {
        String subscriber = uniqueSubscriber();

        AccountView created = createAccount(subscriber, 1000L);
        assertThat(created.subscriberId()).isEqualTo(subscriber);
        assertThat(created.balanceMinor()).isEqualTo(1000L);

        AccountView read = client.get().uri("/api/accounts/{id}", subscriber)
                .retrieve().body(AccountView.class);
        assertThat(read).isNotNull();
        assertThat(read.balanceMinor()).isEqualTo(1000L);

        AccountView toppedUp = client.post().uri("/api/accounts/{id}/top-up", subscriber)
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("amountMinor", 500L))
                .retrieve().body(AccountView.class);
        assertThat(toppedUp).isNotNull();
        assertThat(toppedUp.balanceMinor()).isEqualTo(1500L);

        await().atMost(CONTAINER_DATA_TIMEOUT).pollInterval(Duration.ofMillis(200)).untilAsserted(() ->
                assertThat(jdbc.queryForObject("SELECT balance_minor FROM account WHERE subscriber_id = ?",
                        Long.class, subscriber)).isEqualTo(1500L));

        UUID eventId = UUID.randomUUID();
        sendEvent(eventId, subscriber, 60, DEFAULT_TARIFF);
        awaitCallRecord(eventId);

        List<CallView> calls = client.get()
                .uri("/api/calls?subscriberId={id}", subscriber)
                .retrieve()
                .body(new ParameterizedTypeReference<List<CallView>>() {
                });

        assertThat(calls).isNotNull().hasSize(1);
        CallView call = calls.get(0);
        assertThat(call.eventId()).isEqualTo(eventId);
        assertThat(call.subscriberId()).isEqualTo(subscriber);
        assertThat(call.status()).isEqualTo(CallStatus.CHARGED);
        assertThat(call.amountMinor()).isEqualTo(200L);
        assertThat(call.billedSeconds()).isEqualTo(60);
        assertThat(call.tariffCode()).isEqualTo(DEFAULT_TARIFF);
    }

    @Test
    void appliesFlywayMigrationsAndExposesHealth() {
        Integer migrations = jdbc.queryForObject(
                "SELECT count(*) FROM flyway_schema_history WHERE success", Integer.class);
        assertThat(migrations).isNotNull().isGreaterThanOrEqualTo(3);

        Integer v3Applied = jdbc.queryForObject(
                "SELECT count(*) FROM flyway_schema_history WHERE version = '3' AND success", Integer.class);
        assertThat(v3Applied).isEqualTo(1);

        Integer rubConstraint = jdbc.queryForObject(
                "SELECT count(*) FROM pg_constraint WHERE conname = 'tariff_currency_rub'", Integer.class);
        assertThat(rubConstraint).isEqualTo(1);

        List<String> tables = jdbc.queryForList(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'", String.class);
        assertThat(tables).contains("account", "call_record", "ledger_entry", "tariff");

        List<String> callColumns = jdbc.queryForList(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'call_record'", String.class);
        assertThat(callColumns).contains("event_id", "status", "amount_minor", "balance_after_minor");

        String health = client.get().uri("/actuator/health").retrieve().body(String.class);
        assertThat(health).isNotNull().contains("\"status\":\"UP\"");
    }

    @Test
    void rejectsTariffWithNonRubCurrency() {
        int usdStatus = client.post().uri("/api/tariffs")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("code", "USD_TEST", "name", "USD tariff", "pricePerMinuteMinor", 100L,
                        "billingIncrementSeconds", 60, "currency", "USD"))
                .exchange((request, response) -> response.getStatusCode().value());
        assertThat(usdStatus).isEqualTo(400);

        Integer created = jdbc.queryForObject(
                "SELECT count(*) FROM tariff WHERE code = 'USD_TEST'", Integer.class);
        assertThat(created).isZero();

        int tooLargeIncrement = client.post().uri("/api/tariffs")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("code", "LONG_INC", "name", "Long increment", "pricePerMinuteMinor", 100L,
                        "billingIncrementSeconds", 3601, "currency", "RUB"))
                .exchange((request, response) -> response.getStatusCode().value());
        assertThat(tooLargeIncrement).isEqualTo(400);
    }

    /** Проверяет создание счёта с нулевым балансом при отклонении звонка и последующее пополнение через REST. */
    @Test
    void createsAccountForUnknownSubscriberAndRejectsExpensiveCallConsistently() {
        String subscriber = uniqueSubscriber();
        UUID eventId = UUID.randomUUID();

        try (KafkaConsumer<String, String> consumer = blockEventsConsumer()) {
            consumer.subscribe(List.of(KafkaTopics.BLOCK_SERVICES));

            // BUSINESS: 500 копеек/минуту, 720 секунд = 6000 копеек, лимит овердрафта 5000
            sendEvent(eventId, subscriber, 720, BUSINESS_TARIFF);
            awaitCallRecord(eventId);

            ConsumerRecord<String, String> record = awaitBlockEvent(consumer, subscriber, CONTAINER_DATA_TIMEOUT);
            assertThat(record.key()).isEqualTo(subscriber);
            assertThat(record.value()).contains("INSUFFICIENT_FUNDS").contains(subscriber);
        }

        Map<String, Object> row = callRecord(eventId);
        assertThat(row.get("status")).isEqualTo(CallStatus.REJECTED_INSUFFICIENT_FUNDS.name());
        assertThat(number(row, "amount_minor")).isZero();
        assertThat(number(row, "balance_after_minor")).isZero();
        assertThat(redisBalance(subscriber)).isEqualTo("0");

        Integer accountCount = jdbc.queryForObject(
                "SELECT count(*) FROM account WHERE subscriber_id = ?", Integer.class, subscriber);
        assertThat(accountCount).isEqualTo(1);
        Long storedBalance = jdbc.queryForObject(
                "SELECT balance_minor FROM account WHERE subscriber_id = ?", Long.class, subscriber);
        assertThat(storedBalance).isZero();

        AccountView account = client.get().uri("/api/accounts/{id}", subscriber)
                .retrieve().body(AccountView.class);
        assertThat(account).isNotNull();
        assertThat(account.subscriberId()).isEqualTo(subscriber);
        assertThat(account.balanceMinor()).isZero();

        AccountView toppedUp = client.post().uri("/api/accounts/{id}/top-up", subscriber)
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("amountMinor", 500L))
                .retrieve().body(AccountView.class);
        assertThat(toppedUp).isNotNull();
        assertThat(toppedUp.balanceMinor()).isEqualTo(500L);

        AccountView afterTopUp = client.get().uri("/api/accounts/{id}", subscriber)
                .retrieve().body(AccountView.class);
        assertThat(afterTopUp).isNotNull();
        assertThat(afterTopUp.balanceMinor()).isEqualTo(500L);
    }

    @Test
    void returnsNotFoundForUnknownAccountAndRejectsInvalidPayload() {
        int unknown = client.get().uri("/api/accounts/{id}", uniqueSubscriber())
                .exchange((request, response) -> response.getStatusCode().value());
        assertThat(unknown).isEqualTo(404);

        int invalid = client.post().uri("/api/accounts")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("subscriberId", "", "initialBalanceMinor", -5))
                .exchange((request, response) -> response.getStatusCode().value());
        assertThat(invalid).isEqualTo(400);
    }

    private static String uniqueSubscriber() {
        return "t" + UUID.randomUUID().toString().replace("-", "").substring(0, 15);
    }

    private AccountView createAccount(String subscriberId, long initialBalanceMinor) {
        return client.post().uri("/api/accounts")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("subscriberId", subscriberId, "initialBalanceMinor", initialBalanceMinor))
                .retrieve().body(AccountView.class);
    }

    private void sendEvent(UUID eventId, String subscriberId, int durationSeconds, String tariffCode) {
        CdrEvent event = new CdrEvent(eventId, subscriberId, "79001112233", "79002223344",
                Instant.now().minusSeconds(durationSeconds), durationSeconds, tariffCode);
        kafka.send(KafkaTopics.CDR_EVENTS, subscriberId, event).join();
    }

    private void awaitCallRecord(UUID eventId) {
        await().atMost(CONTAINER_DATA_TIMEOUT).pollInterval(Duration.ofMillis(200)).untilAsserted(() ->
                assertThat(countCalls(eventId)).isEqualTo(1));
    }

    private int countCalls(UUID eventId) {
        Integer count = jdbc.queryForObject("SELECT count(*) FROM call_record WHERE event_id = ?",
                Integer.class, eventId);
        return count == null ? 0 : count;
    }

    private int countLedger(UUID eventId) {
        Integer count = jdbc.queryForObject("SELECT count(*) FROM ledger_entry WHERE event_id = ?",
                Integer.class, eventId);
        return count == null ? 0 : count;
    }

    private Map<String, Object> callRecord(UUID eventId) {
        return jdbc.queryForMap("""
                SELECT status, amount_minor, balance_after_minor, billed_seconds, tariff_code
                FROM call_record WHERE event_id = ?
                """, eventId);
    }

    private static long number(Map<String, Object> row, String column) {
        return ((Number) row.get(column)).longValue();
    }

    private String redisBalance(String subscriberId) {
        return redis.opsForValue().get("cdr:balance:" + subscriberId);
    }

    private static KafkaConsumer<String, String> blockEventsConsumer() {
        Map<String, Object> properties = new HashMap<>();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "block-services-test-" + UUID.randomUUID());
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        return new KafkaConsumer<>(properties);
    }

    private static ConsumerRecord<String, String> awaitBlockEvent(KafkaConsumer<String, String> consumer,
                                                                 String subscriberId, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
            for (ConsumerRecord<String, String> record : records) {
                if (subscriberId.equals(record.key())) {
                    return record;
                }
            }
        }
        throw new AssertionError("Не дождались события block-services для subscriberId=" + subscriberId);
    }
}
