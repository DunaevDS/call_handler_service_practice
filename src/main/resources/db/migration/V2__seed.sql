INSERT INTO tariff (code, name, price_per_minute_minor, billing_increment_seconds, currency, active, created_at, updated_at)
VALUES ('DEFAULT', 'Default', 200, 60, 'RUB', TRUE, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
       ('BUSINESS', 'Business', 500, 60, 'RUB', TRUE, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);

INSERT INTO account (subscriber_id, balance_minor, last_seq, created_at, updated_at)
VALUES ('79001112233', 100000, 0, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
       ('79002223344', 100000, 0, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
       ('79003334455', 100000, 0, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);
