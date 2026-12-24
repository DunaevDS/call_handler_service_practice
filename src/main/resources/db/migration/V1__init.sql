CREATE TABLE tariff (
    id BIGSERIAL PRIMARY KEY,
    code VARCHAR(32) NOT NULL UNIQUE,
    name VARCHAR(128) NOT NULL,
    price_per_minute_minor BIGINT NOT NULL CHECK (price_per_minute_minor >= 0),
    billing_increment_seconds INTEGER NOT NULL CHECK (billing_increment_seconds > 0),
    currency VARCHAR(3) NOT NULL,
    active BOOLEAN NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE account (
    subscriber_id VARCHAR(32) PRIMARY KEY,
    balance_minor BIGINT NOT NULL,
    last_seq BIGINT NOT NULL CHECK (last_seq >= 0),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE call_record (
    id UUID PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    subscriber_id VARCHAR(32) NOT NULL,
    caller_number VARCHAR(32) NOT NULL,
    callee_number VARCHAR(32) NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    duration_seconds INTEGER NOT NULL,
    billed_seconds INTEGER NOT NULL,
    tariff_code VARCHAR(32) NOT NULL,
    amount_minor BIGINT NOT NULL,
    balance_after_minor BIGINT NOT NULL,
    status VARCHAR(32) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX call_record_recent_idx ON call_record (created_at DESC, id DESC);
CREATE INDEX call_record_subscriber_recent_idx ON call_record (subscriber_id, created_at DESC, id DESC);

CREATE TABLE ledger_entry (
    id BIGSERIAL PRIMARY KEY,
    event_id UUID NOT NULL,
    subscriber_id VARCHAR(32) NOT NULL,
    entry_type VARCHAR(16) NOT NULL,
    amount_minor BIGINT NOT NULL,
    balance_after_minor BIGINT NOT NULL,
    seq_no BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    UNIQUE (event_id, entry_type)
);
