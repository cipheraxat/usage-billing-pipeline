-- usage_events: raw event log for reconciliation
CREATE TABLE IF NOT EXISTS usage_events (
    id          BIGSERIAL PRIMARY KEY,
    event_id    TEXT UNIQUE NOT NULL,
    user_id     TEXT NOT NULL,
    event_type  TEXT NOT NULL,
    quantity    NUMERIC NOT NULL DEFAULT 0,
    timestamp   BIGINT NOT NULL,
    metadata    JSONB DEFAULT '{}',
    created_at  TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_usage_events_user   ON usage_events (user_id);
CREATE INDEX idx_usage_events_type   ON usage_events (event_type);
CREATE INDEX idx_usage_events_ts     ON usage_events (timestamp);

-- billing_records: aggregated totals keyed by (user, period, type)
CREATE TABLE IF NOT EXISTS billing_records (
    id              BIGSERIAL PRIMARY KEY,
    user_id         TEXT NOT NULL,
    period          TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    total_quantity  NUMERIC NOT NULL DEFAULT 0,
    record_count    INT NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (user_id, period, event_type)
);

-- outbox: transactional outbox for exactly-once downstream publishing
CREATE TABLE IF NOT EXISTS outbox (
    id              BIGSERIAL PRIMARY KEY,
    aggregate_type  TEXT NOT NULL,
    aggregate_id    TEXT NOT NULL,
    payload         JSONB NOT NULL,
    published       BOOLEAN DEFAULT FALSE,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_outbox_unpublished ON outbox (published) WHERE published = FALSE;

-- dead_letter_queue: poisoned messages for manual inspection
CREATE TABLE IF NOT EXISTS dead_letter_queue (
    id          BIGSERIAL PRIMARY KEY,
    topic       TEXT NOT NULL,
    partition   INT NOT NULL,
    offset_val  BIGINT NOT NULL,
    key         TEXT,
    value       BYTEA,
    error       TEXT,
    created_at  TIMESTAMPTZ DEFAULT NOW()
);
