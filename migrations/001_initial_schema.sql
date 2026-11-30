CREATE TABLE IF NOT EXISTS requests (
    request_id UUID PRIMARY KEY,
    payload JSONB NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS provider_attempts (
    id BIGSERIAL PRIMARY KEY,
    request_id UUID NOT NULL REFERENCES requests(request_id),
    provider VARCHAR(20) NOT NULL,
    attempt_number SMALLINT NOT NULL,
    status VARCHAR(30) NOT NULL,
    status_code INTEGER,
    latency_ms DOUBLE PRECISION,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_provider_attempt
        UNIQUE (request_id, attempt_number)
);

CREATE TABLE IF NOT EXISTS responses (
    request_id UUID PRIMARY KEY REFERENCES requests(request_id),
    provider VARCHAR(20),
    response_payload JSONB,
    success BOOLEAN NOT NULL,
    status_code INTEGER,
    total_latency_ms DOUBLE PRECISION,
    completed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id UUID PRIMARY KEY,
    event_type VARCHAR(50) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_requests_received_at
    ON requests(received_at);

CREATE INDEX IF NOT EXISTS idx_provider_attempts_request_id
    ON provider_attempts(request_id);

CREATE INDEX IF NOT EXISTS idx_provider_attempts_created_at
    ON provider_attempts(created_at);

CREATE INDEX IF NOT EXISTS idx_responses_completed_at
    ON responses(completed_at);
