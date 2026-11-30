CREATE TABLE IF NOT EXISTS rounds (
    run_id VARCHAR,
    round VARCHAR,
    report VARCHAR NOT NULL,
    otel_enabled BOOLEAN NOT NULL,
    sample_rate DOUBLE,
    steady_start_ns BIGINT NOT NULL,
    steady_end_ns BIGINT NOT NULL,
    window_source VARCHAR NOT NULL,
    trace_status VARCHAR NOT NULL,
    span_file VARCHAR,
    span_count BIGINT,
    collector_before JSON,
    collector_after JSON,
    collector_counters_match_file BOOLEAN,
    app_log VARCHAR,
    agent_queue_dropped_spans_reported BIGINT,
    agent_export_error_log_lines BIGINT[],
    grant_tps DOUBLE,
    terminal_p99_ms DOUBLE,
    redemption_p99_ms DOUBLE,
    pending_last_minus_first DOUBLE,
    PRIMARY KEY (run_id, round)
);

ALTER TABLE rounds ADD COLUMN IF NOT EXISTS pending_growth_window_seconds INTEGER;
UPDATE rounds SET pending_growth_window_seconds = 10
WHERE pending_growth_window_seconds IS NULL AND pending_last_minus_first IS NOT NULL;

CREATE TABLE IF NOT EXISTS spans (
    run_id VARCHAR NOT NULL,
    round VARCHAR NOT NULL,
    trace_id VARCHAR NOT NULL,
    span_id VARCHAR NOT NULL,
    parent_span_id VARCHAR,
    name VARCHAR NOT NULL,
    kind INTEGER NOT NULL,
    scope VARCHAR,
    start_ns BIGINT NOT NULL,
    end_ns BIGINT NOT NULL,
    attributes JSON,
    resource_attributes JSON,
    links JSON,
    status JSON,
    CHECK (end_ns >= start_ns)
);

CREATE TABLE IF NOT EXISTS business_events (
    run_id VARCHAR NOT NULL,
    round VARCHAR NOT NULL,
    request_id VARCHAR NOT NULL,
    event VARCHAR NOT NULL,
    at_ns BIGINT NOT NULL,
    trace_id VARCHAR,
    span_id VARCHAR,
    app_log_line BIGINT NOT NULL,
    granted BOOLEAN
);

CREATE VIEW IF NOT EXISTS steady_spans AS
SELECT s.*, (s.end_ns - s.start_ns) / 1000000.0 AS duration_ms
FROM spans s
JOIN rounds r USING (run_id, round)
WHERE s.start_ns >= r.steady_start_ns AND s.start_ns < r.steady_end_ns;

CREATE VIEW IF NOT EXISTS voucherx_http AS
SELECT * FROM steady_spans
WHERE kind = 2 AND name IN (
    'POST /api/activities/{activityId}/claims',
    'POST /api/merchant/redemptions'
);
