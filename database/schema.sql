CREATE TABLE IF NOT EXISTS processed_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    user_id TEXT,
    service TEXT,
    status TEXT,
    event_timestamp TIMESTAMPTZ,
    processed_timestamp TIMESTAMPTZ,
    worker_id TEXT,
    category TEXT,
    severity TEXT,
    amount NUMERIC(14, 2),
    latency_ms DOUBLE PRECISION,
    source_partition INTEGER,
    source_offset BIGINT,
    details JSONB,
    processing_time_ms DOUBLE PRECISION,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_processed_events_timestamp
    ON processed_events (event_timestamp);

CREATE INDEX IF NOT EXISTS idx_processed_events_type
    ON processed_events (event_type);

CREATE INDEX IF NOT EXISTS idx_processed_events_worker
    ON processed_events (worker_id);


CREATE TABLE IF NOT EXISTS worker_stats (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    worker_id TEXT NOT NULL,
    events_processed BIGINT NOT NULL DEFAULT 0,
    events_failed BIGINT NOT NULL DEFAULT 0,
    avg_processing_time_ms DOUBLE PRECISION,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_worker_stats_worker_time
    ON worker_stats (worker_id, recorded_at DESC);


-- Additional fields for worker heartbeat monitoring.
ALTER TABLE worker_stats
    ADD COLUMN IF NOT EXISTS host TEXT,
    ADD COLUMN IF NOT EXISTS pid INTEGER,
    ADD COLUMN IF NOT EXISTS status TEXT,
    ADD COLUMN IF NOT EXISTS partitions INTEGER[],
    ADD COLUMN IF NOT EXISTS error_count BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS cpu_percent DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS rss_mb DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS started_at TIMESTAMPTZ;


CREATE TABLE IF NOT EXISTS experiment_results (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    experiment_name TEXT NOT NULL,
    configuration JSONB NOT NULL DEFAULT '{}'::jsonb,
    metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_experiment_results_name_time
    ON experiment_results (experiment_name, recorded_at DESC);
CREATE INDEX IF NOT EXISTS idx_processed_events_ingested ON processed_events (ingested_at);
