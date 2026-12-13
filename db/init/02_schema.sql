-- Multi-Schema Architecture for Integrated Weather & Air Quality Pipeline
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS clean;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS audit;

-- ==========================================
-- 1. RAW SCHEMA (Untouched Staging Layer)
-- ==========================================
CREATE TABLE IF NOT EXISTS raw.weather_events (
    raw_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    event_id TEXT,
    station_id TEXT,
    recorded_at_raw TEXT,
    temperature_raw TEXT,
    humidity_raw TEXT,
    wind_speed_raw TEXT,
    pm2_5_raw TEXT,
    pm10_raw TEXT,
    us_aqi_raw TEXT,
    raw_payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_raw_events_run ON raw.weather_events (run_id);
CREATE INDEX IF NOT EXISTS idx_raw_events_ingested ON raw.weather_events (ingested_at DESC);

-- ==========================================
-- 2. CLEAN SCHEMA (Metadata, Valid, Quarantine, Duplicates)
-- ==========================================
CREATE TABLE IF NOT EXISTS clean.cities (
    city_id TEXT PRIMARY KEY,
    city_name TEXT NOT NULL,
    province TEXT NOT NULL,
    timezone TEXT NOT NULL DEFAULT 'Asia/Jakarta'
);

CREATE TABLE IF NOT EXISTS clean.stations (
    station_id TEXT PRIMARY KEY,
    city_id TEXT NOT NULL REFERENCES clean.cities(city_id),
    station_name TEXT NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE INDEX IF NOT EXISTS idx_stations_city ON clean.stations (city_id);

CREATE TABLE IF NOT EXISTS clean.weather_readings (
    event_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    station_id TEXT NOT NULL REFERENCES clean.stations(station_id),
    city_id TEXT NOT NULL REFERENCES clean.cities(city_id),
    city_name TEXT NOT NULL,
    recorded_at_utc TIMESTAMPTZ NOT NULL,
    temperature_c DOUBLE PRECISION NOT NULL,
    humidity_pct DOUBLE PRECISION,
    wind_speed_kmh DOUBLE PRECISION,
    pm2_5 DOUBLE PRECISION,
    pm10 DOUBLE PRECISION,
    us_aqi INTEGER,
    is_suspect_outlier BOOLEAN NOT NULL DEFAULT FALSE,
    outlier_rule TEXT,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_clean_readings_station_time
    ON clean.weather_readings (station_id, recorded_at_utc DESC);
CREATE INDEX IF NOT EXISTS idx_clean_readings_city_time
    ON clean.weather_readings (city_id, recorded_at_utc DESC);
CREATE INDEX IF NOT EXISTS idx_clean_readings_source_time
    ON clean.weather_readings (source_mode, recorded_at_utc DESC);

CREATE TABLE IF NOT EXISTS clean.quarantine (
    quarantine_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    event_id TEXT,
    station_id TEXT,
    recorded_at_raw TEXT,
    temperature_raw TEXT,
    us_aqi_raw TEXT,
    reason_code TEXT NOT NULL,
    reason_detail TEXT NOT NULL,
    decided_at_step TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'ACTIVE',
    raw_payload JSONB NOT NULL,
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_quarantine_reason ON clean.quarantine (reason_code);
CREATE INDEX IF NOT EXISTS idx_quarantine_time ON clean.quarantine (quarantined_at DESC);

CREATE TABLE IF NOT EXISTS clean.duplicate_log (
    dup_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id TEXT NOT NULL,
    source_mode TEXT NOT NULL,
    event_id TEXT NOT NULL,
    station_id TEXT,
    has_conflict BOOLEAN NOT NULL DEFAULT FALSE,
    conflict_detail TEXT,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_duplicate_log_time ON clean.duplicate_log (detected_at DESC);

-- ==========================================
-- 3. ANALYTICS SCHEMA (Batch & Stream Serving Layer)
-- ==========================================
CREATE TABLE IF NOT EXISTS analytics.batch_daily_summary (
    summary_date_wib DATE NOT NULL,
    city_id TEXT NOT NULL REFERENCES clean.cities(city_id),
    city_name TEXT NOT NULL,
    reading_count INTEGER NOT NULL,
    outlier_count INTEGER NOT NULL,
    avg_temp_c DOUBLE PRECISION NOT NULL,
    min_temp_c DOUBLE PRECISION NOT NULL,
    max_temp_c DOUBLE PRECISION NOT NULL,
    avg_humidity_pct DOUBLE PRECISION,
    avg_pm2_5 DOUBLE PRECISION,
    avg_us_aqi DOUBLE PRECISION,
    max_us_aqi INTEGER,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (summary_date_wib, city_id)
);

CREATE TABLE IF NOT EXISTS analytics.stream_window_1m (
    window_start_utc TIMESTAMPTZ NOT NULL,
    window_end_utc TIMESTAMPTZ NOT NULL,
    city_id TEXT NOT NULL REFERENCES clean.cities(city_id),
    city_name TEXT NOT NULL,
    event_count INTEGER NOT NULL,
    avg_temp_c DOUBLE PRECISION NOT NULL,
    min_temp_c DOUBLE PRECISION NOT NULL,
    max_temp_c DOUBLE PRECISION NOT NULL,
    avg_us_aqi DOUBLE PRECISION,
    max_us_aqi INTEGER,
    alert_triggered BOOLEAN NOT NULL DEFAULT FALSE,
    computed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (window_start_utc, city_id)
);

CREATE INDEX IF NOT EXISTS idx_stream_window_time
    ON analytics.stream_window_1m (window_start_utc DESC);

CREATE TABLE IF NOT EXISTS analytics.before_after_summary (
    city_id TEXT PRIMARY KEY REFERENCES clean.cities(city_id),
    city_name TEXT NOT NULL,
    raw_total_count INTEGER NOT NULL,
    raw_numeric_temp_count INTEGER NOT NULL,
    raw_avg_temp_c DOUBLE PRECISION,
    clean_valid_count INTEGER NOT NULL,
    clean_avg_temp_c DOUBLE PRECISION,
    rejected_count INTEGER NOT NULL,
    duplicate_count INTEGER NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ==========================================
-- 4. AUDIT SCHEMA (Watermarks, Runs, Logs, Alerts, Metrics)
-- ==========================================
CREATE TABLE IF NOT EXISTS audit.watermarks (
    pipeline_name TEXT NOT NULL,
    station_id TEXT NOT NULL,
    last_watermark_utc TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (pipeline_name, station_id)
);

CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id TEXT PRIMARY KEY,
    pipeline_type TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    status TEXT NOT NULL,
    total_received INTEGER NOT NULL DEFAULT 0,
    valid_count INTEGER NOT NULL DEFAULT 0,
    rejected_count INTEGER NOT NULL DEFAULT 0,
    duplicate_count INTEGER NOT NULL DEFAULT 0,
    outlier_count INTEGER NOT NULL DEFAULT 0,
    consistency_ok BOOLEAN NOT NULL DEFAULT FALSE,
    latency_ms DOUBLE PRECISION,
    throughput_rps DOUBLE PRECISION,
    error_message TEXT
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_started ON audit.pipeline_runs (started_at DESC);

CREATE TABLE IF NOT EXISTS audit.event_logs (
    log_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id TEXT,
    logged_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    level TEXT NOT NULL,
    component TEXT NOT NULL,
    step TEXT NOT NULL,
    http_status INTEGER,
    retry_count INTEGER,
    message TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_event_logs_time ON audit.event_logs (logged_at DESC);

CREATE TABLE IF NOT EXISTS audit.row_audit_trail (
    audit_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id TEXT NOT NULL,
    event_id TEXT,
    station_id TEXT,
    raw_temperature TEXT,
    final_status TEXT NOT NULL,
    reason_code TEXT,
    decided_at_step TEXT NOT NULL,
    city_id TEXT,
    logged_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_row_audit_time ON audit.row_audit_trail (logged_at DESC);

CREATE TABLE IF NOT EXISTS audit.alerts (
    alert_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    severity TEXT NOT NULL,
    source TEXT NOT NULL,
    title TEXT NOT NULL,
    message TEXT NOT NULL,
    acknowledged BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX IF NOT EXISTS idx_alerts_created ON audit.alerts (created_at DESC);

CREATE TABLE IF NOT EXISTS audit.system_metrics (
    metric_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    service_name TEXT NOT NULL,
    cpu_percent DOUBLE PRECISION NOT NULL,
    memory_mb DOUBLE PRECISION NOT NULL,
    processing_latency_ms DOUBLE PRECISION,
    throughput_eps DOUBLE PRECISION,
    status TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_system_metrics_time ON audit.system_metrics (recorded_at DESC);

-- ==========================================
-- 5. SEED METADATA (4 Cities, 5 Stations)
-- ==========================================
INSERT INTO clean.cities (city_id, city_name, province, timezone) VALUES
    ('C-MLG', 'Malang', 'Jawa Timur', 'Asia/Jakarta'),
    ('C-JKT', 'Jakarta', 'DKI Jakarta', 'Asia/Jakarta'),
    ('C-MDN', 'Medan', 'Sumatera Utara', 'Asia/Jakarta'),
    ('C-SBY', 'Surabaya', 'Jawa Timur', 'Asia/Jakarta')
ON CONFLICT (city_id) DO NOTHING;

INSERT INTO clean.stations (station_id, city_id, station_name, latitude, longitude, is_active) VALUES
    ('ST-MLG-01', 'C-MLG', 'Stasiun Malang Pusat', -7.9826, 112.6308, TRUE),
    ('ST-MLG-02', 'C-MLG', 'Stasiun Malang Utara (UB)', -7.9525, 112.6139, TRUE),
    ('ST-JKT-01', 'C-JKT', 'Stasiun Jakarta Pusat', -6.1754, 106.8272, TRUE),
    ('ST-MDN-01', 'C-MDN', 'Stasiun Medan Pusat', 3.5897, 98.6738, TRUE),
    ('ST-SBY-01', 'C-SBY', 'Stasiun Surabaya Pusat', -7.2575, 112.7521, TRUE)
ON CONFLICT (station_id) DO NOTHING;

-- ==========================================
-- 6. SECURITY: LEAST-PRIVILEGE GRANTS & FUNCTION
-- ==========================================
CREATE OR REPLACE FUNCTION audit.acknowledge_alert(p_alert_id BIGINT)
RETURNS BOOLEAN
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
DECLARE
    updated_rows INTEGER;
BEGIN
    UPDATE audit.alerts
       SET acknowledged = TRUE
     WHERE alert_id = p_alert_id;
    GET DIAGNOSTICS updated_rows = ROW_COUNT;
    RETURN updated_rows > 0;
END;
$$;

-- Restrict public access
REVOKE ALL ON SCHEMA raw, clean, analytics, audit FROM PUBLIC;

-- etl_writer: full DML on pipeline schemas
GRANT USAGE ON SCHEMA raw, clean, analytics, audit TO etl_writer;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA raw, clean, analytics, audit TO etl_writer;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA raw, clean, analytics, audit TO etl_writer;

-- api_readonly: strict SELECT only on clean, analytics, audit (NO access to raw)
GRANT USAGE ON SCHEMA clean, analytics, audit TO api_readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA clean, analytics, audit TO api_readonly;
GRANT EXECUTE ON FUNCTION audit.acknowledge_alert(BIGINT) TO api_readonly;
