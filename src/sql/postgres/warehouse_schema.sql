-- Star Schema, Real-Time Serving Tables, and Data Quality Audit for greenhouse_dw

-- ================================
-- 1. DIMENSION TABLES
-- ================================

CREATE TABLE IF NOT EXISTS dim_crop (
    crop_key SERIAL PRIMARY KEY,
    crop_code VARCHAR(32) NOT NULL UNIQUE,
    crop_name VARCHAR(100) NOT NULL,
    ph_min NUMERIC(4, 2) NOT NULL,
    ph_max NUMERIC(4, 2) NOT NULL,
    ec_min NUMERIC(5, 2) NOT NULL,
    ec_max NUMERIC(5, 2) NOT NULL,
    water_temp_min NUMERIC(5, 2) NOT NULL,
    water_temp_max NUMERIC(5, 2) NOT NULL,
    air_temp_min NUMERIC(5, 2) NOT NULL,
    air_temp_max NUMERIC(5, 2) NOT NULL,
    humidity_min NUMERIC(5, 2) NOT NULL,
    humidity_max NUMERIC(5, 2) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dim_zone (
    zone_key SERIAL PRIMARY KEY,
    zone_id VARCHAR(16) NOT NULL UNIQUE,
    zone_name VARCHAR(100) NOT NULL,
    crop_key INTEGER NOT NULL REFERENCES dim_crop (crop_key),
    reservoir_capacity_l NUMERIC(7, 2) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dim_device (
    device_key SERIAL PRIMARY KEY,
    device_id VARCHAR(32) NOT NULL UNIQUE,
    device_type VARCHAR(16) NOT NULL CHECK (device_type IN ('nutrient', 'climate', 'pump')),
    zone_id VARCHAR(16) NOT NULL,
    installed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dim_time (
    time_key INTEGER PRIMARY KEY,
    full_timestamp_utc TIMESTAMPTZ NOT NULL UNIQUE,
    date DATE NOT NULL,
    year SMALLINT NOT NULL,
    month SMALLINT NOT NULL,
    day SMALLINT NOT NULL,
    hour SMALLINT NOT NULL,
    day_of_week SMALLINT NOT NULL,
    is_daytime BOOLEAN NOT NULL
);

-- ================================
-- 2. FACT TABLES (IDEMPOTENT KEYS)
-- ================================

CREATE TABLE IF NOT EXISTS fact_zone_hourly (
    zone_key INTEGER NOT NULL REFERENCES dim_zone (zone_key),
    time_key INTEGER NOT NULL REFERENCES dim_time (time_key),
    avg_ph NUMERIC(5, 3),
    min_ph NUMERIC(5, 3),
    max_ph NUMERIC(5, 3),
    avg_ec NUMERIC(6, 3),
    avg_water_temp NUMERIC(5, 2),
    avg_air_temp NUMERIC(5, 2),
    avg_humidity NUMERIC(5, 2),
    avg_light_lux NUMERIC(10, 2),
    total_dose_ml NUMERIC(10, 2) NOT NULL DEFAULT 0,
    pump_active_minutes INTEGER NOT NULL DEFAULT 0,
    out_of_range_minutes_ph INTEGER NOT NULL DEFAULT 0,
    out_of_range_minutes_ec INTEGER NOT NULL DEFAULT 0,
    reading_count INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (zone_key, time_key)
);

CREATE TABLE IF NOT EXISTS fact_alert (
    alert_id VARCHAR(128) PRIMARY KEY,
    time_key INTEGER NOT NULL REFERENCES dim_time (time_key),
    zone_key INTEGER NOT NULL REFERENCES dim_zone (zone_key),
    crop_key INTEGER NOT NULL REFERENCES dim_crop (crop_key),
    device_key INTEGER NOT NULL REFERENCES dim_device (device_key),
    metric_name VARCHAR(32) NOT NULL,
    observed_value NUMERIC(10, 3) NOT NULL,
    threshold_min NUMERIC(10, 3) NOT NULL,
    threshold_max NUMERIC(10, 3) NOT NULL,
    severity VARCHAR(16) NOT NULL,
    triggered_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_recommendation (
    rec_id VARCHAR(128) PRIMARY KEY,
    time_key INTEGER NOT NULL REFERENCES dim_time (time_key),
    zone_key INTEGER NOT NULL REFERENCES dim_zone (zone_key),
    crop_key INTEGER NOT NULL REFERENCES dim_crop (crop_key),
    pump_device_key INTEGER NOT NULL REFERENCES dim_device (device_key),
    recommendation_type VARCHAR(32) NOT NULL CHECK (recommendation_type IN ('ph_up', 'ph_down', 'add_nutrient', 'add_water')),
    trigger_metric VARCHAR(32) NOT NULL,
    trigger_avg_value NUMERIC(8, 3) NOT NULL,
    threshold_min NUMERIC(8, 3) NOT NULL,
    threshold_max NUMERIC(8, 3) NOT NULL,
    sample_count INTEGER NOT NULL,
    recommended_dose_ml NUMERIC(8, 2) NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    cooldown_until TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

-- ================================
-- 3. REAL-TIME SERVING TABLES
-- ================================

CREATE TABLE IF NOT EXISTS rt_zone_aggregates (
    zone_id VARCHAR(16) NOT NULL,
    window_size_min SMALLINT NOT NULL CHECK (window_size_min IN (5, 30)),
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    avg_ph NUMERIC(5, 3),
    avg_ec NUMERIC(6, 3),
    avg_water_temp NUMERIC(5, 2),
    avg_air_temp NUMERIC(5, 2),
    avg_humidity NUMERIC(5, 2),
    avg_light_lux NUMERIC(10, 2),
    sample_count INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (zone_id, window_size_min, window_start)
);

CREATE TABLE IF NOT EXISTS rt_alerts (
    alert_id VARCHAR(128) PRIMARY KEY,
    zone_id VARCHAR(16) NOT NULL,
    device_id VARCHAR(32) NOT NULL,
    crop_code VARCHAR(32) NOT NULL,
    metric_name VARCHAR(32) NOT NULL,
    observed_value NUMERIC(10, 3) NOT NULL,
    threshold_min NUMERIC(10, 3) NOT NULL,
    threshold_max NUMERIC(10, 3) NOT NULL,
    severity VARCHAR(16) NOT NULL,
    triggered_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS rt_out_of_range_minutes (
    zone_id VARCHAR(16) NOT NULL,
    bucket_minute TIMESTAMPTZ NOT NULL,
    ph_out_of_range BOOLEAN NOT NULL DEFAULT FALSE,
    ec_out_of_range BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (zone_id, bucket_minute)
);

CREATE TABLE IF NOT EXISTS rt_recommendations (
    rec_id VARCHAR(128) PRIMARY KEY,
    zone_id VARCHAR(16) NOT NULL,
    pump_device_id VARCHAR(32) NOT NULL,
    recommendation_type VARCHAR(32) NOT NULL CHECK (recommendation_type IN ('ph_up', 'ph_down', 'add_nutrient', 'add_water')),
    trigger_metric VARCHAR(32) NOT NULL,
    trigger_avg_value NUMERIC(8, 3) NOT NULL,
    threshold_min NUMERIC(8, 3) NOT NULL,
    threshold_max NUMERIC(8, 3) NOT NULL,
    sample_count INTEGER NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    recommended_dose_ml NUMERIC(8, 2) NOT NULL,
    cooldown_until TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS rt_recommendation_cooldown (
    zone_id VARCHAR(16) NOT NULL,
    recommendation_type VARCHAR(32) NOT NULL CHECK (recommendation_type IN ('ph_up', 'ph_down', 'add_nutrient', 'add_water')),
    cooldown_until TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (zone_id, recommendation_type)
);

-- ================================
-- 4. DATA QUALITY AUDIT SUMMARY
-- ================================

CREATE TABLE IF NOT EXISTS dq_audit_summary (
    run_id VARCHAR(64) NOT NULL,
    source VARCHAR(16) NOT NULL CHECK (source IN ('backfill', 'live')),
    dirty_type VARCHAR(32) NOT NULL CHECK (dirty_type IN ('out_of_range', 'null_value', 'inconsistent_timestamp', 'duplicate_message')),
    injected_count INTEGER NOT NULL DEFAULT 0,
    detected_count INTEGER NOT NULL DEFAULT 0,
    remediation_strategy VARCHAR(128) NOT NULL,
    detection_rate_pct NUMERIC(6, 2) NOT NULL DEFAULT 0,
    audited_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, source, dirty_type)
);

-- ================================
-- 5. INDEXES FOR ANALYTICS & SERVING
-- ================================

CREATE INDEX IF NOT EXISTS idx_dim_time_date ON dim_time (date);
CREATE INDEX IF NOT EXISTS idx_fact_zone_hourly_time ON fact_zone_hourly (time_key);
CREATE INDEX IF NOT EXISTS idx_fact_alert_zone_time ON fact_alert (zone_key, time_key);
CREATE INDEX IF NOT EXISTS idx_fact_rec_zone_time ON fact_recommendation (zone_key, time_key);
CREATE INDEX IF NOT EXISTS idx_rt_agg_zone_win_end ON rt_zone_aggregates (zone_id, window_size_min, window_end DESC);
CREATE INDEX IF NOT EXISTS idx_rt_alerts_triggered ON rt_alerts (triggered_at DESC);
CREATE INDEX IF NOT EXISTS idx_rt_oor_bucket ON rt_out_of_range_minutes (bucket_minute DESC);
CREATE INDEX IF NOT EXISTS idx_rt_rec_created ON rt_recommendations (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_dq_audit_source ON dq_audit_summary (source, audited_at DESC);

-- ================================
-- 6. INCREMENTAL ETL WATERMARKS
-- ================================

CREATE TABLE IF NOT EXISTS etl_watermark (
    source VARCHAR(16) PRIMARY KEY CHECK (source IN ('backfill', 'live')),
    last_run_id VARCHAR(64),
    last_ingested_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
