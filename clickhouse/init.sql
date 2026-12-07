-- Runs once, on the first start of the container (empty data volume)
CREATE DATABASE IF NOT EXISTS iot;

-- One row per (sensor, 1-minute window), written by Spark in update mode.
-- Spark re-sends the same window several times as it fills up (and again after a replay):
-- ReplacingMergeTree keeps only the row with the latest updated_at for each ORDER BY key,
-- so every write is an idempotent upsert.
CREATE TABLE IF NOT EXISTS iot.sensor_agg_1m
(
    window_start    DateTime('UTC'),
    window_end      DateTime('UTC'),
    sensor_id       String,
    rack            String,
    avg_temperature Float64,
    max_temperature Float64,
    avg_humidity    Float64,
    max_humidity    Float64,
    n_events        UInt32,
    temp_alert      UInt8,
    humidity_alert  UInt8,
    updated_at      DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (sensor_id, window_start);
