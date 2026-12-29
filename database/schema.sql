
CREATE TABLE IF NOT EXISTS sensor_events (
    event_id UUID PRIMARY KEY,
    sensor_id VARCHAR(50) NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    emitted_at TIMESTAMPTZ NOT NULL,
    temperature DOUBLE PRECISION NOT NULL,
    is_late_test_event BOOLEAN DEFAULT FALSE,
    received_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS temperature_aggregates (
    id BIGSERIAL PRIMARY KEY,
    sensor_id VARCHAR(50) NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    average_temperature DOUBLE PRECISION NOT NULL,
    min_temperature DOUBLE PRECISION NOT NULL,
    max_temperature DOUBLE PRECISION NOT NULL,
    event_count INTEGER NOT NULL,
    processed_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(sensor_id, window_start)
);

CREATE TABLE IF NOT EXISTS late_events (
    id BIGSERIAL PRIMARY KEY,
    event_id UUID NOT NULL,
    sensor_id VARCHAR(50) NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    detected_at TIMESTAMPTZ DEFAULT NOW(),
    reason TEXT
);

CREATE TABLE IF NOT EXISTS temperature_alerts (
    id BIGSERIAL PRIMARY KEY,
    sensor_id VARCHAR(50) NOT NULL,
    alert_type VARCHAR(50) NOT NULL,
    temperature DOUBLE PRECISION NOT NULL,
    alert_message TEXT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    resolved_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_sensor_events_time
ON sensor_events(event_time);

CREATE INDEX IF NOT EXISTS idx_aggregates_sensor_time
ON temperature_aggregates(sensor_id, window_start);