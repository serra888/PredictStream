CREATE TABLE IF NOT EXISTS predictions (

    id BIGSERIAL PRIMARY KEY,

    udi INTEGER NOT NULL,
    product_id VARCHAR(30),
    type VARCHAR(10),

    air_temperature DOUBLE PRECISION,
    process_temperature DOUBLE PRECISION,
    rotational_speed INTEGER,
    torque DOUBLE PRECISION,
    tool_wear INTEGER,

    temperature_difference DOUBLE PRECISION,
    mechanical_power DOUBLE PRECISION,
    wear_torque_interaction DOUBLE PRECISION,

    risk_score DOUBLE PRECISION,
    risk_level VARCHAR(15),

    prediction INTEGER,
    actual_failure INTEGER,

    event_time TIMESTAMPTZ,
    processed_at TIMESTAMPTZ,
    latency_seconds DOUBLE PRECISION,

    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    batch_id BIGINT,

    UNIQUE (kafka_partition, kafka_offset)
);

CREATE INDEX IF NOT EXISTS idx_predictions_event_time
ON predictions(event_time);
