
CREATE TABLE IF NOT EXISTS apu_features (
    window_start TIMESTAMP PRIMARY KEY,
    reading_count BIGINT NOT NULL,

    avg_tp2 DOUBLE PRECISION,
    avg_tp3 DOUBLE PRECISION,

    avg_oil_temperature DOUBLE PRECISION,
    max_oil_temperature DOUBLE PRECISION,

    avg_motor_current DOUBLE PRECISION,
    max_motor_current DOUBLE PRECISION,

    avg_comp_signal DOUBLE PRECISION,

    quarter VARCHAR(7) NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_apu_features_quarter
ON apu_features (quarter);
