-- ============================================
-- Banco de dados: iotdb
-- ============================================

-- Tabela 1: dados brutos de cada leitura
-- Aqui vai TUDO que chega do sensor, sem filtro
CREATE TABLE IF NOT EXISTS sensor_readings_raw (
    id              SERIAL PRIMARY KEY,
    sensor_id       VARCHAR(36)     NOT NULL,
    timestamp       TIMESTAMPTZ     NOT NULL,
    sensor_type     VARCHAR(20)     NOT NULL,
    value           NUMERIC(10, 2)  NOT NULL,
    unit            VARCHAR(10)     NOT NULL,
    status          VARCHAR(10)     NOT NULL,
    battery_level   NUMERIC(5, 2),
    zone            VARCHAR(50),
    lat             NUMERIC(9, 6),
    lon             NUMERIC(9, 6),
    firmware        VARCHAR(10),
    ingested_at     TIMESTAMPTZ     DEFAULT NOW()
);

-- Tabela 2: agregações por janela de 5 minutos
-- O Spark vai calcular média, min e max de cada sensor
CREATE TABLE IF NOT EXISTS sensor_aggregations (
    id              SERIAL PRIMARY KEY,
    sensor_id       VARCHAR(36)     NOT NULL,
    sensor_type     VARCHAR(20)     NOT NULL,
    window_start    TIMESTAMPTZ     NOT NULL,
    window_end      TIMESTAMPTZ     NOT NULL,
    avg_value       NUMERIC(10, 2),
    min_value       NUMERIC(10, 2),
    max_value       NUMERIC(10, 2),
    reading_count   INTEGER,
    processed_at    TIMESTAMPTZ     DEFAULT NOW()
);

-- Tabela 3: alertas — só leituras com status warning ou critical
-- Útil para monitoramento e dashboards de anomalias
CREATE TABLE IF NOT EXISTS sensor_alerts (
    id              SERIAL PRIMARY KEY,
    sensor_id       VARCHAR(36)     NOT NULL,
    timestamp       TIMESTAMPTZ     NOT NULL,
    sensor_type     VARCHAR(20)     NOT NULL,
    value           NUMERIC(10, 2)  NOT NULL,
    status          VARCHAR(10)     NOT NULL,
    zone            VARCHAR(50),
    created_at      TIMESTAMPTZ     DEFAULT NOW()
);

-- Índices para acelerar consultas por sensor e por tempo
CREATE INDEX IF NOT EXISTS idx_raw_sensor_id   ON sensor_readings_raw (sensor_id);
CREATE INDEX IF NOT EXISTS idx_raw_timestamp   ON sensor_readings_raw (timestamp);
CREATE INDEX IF NOT EXISTS idx_agg_sensor_id   ON sensor_aggregations (sensor_id);
CREATE INDEX IF NOT EXISTS idx_alerts_status   ON sensor_alerts (status);