-- Bootstrap schema for Job Hunting Pipeline
-- Runs once on first container start via docker-entrypoint-initdb.d
-- Silver + Gold tables are created and managed by dbt, not here.

-- ── Bronze: raw scraped rows, append-only ─────────────────────────
CREATE TABLE IF NOT EXISTS bronze_jobs (
    id          BIGSERIAL    PRIMARY KEY,
    source      VARCHAR(50)  NOT NULL,
    source_id   VARCHAR(255) NOT NULL,
    job_url     TEXT         NOT NULL,
    raw_data    JSONB        NOT NULL,
    scraped_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_bronze_source     ON bronze_jobs (source);
CREATE INDEX IF NOT EXISTS idx_bronze_scraped_at ON bronze_jobs (scraped_at DESC);
CREATE INDEX IF NOT EXISTS idx_bronze_raw_data   ON bronze_jobs USING gin (raw_data);

-- Expression unique index: 1 row per (source, source_id) per calendar day
CREATE UNIQUE INDEX IF NOT EXISTS uq_bronze_source_id_day
    ON bronze_jobs (source, source_id, DATE(scraped_at AT TIME ZONE 'UTC'));

-- ── Job Applications: user-tracked status, never touched by dbt ───────
CREATE TABLE IF NOT EXISTS job_applications (
    source      VARCHAR(50)  NOT NULL,
    source_id   VARCHAR(255) NOT NULL,
    status      VARCHAR(50),          -- 'Da nop' | 'Khong phu hop' | NULL
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source, source_id)
);
