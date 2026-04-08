-- include/sql/init_tables.sql
--
-- Run this once before triggering either Article 2 DAG.
-- With Astro CLI:
--   astro dev bash
--   psql postgresql://warehouse:warehouse@host.docker.internal:5433/warehouse -f include/sql/init_tables.sql

-- fx_rates_raw: raw landing table used by the broken DAG
-- no primary key is intentional — mirrors a real raw table where nothing
-- enforces uniqueness, so partial writes and retries silently duplicate rows
CREATE TABLE IF NOT EXISTS fx_rates_raw (
    rate_date DATE           NOT NULL,
    currency  VARCHAR(3)     NOT NULL,
    rate      NUMERIC(12, 6) NOT NULL
);

-- fx_rates: production table used by the fixed DAG
-- data lands here only via atomic swap from fx_rates_staging
CREATE TABLE IF NOT EXISTS fx_rates (
    rate_date DATE           NOT NULL,
    currency  VARCHAR(3)     NOT NULL,
    rate      NUMERIC(12, 6) NOT NULL,
    PRIMARY KEY (rate_date, currency)
);

-- fx_rates_staging: scratch pad for the fixed DAG
-- truncated at the start of every run and after every successful swap
CREATE TABLE IF NOT EXISTS fx_rates_staging (
    rate_date DATE           NOT NULL,
    currency  VARCHAR(3)     NOT NULL,
    rate      NUMERIC(12, 6) NOT NULL
);

-- seed two days of clean production data for the verify-it queries
-- safe to re-run; skips rows already seeded
INSERT INTO fx_rates (rate_date, currency, rate) VALUES
    ('2026-03-25', 'USD', 1.0000),
    ('2026-03-25', 'EUR', 1.0823),
    ('2026-03-25', 'GBP', 1.2634),
    ('2026-03-25', 'JPY', 0.0067),
    ('2026-03-25', 'AUD', 0.6521),

    ('2026-03-26', 'USD', 1.0000),
    ('2026-03-26', 'EUR', 1.0791),
    ('2026-03-26', 'GBP', 1.2598),
    ('2026-03-26', 'JPY', 0.0066),
    ('2026-03-26', 'AUD', 0.6487)
ON CONFLICT DO NOTHING;

-- confirm all three tables exist
SELECT table_name FROM information_schema.tables
WHERE table_schema = 'public'
  AND table_name IN ('fx_rates_raw', 'fx_rates', 'fx_rates_staging')
ORDER BY table_name;