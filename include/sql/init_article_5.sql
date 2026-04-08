-- include/sql/init_article_5.sql
--
-- Run this only if starting fresh from Article 5.
--
-- With Astro CLI:
--   astro dev bash
--   psql postgresql://warehouse:warehouse@host.docker.internal:5433/warehouse -f include/sql/init_article_5.sql

-- drop and recreate to pick up the new country_code and loaded_at columns
DROP TABLE IF EXISTS fx_rates_staging;
DROP TABLE IF EXISTS fx_rates;

-- pipeline_registry: one row per managed table
-- upstream_dep is self-referencing to model a full dependency graph
-- and cascade trips recursively (see circuit_breaker.py)
CREATE TABLE IF NOT EXISTS pipeline_registry (
    table_name       VARCHAR      PRIMARY KEY,
    upstream_dep     VARCHAR      REFERENCES pipeline_registry(table_name),
    status           VARCHAR      NOT NULL DEFAULT 'GREEN'
                                  CHECK (status IN ('GREEN', 'RED', 'YELLOW')),
    last_updated     TIMESTAMP    NOT NULL DEFAULT NOW(),
    failure_reason   TEXT,
    threshold_config JSONB        NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS fx_rates_staging (
    rate_date    DATE        NOT NULL,
    currency     VARCHAR(3)  NOT NULL,
    rate         NUMERIC     NOT NULL,
    country_code VARCHAR(50),
    loaded_at    TIMESTAMP   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (rate_date, currency)
);

CREATE TABLE IF NOT EXISTS fx_rates (
    rate_date    DATE        NOT NULL,
    currency     VARCHAR(3)  NOT NULL,
    rate         NUMERIC     NOT NULL,
    country_code VARCHAR(50),
    loaded_at    TIMESTAMP   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (rate_date, currency)
);

CREATE TABLE IF NOT EXISTS revenue_daily (
    revenue_date DATE        NOT NULL,
    currency     VARCHAR(3)  NOT NULL,
    revenue_usd  NUMERIC     NOT NULL,
    country_code VARCHAR(3),
    loaded_at    TIMESTAMP   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (revenue_date, currency)
);

-- seed registry on first run; threshold_config drives which checks run
-- and with what parameters — change thresholds via UPDATE, no deployment needed
-- safe to re-run; skips rows already seeded
INSERT INTO pipeline_registry (table_name, upstream_dep, status, last_updated, failure_reason, threshold_config)
VALUES
    (
        'fx_rates',
        NULL,
        'GREEN',
        NOW(),
        NULL,
        '{
            "min_rows": 3,
            "max_rate": 100,
            "required_currencies": ["USD", "EUR", "GBP"],
            "max_unknown_pct": 0.10,
            "z_score_threshold": 3.0
        }'
    ),
    (
        'revenue_daily',
        'fx_rates',
        'GREEN',
        NOW(),
        NULL,
        '{
            "min_rows": 1,
            "max_null_pct": 0.01
        }'
    )
ON CONFLICT (table_name) DO NOTHING;

-- z-score check needs at least 7 days of history to compute a meaningful
-- standard deviation — seed that history so the exercise works on day 1
-- safe to re-run; skips rows already seeded
INSERT INTO fx_rates (rate_date, currency, rate, country_code) VALUES
    ('2026-03-18', 'USD', 1.000, 'US'), ('2026-03-18', 'EUR', 0.920, 'EU'), ('2026-03-18', 'GBP', 0.787, 'GB'),
    ('2026-03-19', 'USD', 1.000, 'US'), ('2026-03-19', 'EUR', 0.921, 'EU'), ('2026-03-19', 'GBP', 0.789, 'GB'),
    ('2026-03-20', 'USD', 1.000, 'US'), ('2026-03-20', 'EUR', 0.919, 'EU'), ('2026-03-20', 'GBP', 0.788, 'GB'),
    ('2026-03-21', 'USD', 1.000, 'US'), ('2026-03-21', 'EUR', 0.922, 'EU'), ('2026-03-21', 'GBP', 0.792, 'GB'),
    ('2026-03-22', 'USD', 1.000, 'US'), ('2026-03-22', 'EUR', 0.918, 'EU'), ('2026-03-22', 'GBP', 0.787, 'GB'),
    ('2026-03-23', 'USD', 1.000, 'US'), ('2026-03-23', 'EUR', 0.923, 'EU'), ('2026-03-23', 'GBP', 0.793, 'GB'),
    ('2026-03-24', 'USD', 1.000, 'US'), ('2026-03-24', 'EUR', 0.920, 'EU'), ('2026-03-24', 'GBP', 0.790, 'GB'),
    ('2026-03-25', 'USD', 1.000, 'US'), ('2026-03-25', 'EUR', 0.921, 'EU'), ('2026-03-25', 'GBP', 0.791, 'GB'),
    ('2026-03-26', 'USD', 1.000, 'US'), ('2026-03-26', 'EUR', 0.919, 'EU'), ('2026-03-26', 'GBP', 0.788, 'GB')
ON CONFLICT DO NOTHING;

SELECT 'setup complete' AS status;
SELECT table_name, status, threshold_config FROM pipeline_registry;