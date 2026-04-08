-- include/sql/init_article_3.sql
--
-- Article 3 adds no new tables.
-- fx_rates and fx_rates_staging were created in Article 2's init_tables.sql.
--
-- Run this only if you're starting fresh from Article 3
-- without having run Article 2's setup first.
--
-- With Astro CLI:
--   astro dev bash
--   psql postgresql://warehouse:warehouse@host.docker.internal:5433/warehouse -f include/sql/init_article_3.sql

-- fx_rates: production table, data lands here only via atomic swap from staging
CREATE TABLE IF NOT EXISTS fx_rates (
    rate_date DATE           NOT NULL,
    currency  VARCHAR(3)     NOT NULL,
    rate      NUMERIC(12, 6) NOT NULL,
    PRIMARY KEY (rate_date, currency)
);

-- fx_rates_staging: wiped at the start of each run and after each successful swap
CREATE TABLE IF NOT EXISTS fx_rates_staging (
    rate_date DATE           NOT NULL,
    currency  VARCHAR(3)     NOT NULL,
    rate      NUMERIC(12, 6) NOT NULL
);

-- seed two days of clean production data for the verify-it queries
-- safe to re-run; skips rows already seeded
INSERT INTO fx_rates (rate_date, currency, rate) VALUES
    ('2026-03-25', 'EUR', 1.082300),
    ('2026-03-25', 'GBP', 1.263400),
    ('2026-03-25', 'JPY', 0.006700),
    ('2026-03-25', 'AUD', 0.652100),
    ('2026-03-25', 'CAD', 0.741800),
    ('2026-03-25', 'CHF', 1.124500),

    ('2026-03-26', 'EUR', 1.079100),
    ('2026-03-26', 'GBP', 1.259800),
    ('2026-03-26', 'JPY', 0.006600),
    ('2026-03-26', 'AUD', 0.648700),
    ('2026-03-26', 'CAD', 0.739200),
    ('2026-03-26', 'CHF', 1.121300)
ON CONFLICT DO NOTHING;

-- confirm tables exist
SELECT table_name
FROM information_schema.tables
WHERE table_schema = 'public'
  AND table_name IN ('fx_rates', 'fx_rates_staging')
ORDER BY table_name;