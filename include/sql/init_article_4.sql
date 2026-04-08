-- include/sql/init_article_4.sql
--
-- Run this only if starting fresh from Article 4.
--
-- With Astro CLI:
--   astro dev bash
--   psql postgresql://warehouse:warehouse@host.docker.internal:5433/warehouse -f include/sql/init_article_4.sql

CREATE TABLE IF NOT EXISTS transformed_leads (
    id        SERIAL PRIMARY KEY,
    date      DATE,
    lead_data JSONB
);

-- seed data for local development
-- safe to re-run; skips rows already seeded
INSERT INTO transformed_leads (date, lead_data)
VALUES
    (CURRENT_DATE, '{"name": "Alice", "company": "Acme Corp", "score": 95}'::jsonb),
    (CURRENT_DATE, '{"name": "Bob", "company": "Globex", "score": 88}'::jsonb)
ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS crm_sync_outbox (
    lead_id     INTEGER PRIMARY KEY,
    payload     JSONB,
    sync_status VARCHAR(50) DEFAULT 'pending'
);

CREATE TABLE IF NOT EXISTS alert_outbox (
    run_id  VARCHAR(255) PRIMARY KEY,
    sent_at TIMESTAMP
);