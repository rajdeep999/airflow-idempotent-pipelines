"""
helpers.py

Shared utilities for the Article 2 DAGs.
The FX rate fetcher is deterministic: same date always produces the same 6 rows,
so verify-it queries have a known-correct baseline to check against.
"""

from __future__ import annotations

import hashlib
from datetime import date

from airflow.providers.postgres.hooks.postgres import PostgresHook


CURRENCIES = ["EUR", "GBP", "JPY", "AUD", "CAD", "CHF"]


def get_postgres_conn():
    # autocommit=False so callers manage transactions explicitly
    hook = PostgresHook(postgres_conn_id="postgres_warehouse")
    conn = hook.get_conn()
    conn.autocommit = False
    return conn


def fetch_rates(rate_date: date) -> list[dict]:
    """
    Return 6 deterministic FX rate rows for the given date.
    Same date always produces the same values — retries are verifiable,
    not just idempotent by row count.
    """
    rows = []
    for currency in CURRENCIES:
        seed = f"{currency}{rate_date.isoformat()}"
        hash_int = int(hashlib.md5(seed.encode()).hexdigest(), 16)
        rate = round(0.5 + (hash_int % 10_000) / 10_000, 6)
        rows.append({"currency": currency, "rate": rate})
    return rows