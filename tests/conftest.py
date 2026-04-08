from __future__ import annotations

import os

import pytest
from airflow.providers.postgres.hooks.postgres import PostgresHook

# connection string picked up by PostgresHook via env var
os.environ["AIRFLOW_CONN_POSTGRES_WAREHOUSE"] = (
    "postgresql://warehouse:warehouse@host.docker.internal:5433/warehouse"
)


@pytest.fixture(scope="function")
def warehouse_cursor():
    hook = PostgresHook(postgres_conn_id="postgres_warehouse")
    conn = hook.get_conn()
    conn.autocommit = True

    cursor = conn.cursor()
    yield cursor

    cursor.close()
    conn.close()