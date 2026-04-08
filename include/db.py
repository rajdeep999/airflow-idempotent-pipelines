"""
include/db.py

Thin Postgres connection helpers wrapping PostgresHook.
Connection ID is defined once here — override POSTGRES_CONN_ID if yours differs.
"""

from __future__ import annotations

from airflow.providers.postgres.hooks.postgres import PostgresHook

POSTGRES_CONN_ID = "postgres_warehouse"


def get_connection():
    # returns a raw psycopg2 connection — caller is responsible for closing it
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    return hook.get_conn()


def get_hook():
    # use when you need hook.run() or hook.get_records() instead of a raw connection
    return PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)