"""
include/circuit_breaker.py

Circuit breaker state transitions for the pipeline_registry.
Uses the same PostgresHook pattern as the rest of the series.

Three states:
    GREEN  — normal, downstream pipelines run freely
    RED    — quality gate failed, all downstream blocked
    YELLOW — recovery (canary) mode, awaiting re-validation

Import in any DAG or task:
    from include.circuit_breaker import trip_breaker, close_breaker, get_status
"""

from __future__ import annotations

import logging

from airflow.providers.postgres.hooks.postgres import PostgresHook

POSTGRES_CONN_ID = "postgres_warehouse"

log = logging.getLogger(__name__)


def _get_conn():
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    return hook.get_conn()


def get_status(table: str) -> dict:
    """
    Return current registry entry for a table.

    Returns:
        {"status": "GREEN"|"RED"|"YELLOW", "reason": str|None, "config": dict}

    Raises:
        ValueError if table is not in pipeline_registry.
    """
    conn = _get_conn()
    try:
        cursor = conn.cursor()
        cursor.execute(
            """
            SELECT status, failure_reason, threshold_config
            FROM pipeline_registry
            WHERE table_name = %s
            """,
            (table,),
        )
        row = cursor.fetchone()
    finally:
        cursor.close()
        conn.close()

    if row is None:
        raise ValueError(
            f"table '{table}' not found in pipeline_registry — did you run init_article_5.sql?"
        )

    status, reason, config = row
    return {"status": status, "reason": reason, "config": config or {}}


def trip_breaker(table: str, reason: str) -> None:
    """Set table status to RED and record the failure reason. Idempotent."""
    conn = _get_conn()
    conn.autocommit = False
    try:
        cursor = conn.cursor()
        cursor.execute(
            """
            UPDATE pipeline_registry
            SET status         = 'RED',
                failure_reason = %s,
                last_updated   = NOW()
            WHERE table_name = %s
            """,
            (reason, table),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()

    log.warning("[circuit breaker] %s -> RED | %s", table, reason)


def close_breaker(table: str) -> None:
    """Set table status to GREEN and clear the failure reason."""
    conn = _get_conn()
    conn.autocommit = False
    try:
        cursor = conn.cursor()
        cursor.execute(
            """
            UPDATE pipeline_registry
            SET status         = 'GREEN',
                failure_reason = NULL,
                last_updated   = NOW()
            WHERE table_name = %s
            """,
            (table,),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()

    log.info("[circuit breaker] %s -> GREEN", table)


def set_half_open(table: str, reason: str = "manual recovery initiated") -> None:
    """
    Set table status to YELLOW (half-open / canary mode).
    Typically set by an engineer or ops script after a data fix.
    """
    conn = _get_conn()
    conn.autocommit = False
    try:
        cursor = conn.cursor()
        cursor.execute(
            """
            UPDATE pipeline_registry
            SET status         = 'YELLOW',
                failure_reason = %s,
                last_updated   = NOW()
            WHERE table_name = %s
            """,
            (reason, table),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()

    log.info("[circuit breaker] %s -> YELLOW | %s", table, reason)


def cascade_trip(root_table: str, reason: str) -> list[str]:
    """
    Trip root_table and every table that transitively depends on it.

    Walks the upstream_dep graph via recursive CTE:
        fx_rates -> revenue_daily -> ml_features -> ...

    All affected tables are set to RED in a single transaction.

    Returns:
        List of table names that were tripped (including root).
    """
    conn = _get_conn()
    conn.autocommit = False
    try:
        cursor = conn.cursor()

        # walk the upstream_dep graph to collect all affected tables
        cursor.execute(
            """
            WITH RECURSIVE deps AS (
                SELECT table_name
                FROM pipeline_registry
                WHERE table_name = %s

                UNION ALL

                SELECT r.table_name
                FROM pipeline_registry r
                JOIN deps d ON r.upstream_dep = d.table_name
            )
            SELECT table_name FROM deps
            """,
            (root_table,),
        )
        affected = [row[0] for row in cursor.fetchall()]

        for table in affected:
            cascade_reason = (
                reason
                if table == root_table
                else f"cascade from {root_table}: {reason}"
            )
            cursor.execute(
                """
                UPDATE pipeline_registry
                SET status         = 'RED',
                    failure_reason = %s,
                    last_updated   = NOW()
                WHERE table_name = %s
                """,
                (cascade_reason, table),
            )

        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()

    log.warning("[circuit breaker] cascade from '%s' affected: %s", root_table, affected)
    return affected