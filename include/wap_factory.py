"""
include/wap_factory.py

WAP TaskGroup factory. Encodes Write-Audit-Publish as infrastructure
rather than convention — ShortCircuitOperator wiring, atomic swap,
and staging cleanup are handled here so callers only provide fetch
logic and quality checks.

Usage — call inside a @dag function body:

    @dag(...)
    def my_pipeline():
        wap_task_group(
            group_id="fx_rates",
            staging_table="fx_rates_staging",
            production_table="fx_rates",
            fetch_callable=fetch_rates,
            quality_checks=[check_row_count, check_no_nulls, check_rate_range],
        )

Each quality_check must follow the signature:
    check_fn(cursor, table_name: str, rate_date: date) -> bool
"""

from __future__ import annotations
from datetime import date
from typing import Callable

from airflow.decorators import task
from airflow.operators.python import ShortCircuitOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.task_group import TaskGroup


def wap_task_group(
    group_id: str,
    staging_table: str,
    production_table: str,
    fetch_callable: Callable[[date], list[dict]],
    quality_checks: list[Callable],
) -> TaskGroup:
    """
    Creates a Write-Audit-Publish TaskGroup.

    The factory owns WAP wiring. Callers own fetch logic and quality checks.
    Callers cannot reorder or skip any phase.

    Args:
        group_id:         TaskGroup ID shown in the Airflow UI.
        staging_table:    Table to write raw data into before auditing.
        production_table: Table to publish clean data into after auditing.
        fetch_callable:   Returns list of dicts with currency and rate keys.
        quality_checks:   List of check functions — all must pass to publish.

    Returns:
        TaskGroup with write >> audit >> publish wired internally.
    """

    def _write(**context):
        rate_date = context["data_interval_start"].date()
        rows = fetch_callable(rate_date)

        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        conn = hook.get_conn()
        conn.autocommit = False
        cursor = conn.cursor()

        try:
            # table names come from trusted caller code, not user input
            cursor.execute(
                f"DELETE FROM {staging_table} WHERE rate_date = %s", (rate_date,)
            )
            for row in rows:
                cursor.execute(
                    f"INSERT INTO {staging_table} (rate_date, currency, rate) "
                    f"VALUES (%s, %s, %s)",
                    (rate_date, row["currency"], row["rate"]),
                )
            conn.commit()
            print(f"[{group_id}/write] loaded {len(rows)} rows to {staging_table} for {rate_date}")
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()
            conn.close()

    def _audit(**context):
        rate_date = context["data_interval_start"].date()

        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        conn = hook.get_conn()
        cursor = conn.cursor()

        try:
            for check_fn in quality_checks:
                passed = check_fn(cursor, staging_table, rate_date)
                if not passed:
                    print(f"[{group_id}/audit] {check_fn.__name__} failed for {rate_date}, skipping publish")
                    return False
        finally:
            cursor.close()
            conn.close()

        print(f"[{group_id}/audit] all {len(quality_checks)} checks passed for {rate_date}")
        return True

    def _publish(**context):
        rate_date = context["data_interval_start"].date()

        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        conn = hook.get_conn()
        conn.autocommit = False
        cursor = conn.cursor()

        try:
            cursor.execute(
                f"DELETE FROM {production_table} WHERE rate_date = %s", (rate_date,)
            )
            cursor.execute(
                f"""
                INSERT INTO {production_table} (rate_date, currency, rate)
                SELECT rate_date, currency, rate
                FROM {staging_table}
                WHERE rate_date = %s
                """,
                (rate_date,),
            )
            conn.commit()
            print(f"[{group_id}/publish] swap committed for {rate_date}")

            # clear staging after successful publish
            cursor.execute(
                f"DELETE FROM {staging_table} WHERE rate_date = %s", (rate_date,)
            )
            conn.commit()
            print(f"[{group_id}/publish] staging cleared for {rate_date}")
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()
            conn.close()

    with TaskGroup(group_id=group_id) as tg:
        write = task(_write, task_id="write")()
        audit = ShortCircuitOperator(task_id="audit", python_callable=_audit)
        publish = task(_publish, task_id="publish")()

        write >> audit >> publish

    return tg