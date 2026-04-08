# dags/article_5/revenue_daily_dag.py
#
# Article 5 — Verify it (the sleeping sensor)
#
# Downstream pipeline that reads from fx_rates.
# Guarded by DataHealthSensor — will not execute if fx_rates circuit is RED.
#
# What to observe in the Airflow UI:
#   - When fx_rates is RED: check_fx_rates_health shows "up for reschedule"
#     No worker slot consumed. No downstream tasks start.
#   - When fx_rates returns GREEN: sensor succeeds on next poke (60s in dev),
#     transform and load tasks run automatically. No manual intervention.

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from include.data_health_sensor import DataHealthSensor


default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(seconds=10),
}


@dag(
    dag_id="revenue_daily_dag",
    description="Article 5 — downstream DAG blocked by DataHealthSensor when fx_rates is RED",
    start_date=datetime(2026, 3, 25),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["article-5", "verify-it", "downstream"],
)
def revenue_daily_dag():

    # checks pipeline_registry before any downstream task runs
    # mode='reschedule': releases worker slot between checks
    # poke_interval=60: every 60s in dev (use 600 in production)
    health_gate = DataHealthSensor(
        task_id="check_fx_rates_health",
        upstream_table="fx_rates",
        mode="reschedule",
        poke_interval=60,
        timeout=86400,
    )

    @task
    def transform_revenue(**context):
        # simulates revenue calculation that joins on country_code
        rate_date = context["data_interval_start"].date()
        print(f"[transform] processing revenue for {rate_date}")

        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        conn = hook.get_conn()
        try:
            cursor = conn.cursor()
            cursor.execute(
                "SELECT currency, rate, country_code FROM fx_rates WHERE rate_date = %s",
                (rate_date,),
            )
            rates = cursor.fetchall()
        finally:
            cursor.close()
            conn.close()

        if not rates:
            raise ValueError(
                f"no fx_rates found for {rate_date} — sensor should have blocked this run"
            )

        print(f"[transform] found {len(rates)} rate rows:")
        for r in rates:
            print(f"  currency={r[0]}, rate={r[1]}, country_code={r[2]}")

        revenue_rows = [
            {"currency": r[0], "revenue_usd": round(10000 * float(r[1]), 2), "country_code": r[2]}
            for r in rates
        ]

        return revenue_rows

    @task
    def load_revenue(revenue_rows: list[dict], **context):
        rate_date = context["data_interval_start"].date()

        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        conn = hook.get_conn()
        conn.autocommit = False
        cursor = conn.cursor()

        try:
            cursor.execute(
                "DELETE FROM revenue_daily WHERE revenue_date = %s", (rate_date,)
            )
            for row in revenue_rows:
                cursor.execute(
                    """
                    INSERT INTO revenue_daily (revenue_date, currency, revenue_usd, country_code)
                    VALUES (%s, %s, %s, %s)
                    """,
                    (rate_date, row["currency"], row["revenue_usd"], row["country_code"]),
                )
            conn.commit()
            print(f"[load] {len(revenue_rows)} rows written to revenue_daily for {rate_date}")

            cursor.execute(
                "SELECT revenue_date, currency, revenue_usd, country_code "
                "FROM revenue_daily WHERE revenue_date = %s",
                (rate_date,),
            )
            print("[load] revenue_daily content:")
            for r in cursor.fetchall():
                print(f"  {r}")
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()
            conn.close()

    revenue = transform_revenue()
    health_gate >> revenue
    load_revenue(revenue)


revenue_daily_dag()