# dags/article_5/fx_rates_cb_broken.py
#
# Article 5 — Break it (Step 1)
#
# Demonstrates the silent success failure mode: corrupted country codes
# load cleanly because there is no distribution check in the pipeline.
# Row counts pass. No NULLs. Schema matches. Airflow turns green.
# But every downstream join on country_code silently returns zero rows.
#
# This is the same WAP pattern as Article 3 — minus the distribution audit.
# Run this first, then query fx_rates_staging to see the corruption.
# Then run fx_rates_cb_dag.py to see the circuit breaker catch it.

from __future__ import annotations
from datetime import datetime

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from include.helpers_article_5 import fetch_rates_corrupted


default_args = {
    "owner": "data-engineering",
    "retries": 0,
}


@dag(
    dag_id="fx_rates_cb_broken",
    description="Article 5 — no distribution check: silent corruption reaches production",
    start_date=datetime(2026, 3, 25),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["article-5", "break-it"],
)
def fx_rates_cb_broken():

    @task
    def write_to_staging(**context):
        rate_date = context["data_interval_start"].date()
        rates = fetch_rates_corrupted(rate_date)

        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        conn = hook.get_conn()
        conn.autocommit = False
        cursor = conn.cursor()

        try:
            cursor.execute(
                "DELETE FROM fx_rates_staging WHERE rate_date = %s", (rate_date,)
            )
            for row in rates:
                cursor.execute(
                    """
                    INSERT INTO fx_rates_staging (rate_date, currency, rate, country_code)
                    VALUES (%s, %s, %s, %s)
                    """,
                    (rate_date, row["currency"], row["rate"], row["country_code"]),
                )
            conn.commit()
            print(
                f"[write] loaded {len(rates)} rows for {rate_date} — "
                "country_code is full names, not ISO codes"
            )
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()
            conn.close()

    @task
    def publish_to_production(**context):
        # no audit step — row counts pass, no NULLs, schema matches,
        # but downstream joins on country_code silently return zero rows
        rate_date = context["data_interval_start"].date()

        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        conn = hook.get_conn()
        conn.autocommit = False
        cursor = conn.cursor()

        try:
            cursor.execute(
                "DELETE FROM fx_rates WHERE rate_date = %s", (rate_date,)
            )
            cursor.execute(
                """
                INSERT INTO fx_rates (rate_date, currency, rate, country_code)
                SELECT rate_date, currency, rate, country_code
                FROM fx_rates_staging
                WHERE rate_date = %s
                """,
                (rate_date,),
            )
            conn.commit()
            print("[publish] swap committed — corrupted country codes are now in production")
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()
            conn.close()

    write_to_staging() >> publish_to_production()


fx_rates_cb_broken()