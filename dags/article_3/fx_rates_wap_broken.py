# dags/article_3/fx_rates_wap_broken.py
#
# Article 3 — Break it (Step 1)
#
# Demonstrates what happens when corrupted data reaches production
# with no audit gate. Run this first, then query fx_rates to see
# the silent corruption. Then run fx_rates_wap to see the audit
# gate block the same data.

from __future__ import annotations
from datetime import datetime

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from include.helpers import fetch_rates_broken   # 10,000x wrong, silently


default_args = {
    "owner": "data-engineering",
    "retries": 0,
}


@dag(
    dag_id="fx_rates_wap_broken",
    description="Article 3 — no audit gate: silent corruption reaches production",
    start_date=datetime(2026, 3, 25),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["article-3", "break-it"],
)
def fx_rates_wap_broken():

    @task
    def write_to_staging(**context):
        rate_date = context["data_interval_start"].date()
        rates = fetch_rates_broken(rate_date)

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
                    "INSERT INTO fx_rates_staging (rate_date, currency, rate) "
                    "VALUES (%s, %s, %s)",
                    (rate_date, row["currency"], row["rate"]),
                )
            conn.commit()
            print(f"[write] loaded {len(rates)} rows — rates are 10,000x wrong")
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()
            conn.close()

    @task
    def publish_to_production(**context):
        # no audit step — swap runs unconditionally, bad data reaches production silently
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
                INSERT INTO fx_rates (rate_date, currency, rate)
                SELECT rate_date, currency, rate
                FROM fx_rates_staging
                WHERE rate_date = %s
                """,
                (rate_date,),
            )
            conn.commit()
            print("[publish] swap committed — bad data is now in production")
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()
            conn.close()

    write_to_staging() >> publish_to_production()


fx_rates_wap_broken()