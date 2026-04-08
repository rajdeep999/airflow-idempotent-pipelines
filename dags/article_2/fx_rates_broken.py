from __future__ import annotations
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from article_2.helpers import fetch_rates


default_args = {
    "owner": "data-engineering",
    "retries": 0,
}

with DAG(
    dag_id="fx_rates_broken",
    description="Article 2 — Idempotent sink: staging + atomic swap",
    start_date=datetime(2024, 3, 25),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["article-2", "break-it", "hook-version"],
) as dag:

    @task
    def create_tables():
        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        hook.run("""
            CREATE TABLE IF NOT EXISTS fx_rates_raw (
                rate_date DATE           NOT NULL,
                currency  VARCHAR(3)     NOT NULL,
                rate      NUMERIC(12, 6) NOT NULL
            );
        """)

    @task
    def load_fx_rates_broken(**context):
        rate_date = context["data_interval_start"].date()
        rates = fetch_rates(rate_date)

        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        conn = hook.get_conn()
        cursor = conn.cursor()

        try:
            for i, row in enumerate(rates):
                cursor.execute(
                    "INSERT INTO fx_rates_raw (rate_date, currency, rate) VALUES (%s, %s, %s)",
                    (rate_date, row["currency"], row["rate"]),
                )
                # committing per row so a mid-stream failure leaves partial data
                conn.commit()

                if i == 2:
                    raise Exception(f"Simulated failure after row {i + 1}")
        finally:
            cursor.close()
            conn.close()

    @task(trigger_rule="all_done")  # runs even if load fails
    def verify_row_count(**context):
        rate_date = context["data_interval_start"].date()
        hook = PostgresHook(postgres_conn_id="postgres_warehouse")

        count = hook.get_first(
            "SELECT COUNT(*) FROM fx_rates_raw WHERE rate_date = %s",
            parameters=(rate_date,)
        )[0]

        print(f"[verify] fx_rates_raw count for {rate_date}: {count}")
        if count != 6:
            print(f"[verify] Data integrity issue — {count} rows instead of 6.")

    create_tables() >> load_fx_rates_broken() >> verify_row_count()