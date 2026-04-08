from __future__ import annotations
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from article_2.helpers import fetch_rates


default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(seconds=10),
}

with DAG(
    dag_id="fx_rates_idempotent",
    description="Article 2 — Idempotent sink: staging + atomic swap",
    start_date=datetime(2026, 3, 25),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["article-2", "fix-it", "idempotent"],
) as dag:

    @task
    def create_tables():
        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        hook.run("""
            CREATE TABLE IF NOT EXISTS fx_rates (
                rate_date DATE           NOT NULL,
                currency  VARCHAR(3)     NOT NULL,
                rate      NUMERIC(12, 6) NOT NULL,
                PRIMARY KEY (rate_date, currency)
            );

            CREATE TABLE IF NOT EXISTS fx_rates_staging (
                rate_date DATE           NOT NULL,
                currency  VARCHAR(3)     NOT NULL,
                rate      NUMERIC(12, 6) NOT NULL
            );
        """)

    @task
    def load_to_staging(**context):
        rate_date = context["data_interval_start"].date()
        rates = fetch_rates(rate_date)

        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        conn = hook.get_conn()
        cursor = conn.cursor()

        try:
            cursor.execute("TRUNCATE fx_rates_staging")
            conn.commit()
            print("[staging] truncated, writing fresh batch")

            for i, row in enumerate(rates):
                cursor.execute(
                    "INSERT INTO fx_rates_staging (rate_date, currency, rate) "
                    "VALUES (%s, %s, %s)",
                    (rate_date, row["currency"], row["rate"]),
                )
                # uncomment to simulate mid-stream failure
                # if i == 2:
                #     conn.rollback()
                #     raise Exception(f"Simulated network failure after row {i + 1}")

            conn.commit()
            print(f"[staging] wrote {len(rates)} rows")
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()
            conn.close()

    @task
    def atomic_swap(**context):
        rate_date = context["data_interval_start"].date()
        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        conn = hook.get_conn()
        cursor = conn.cursor()

        try:
            cursor.execute(
                "SELECT COUNT(*) FROM fx_rates_staging WHERE rate_date = %s",
                (rate_date,)
            )
            staging_count = cursor.fetchone()[0]
            if staging_count == 0:
                raise ValueError(f"staging empty for {rate_date}, refusing swap")

            cursor.execute("DELETE FROM fx_rates WHERE rate_date = %s", (rate_date,))
            cursor.execute("""
                INSERT INTO fx_rates (rate_date, currency, rate)
                SELECT rate_date, currency, rate
                FROM fx_rates_staging
                WHERE rate_date = %s
            """, (rate_date,))

            conn.commit()
            print(f"[swap] committed for {rate_date}")

            # clear staging so a failed next run doesn't see stale rows
            cursor.execute("TRUNCATE fx_rates_staging")
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()
            conn.close()

    @task
    def verify_idempotency(**context):
        rate_date = context["data_interval_start"].date()
        expected = fetch_rates(rate_date)

        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        actual_rows = hook.get_records(
            "SELECT currency, rate FROM fx_rates WHERE rate_date = %s ORDER BY currency",
            parameters=(rate_date,)
        )

        print(f"[verify] {rate_date}: {len(actual_rows)} rows found")
        if len(actual_rows) != len(expected):
            raise ValueError(
                f"idempotency check failed — got {len(actual_rows)}, expected {len(expected)}"
            )
        print("[verify] row count matches, pipeline is idempotent")

    create_tables() >> load_to_staging() >> atomic_swap() >> verify_idempotency()