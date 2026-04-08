# dags/article_3/fx_rates_wap.py

from __future__ import annotations
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.python import ShortCircuitOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from include.helpers import fetch_rates, fetch_rates_broken


default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(seconds=10),
}


@dag(
    dag_id="fx_rates_wap",
    description="Article 3 — Write-Audit-Publish: quality gate before production",
    start_date=datetime(2026, 3, 25),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["article-3", "wap"],
)
def fx_rates_wap():

    @task
    def write_to_staging(**context):
        rate_date = context["data_interval_start"].date()
        rates = fetch_rates(rate_date)
        # rates = fetch_rates_broken(rate_date)  # uncomment to test audit gate rejection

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
            print(f"[write] loaded {len(rates)} rows to staging for {rate_date}")
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()
            conn.close()

    def audit_staging(**context):
        """
        Quality gate. Returns True to proceed to publish, False to skip it.

        Checks:
          1. Row count > 0         — data was actually written to staging
          2. No NULLs in key cols  — currency and rate are populated
          3. No negative rates     — rates must be positive values
          4. Rates in decimal range — catches unit shifts (basis points, cents, etc.)
        """
        rate_date = context["data_interval_start"].date()

        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        conn = hook.get_conn()
        cursor = conn.cursor()

        try:
            cursor.execute(
                "SELECT COUNT(*) FROM fx_rates_staging WHERE rate_date = %s",
                (rate_date,),
            )
            row_count = cursor.fetchone()[0]
            if row_count == 0:
                print(f"[audit] FAILED — no rows in staging for {rate_date}")
                return False
            print(f"[audit] row_count check passed ({row_count} rows)")

            cursor.execute(
                """
                SELECT COUNT(*) FROM fx_rates_staging
                WHERE rate_date = %s AND (currency IS NULL OR rate IS NULL)
                """,
                (rate_date,),
            )
            null_count = cursor.fetchone()[0]
            if null_count > 0:
                print(f"[audit] FAILED — {null_count} NULL values in staging for {rate_date}")
                return False
            print("[audit] no_nulls check passed")

            cursor.execute(
                "SELECT COUNT(*) FROM fx_rates_staging WHERE rate_date = %s AND rate < 0",
                (rate_date,),
            )
            negative_count = cursor.fetchone()[0]
            if negative_count > 0:
                print(f"[audit] FAILED — {negative_count} negative rates for {rate_date}")
                return False
            print("[audit] no_negatives check passed")

            # major FX rates against USD as decimals never exceed ~150;
            # a value like 10823 is a unit error, not a valid rate
            cursor.execute(
                """
                SELECT COUNT(*) FROM fx_rates_staging
                WHERE rate_date = %s AND (rate < 0.01 OR rate > 150.0)
                """,
                (rate_date,),
            )
            out_of_range = cursor.fetchone()[0]
            if out_of_range > 0:
                print(
                    f"[audit] FAILED — {out_of_range} rates outside [0.01, 150.0] "
                    f"for {rate_date}"
                )
                return False
            print("[audit] rate_range check passed")

        finally:
            cursor.close()
            conn.close()

        print(f"[audit] all checks passed for {rate_date}, proceeding to publish")
        return True

    @task
    def publish_to_production(**context):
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
            print(f"[publish] swap committed for {rate_date}")

            # clear staging after successful publish
            cursor.execute(
                "DELETE FROM fx_rates_staging WHERE rate_date = %s", (rate_date,)
            )
            conn.commit()
            print(f"[publish] staging cleared for {rate_date}")
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()
            conn.close()

    write = write_to_staging()

    audit = ShortCircuitOperator(
        task_id="audit_staging",
        python_callable=audit_staging,
    )

    publish = publish_to_production()

    write >> audit >> publish


fx_rates_wap()