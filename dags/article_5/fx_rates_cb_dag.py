# dags/article_5/fx_rates_cb_dag.py
#
# Article 5 — Fix it
#
# FX Rates pipeline with WAP pattern + Circuit Breaker.
#
# Extends Article 3's WAP pattern with:
#   - Audit reads threshold_config from pipeline_registry (no hardcoded thresholds)
#   - Distribution check catches the vendor country_code corruption
#   - Audit calls trip_breaker() on failure, close_breaker() on success
#   - ShortCircuitOperator blocks publish if circuit is RED
#   - Supports YELLOW (canary) state: same audit, auto-closes or re-trips
#
# Pipeline structure:
#   write_to_staging -> audit_and_decide -> publish_gate -> publish_to_production
#
# How to trigger with corruption:
#   Airflow UI -> fx_rates_cb_dag -> Trigger DAG -> Advanced Options -> Config JSON:
#   {"corrupt": true}   - simulates vendor sending full country names
#   {"corrupt": false}  - clean run, closes breaker if it was RED

from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import ShortCircuitOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from include.circuit_breaker import close_breaker, get_status, trip_breaker
from include.helpers_article_5 import fetch_rates_clean, fetch_rates_corrupted
from include.quality_checks import run_all_checks


STAGING_TABLE = "fx_rates_staging"
PROD_TABLE = "fx_rates"

default_args = {
    "owner": "data-engineering",
    "retries": 0,
}


@dag(
    dag_id="fx_rates_cb_dag",
    description="Article 5 — WAP + Circuit Breaker: audit trips the breaker on distribution shift",
    start_date=datetime(2026, 3, 25),
    schedule=None,
    catchup=False,
    default_args=default_args,
    params={"corrupt": False},  # toggle in Airflow UI: Trigger DAG -> Advanced Options
    tags=["article-5", "fix-it", "circuit-breaker"],
)
def fx_rates_cb_dag():

    @task
    def write_to_staging(**context):
        rate_date = context["data_interval_start"].date()
        corrupt = context["dag_run"].conf.get("corrupt", False)

        rates = fetch_rates_corrupted(rate_date) if corrupt else fetch_rates_clean(rate_date)

        if corrupt:
            print(f"[write] corrupt=true — loading corrupted country codes for {rate_date}")
        else:
            print(f"[write] corrupt=false — loading {len(rates)} clean rows for {rate_date}")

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
            print(f"[write] {len(rates)} rows written to staging for {rate_date}")
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()
            conn.close()

    @task
    def audit_and_decide(**context):
        rate_date = context["data_interval_start"].date()
        registry = get_status(PROD_TABLE)
        config = registry["config"]
        current_status = registry["status"]

        if current_status == "YELLOW":
            print(f"[audit] circuit is YELLOW (canary mode), validating fix for {rate_date}")
        else:
            print(f"[audit] running checks for {rate_date} (current status: {current_status})")

        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        conn = hook.get_conn()
        try:
            cursor = conn.cursor()
            passed, reason = run_all_checks(
                cursor=cursor,
                table=PROD_TABLE,
                staging_table=STAGING_TABLE,
                rate_date=rate_date,
                config=config,
            )
        finally:
            cursor.close()
            conn.close()

        if not passed:
            trip_breaker(PROD_TABLE, reason)
            print(f"[audit] failed: {reason}")
            print("[audit] circuit tripped to RED, downstream DAGs will be blocked")
            raise AirflowSkipException(f"audit failed — circuit tripped: {reason}")

        close_breaker(PROD_TABLE)
        print(f"[audit] all checks passed for {rate_date}, circuit is GREEN")

    def _should_publish(**context):
        status = get_status(PROD_TABLE)["status"]
        if status != "GREEN":
            print(f"[gate] circuit is {status} — skipping publish")
            return False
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
                "SELECT COUNT(*) FROM fx_rates_staging WHERE rate_date = %s",
                (rate_date,),
            )
            row_count = cursor.fetchone()[0]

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
            print(f"[publish] {row_count} rows published to {PROD_TABLE} for {rate_date}")
        except Exception:
            conn.rollback()
            raise
        finally:
            cursor.close()
            conn.close()

    publish_gate = ShortCircuitOperator(
        task_id="publish_gate",
        python_callable=_should_publish,
    )

    write_to_staging() >> audit_and_decide() >> publish_gate >> publish_to_production()


fx_rates_cb_dag()