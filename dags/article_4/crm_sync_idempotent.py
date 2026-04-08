# dags/article_4/crm_sync_idempotent.py

from __future__ import annotations
import hashlib
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from include.mock_api import MockCRMAPI, simulate_slack_alert


default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(seconds=10),
}


def make_idempotency_key(run_id: str, internal_id: str) -> str:
    raw = f"{run_id}_{internal_id}"
    return hashlib.sha256(raw.encode()).hexdigest()[:32]


with DAG(
    dag_id="crm_sync_idempotent",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["article-4", "fix-it"],
) as dag:

    @task
    def stage_crm_payload(**context):
        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        hook.run("""
            INSERT INTO crm_sync_outbox (lead_id, payload, sync_status)
            SELECT id, lead_data, 'pending'
            FROM transformed_leads
            WHERE date = CURRENT_DATE
            ON CONFLICT (lead_id) DO NOTHING
        """)
        logging.info("[stage] payloads written to outbox")

    @task
    def execute_crm_sync(**context):
        run_id = context["run_id"]
        hook = PostgresHook(postgres_conn_id="postgres_warehouse")

        pending_records = hook.get_records(
            "SELECT lead_id, payload FROM crm_sync_outbox WHERE sync_status = 'pending'"
        )

        for lead_id, payload in pending_records:
            idemp_key = make_idempotency_key(run_id, str(lead_id))

            MockCRMAPI.create_lead(
                payload=payload,
                headers={"Idempotency-Key": idemp_key},
            )

            hook.run(
                "UPDATE crm_sync_outbox SET sync_status = 'done' WHERE lead_id = %s",
                parameters=[lead_id],
            )

            # simulated crash — fails halfway, retry is safe because local state is checkpointed
            if lead_id == 1:
                raise Exception("API rate limit exceeded")

    @task
    def notify_dq_status_fixed(**context):
        run_id = context["run_id"]
        hook = PostgresHook(postgres_conn_id="postgres_warehouse")

        already_sent = hook.get_first(
            "SELECT 1 FROM alert_outbox WHERE run_id = %s",
            parameters=[run_id],
        )

        if already_sent:
            logging.info(f"[notify] alert already sent for {run_id}, skipping")
            return

        simulate_slack_alert(f"DQ checks passed for run {run_id} at {datetime.now()}")

        hook.run("""
            INSERT INTO alert_outbox (run_id, sent_at)
            VALUES (%s, NOW())
            ON CONFLICT DO NOTHING
        """, parameters=[run_id])

        # simulated crash — worker dies after alert, retry will find the lock and skip
        raise Exception("worker OOM killed after alert")

    stage_crm_payload() >> execute_crm_sync() >> notify_dq_status_fixed()