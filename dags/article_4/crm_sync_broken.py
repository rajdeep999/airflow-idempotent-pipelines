# dags/article_4/crm_sync_broken.py

from __future__ import annotations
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

with DAG(
    dag_id="crm_sync_broken",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["article-4", "break-it"],
) as dag:

    @task
    def sync_leads_to_crm_broken(**context):
        # anti-pattern: db read and external API call in one loop —
        # a mid-stream failure leaves partial writes, retry duplicates earlier records
        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        leads = hook.get_records(
            "SELECT id, lead_data FROM transformed_leads WHERE date = CURRENT_DATE"
        )

        for lead_id, lead_data in leads:
            MockCRMAPI.create_lead(payload=lead_data)

            # simulated crash — fails on first record to show partial write state
            if lead_id == 1:
                raise Exception("API rate limit exceeded")

    @task
    def notify_dq_status_broken(**context):
        # anti-pattern: notification fires before task confirms success —
        # a crash after the alert means retries spam the channel
        run_id = context["run_id"]

        simulate_slack_alert(f"DQ checks passed for run {run_id} at {datetime.now()}")

        # simulated crash — worker dies after notification escapes
        raise Exception("worker OOM killed after notification")

    sync_leads_to_crm_broken() >> notify_dq_status_broken()