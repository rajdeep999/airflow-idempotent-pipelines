from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import csv
from pathlib import Path


@dag(
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["article_1"],
)
def fx_rates_naive():

    @task
    def create_table():
        hook = PostgresHook(postgres_conn_id="postgres_warehouse")
        hook.run("""
            CREATE TABLE IF NOT EXISTS fx_rates (
                rate_date DATE,
                currency VARCHAR(3),
                rate NUMERIC(10, 4)
            );
        """)

    @task
    def load_rates(**context):
        # datetime.now() means every re-run stamps today, not the scheduled date
        hook = PostgresHook(postgres_conn_id="postgres_warehouse")

        csv_path = Path(__file__).parent.parent.parent / "include" / "fx_rates.csv"
        with open(csv_path) as f:
            reader = csv.DictReader(f)
            rows = [(datetime.now().date(), r["currency"], r["rate"]) for r in reader]

        hook.insert_rows(
            table="fx_rates",
            rows=rows,
            target_fields=["rate_date", "currency", "rate"],
        )

    create_table() >> load_rates()


fx_rates_naive()