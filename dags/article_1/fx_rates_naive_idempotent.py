from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import csv
from pathlib import Path


@task
def create_table():
    hook = PostgresHook(postgres_conn_id="postgres_warehouse")
    hook.run("""
        CREATE TABLE IF NOT EXISTS fx_rates (
            rate_date   DATE,
            currency    VARCHAR(3),
            rate        NUMERIC(10, 4),
            UNIQUE (rate_date, currency)
        );
    """)


@task
def load_rates(**context):
    rate_date = context["data_interval_start"].date()
    hook = PostgresHook(postgres_conn_id="postgres_warehouse")

    csv_path = Path(__file__).parent.parent.parent / "include" / "fx_rates.csv"
    with open(csv_path) as f:
        reader = csv.DictReader(f)
        rows = list(reader)

    conn = hook.get_conn()
    cursor = conn.cursor()

    for row in rows:
        cursor.execute("""
            INSERT INTO fx_rates (rate_date, currency, rate)
            VALUES (%s, %s, %s)
            ON CONFLICT (rate_date, currency)
            DO UPDATE SET rate = EXCLUDED.rate;
        """, (rate_date, row["currency"], row["rate"]))

    conn.commit()


@dag(
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["article_1"],
)
def fx_rates_naive_idempotent():
    create_table() >> load_rates()


fx_rates_naive_idempotent()