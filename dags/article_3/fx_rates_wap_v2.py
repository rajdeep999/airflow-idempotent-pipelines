# dags/article_3/fx_rates_wap_v2.py
#
# Article 3 — WAP via factory
#
# Same behaviour as fx_rates_wap.py, built using wap_task_group().
# The caller provides fetch logic and quality checks; the factory handles the rest.

from __future__ import annotations
from datetime import datetime

from airflow.decorators import dag

from include.helpers import fetch_rates, fetch_rates_broken
from include.fx_checks import (
    check_row_count,
    check_no_nulls,
    check_no_negatives,
    check_rate_range,
)
from include.wap_factory import wap_task_group


@dag(
    dag_id="fx_rates_wap_v2",
    description="Article 3 — WAP via factory: same guarantees, one function call",
    start_date=datetime(2026, 3, 25),
    schedule=None,
    catchup=False,
    tags=["article-3", "wap", "factory"],
)
def fx_rates_wap_v2():
    wap_task_group(
        group_id="fx_rates",
        staging_table="fx_rates_staging",
        production_table="fx_rates",
        fetch_callable=fetch_rates,
        # fetch_callable=fetch_rates_broken,  # uncomment to test audit gate rejection
        quality_checks=[
            check_row_count,
            check_no_nulls,
            check_no_negatives,
            check_rate_range,
        ],
    )


fx_rates_wap_v2()