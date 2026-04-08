from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock

import pytest

from dags.article_1.fx_rates_naive_idempotent import load_rates

FIXED_DATE = date(2026, 1, 1)


def get_row_count(cursor, rate_date):
    cursor.execute(
        "SELECT COUNT(*) FROM fx_rates WHERE rate_date = %s",
        (rate_date,)
    )
    return cursor.fetchone()[0]


def test_fx_rates_idempotency(warehouse_cursor):
    mock_context = {
        "data_interval_start": MagicMock(date=lambda: FIXED_DATE)
    }

    # .function unwraps the @task decorator to access the raw callable
    raw_load_rates_func = load_rates.function

    # first run
    raw_load_rates_func(**mock_context)
    count_after_first = get_row_count(warehouse_cursor, FIXED_DATE)

    # second run — same context
    raw_load_rates_func(**mock_context)
    count_after_second = get_row_count(warehouse_cursor, FIXED_DATE)

    assert count_after_first == count_after_second, (
        f"idempotency violation: first run {count_after_first} rows, "
        f"second run {count_after_second} rows for {FIXED_DATE}"
    )
    assert count_after_first == 4  # fx_rates.csv contains 4 currency rows