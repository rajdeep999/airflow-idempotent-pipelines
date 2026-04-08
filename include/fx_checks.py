"""
include/fx_checks.py

Reusable quality check functions for the WAP audit gate.

Each function follows the signature:
    check_fn(cursor, table_name: str, rate_date: date) -> bool

This contract lets wap_task_group() run any check generically
without knowing its internals. Add new checks here and pass them
into any pipeline using the factory.
"""

from __future__ import annotations
from datetime import date

RATE_MIN = 0.01
RATE_MAX = 150.0


def check_row_count(cursor, table: str, rate_date: date) -> bool:
    """Fails if no rows were loaded for this date."""
    cursor.execute(
        f"SELECT COUNT(*) FROM {table} WHERE rate_date = %s", (rate_date,)
    )
    count = cursor.fetchone()[0]
    if count == 0:
        print(f"[check_row_count] failed — 0 rows in {table} for {rate_date}")
        return False
    print(f"[check_row_count] passed ({count} rows)")
    return True


def check_no_nulls(cursor, table: str, rate_date: date) -> bool:
    """Fails if any currency or rate value is NULL."""
    cursor.execute(
        f"""
        SELECT COUNT(*) FROM {table}
        WHERE rate_date = %s AND (currency IS NULL OR rate IS NULL)
        """,
        (rate_date,),
    )
    count = cursor.fetchone()[0]
    if count > 0:
        print(f"[check_no_nulls] failed — {count} NULLs in {table} for {rate_date}")
        return False
    print("[check_no_nulls] passed")
    return True


def check_no_negatives(cursor, table: str, rate_date: date) -> bool:
    """Fails if any rate is negative."""
    cursor.execute(
        f"SELECT COUNT(*) FROM {table} WHERE rate_date = %s AND rate < 0",
        (rate_date,),
    )
    count = cursor.fetchone()[0]
    if count > 0:
        print(f"[check_no_negatives] failed — {count} negative rates for {rate_date}")
        return False
    print("[check_no_negatives] passed")
    return True


def check_rate_range(cursor, table: str, rate_date: date) -> bool:
    """Fails if any rate falls outside [RATE_MIN, RATE_MAX] — catches unit shift errors."""
    cursor.execute(
        f"""
        SELECT COUNT(*) FROM {table}
        WHERE rate_date = %s AND (rate < %s OR rate > %s)
        """,
        (rate_date, RATE_MIN, RATE_MAX),
    )
    count = cursor.fetchone()[0]
    if count > 0:
        print(
            f"[check_rate_range] failed — {count} rates outside "
            f"[{RATE_MIN}, {RATE_MAX}] for {rate_date}"
        )
        return False
    print(f"[check_rate_range] passed (range [{RATE_MIN}, {RATE_MAX}])")
    return True