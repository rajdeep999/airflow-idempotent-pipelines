"""
include/quality_checks.py

Composable quality check functions for Article 5.

Each function:
  - Takes (cursor, table, rate_date, config) as arguments
  - Returns (passed: bool, reason: str)
  - Is pure — no side effects, no state transitions

The audit task in each DAG calls run_all_checks(), which runs every
configured check and returns the first failure reason.

Which checks run, and with what thresholds, is controlled by
threshold_config in pipeline_registry — not hardcoded here.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timezone

log = logging.getLogger(__name__)


def check_row_count(
    cursor, table: str, rate_date: date, config: dict
) -> tuple[bool, str]:
    """Fail if fewer than config['min_rows'] rows exist for rate_date."""
    min_rows = config.get("min_rows", 1)

    cursor.execute(
        f"SELECT COUNT(*) FROM {table} WHERE rate_date = %s",
        (rate_date,),
    )
    count = cursor.fetchone()[0]

    if count < min_rows:
        return False, f"row count {count} below minimum {min_rows}"
    return True, ""


def check_required_currencies(
    cursor, table: str, rate_date: date, config: dict
) -> tuple[bool, str]:
    """Fail if any currency in config['required_currencies'] is missing."""
    required = set(config.get("required_currencies", []))
    if not required:
        return True, ""

    cursor.execute(
        f"SELECT ARRAY_AGG(currency) FROM {table} WHERE rate_date = %s",
        (rate_date,),
    )
    result = cursor.fetchone()[0]
    present = set(result) if result else set()
    missing = required - present

    if missing:
        return False, f"required currencies missing: {sorted(missing)}"
    return True, ""


def check_rate_bounds(
    cursor, table: str, rate_date: date, config: dict
) -> tuple[bool, str]:
    """Fail if any rate exceeds config['max_rate']."""
    max_rate = config.get("max_rate", 1000)

    cursor.execute(
        f"SELECT COUNT(*) FROM {table} WHERE rate_date = %s AND rate > %s",
        (rate_date, max_rate),
    )
    bad = cursor.fetchone()[0]

    if bad > 0:
        return False, f"{bad} rows have rate > {max_rate}"
    return True, ""


def check_country_code_distribution(
    cursor, table: str, rate_date: date, config: dict
) -> tuple[bool, str]:
    """
    Fail if more than config['max_unknown_pct'] of country_code values
    are longer than 3 characters (not valid ISO 3166 codes).
    """
    max_pct = config.get("max_unknown_pct", 0.10)

    cursor.execute(
        f"""
        SELECT
            COUNT(*) FILTER (WHERE length(country_code) > 3)::float AS bad_count,
            COUNT(*)::float AS total_count
        FROM {table}
        WHERE rate_date = %s
        """,
        (rate_date,),
    )
    row = cursor.fetchone()
    if not row or row[1] == 0:
        return True, ""

    bad_count, total_count = row
    bad_pct = bad_count / total_count

    if bad_pct > max_pct:
        return (
            False,
            f"country_code distribution shift: {bad_pct:.1%} of values exceed 3 chars "
            f"(threshold: {max_pct:.0%})",
        )
    return True, ""


def check_volume_anomaly(
    cursor, table: str, rate_date: date, config: dict
) -> tuple[bool, str]:
    """
    Fail if today's row count deviates more than config['z_score_threshold']
    standard deviations from the historical daily average.
    Skipped silently if fewer than 7 days of history exist.
    """
    threshold = config.get("z_score_threshold", 3.0)

    cursor.execute(
        f"SELECT COUNT(*) FROM {table} WHERE rate_date = %s",
        (rate_date,),
    )
    today_count = cursor.fetchone()[0]

    cursor.execute(
        f"""
        SELECT AVG(cnt)::float, STDDEV(cnt)::float
        FROM (
            SELECT rate_date, COUNT(*) AS cnt
            FROM {table}
            WHERE rate_date < %s
            GROUP BY rate_date
        ) daily
        """,
        (rate_date,),
    )
    stats = cursor.fetchone()

    if not stats or stats[0] is None or stats[1] is None or stats[1] == 0:
        log.info("check_volume_anomaly: insufficient history for '%s', skipping", table)
        return True, ""

    avg, std = stats
    z = (today_count - avg) / std

    if abs(z) > threshold:
        return (
            False,
            f"volume anomaly: z-score {z:.2f} exceeds ±{threshold} "
            f"(today: {today_count} rows, avg: {avg:.1f} ± {std:.1f})",
        )
    return True, ""


def check_freshness(
    cursor, table: str, rate_date: date, config: dict
) -> tuple[bool, str]:
    """Fail if the most recent loaded_at is older than config['max_stale_hours']."""
    max_hours = config.get("max_stale_hours", 25)

    cursor.execute(f"SELECT MAX(loaded_at) FROM {table}")
    last_loaded = cursor.fetchone()[0]

    if last_loaded is None:
        return False, f"'{table}' has no loaded_at timestamps"

    # loaded_at is TIMESTAMP (no tz) — utcnow() matches; revisit if schema changes
    hours_stale = (datetime.utcnow() - last_loaded).total_seconds() / 3600
    if hours_stale > max_hours:
        return (
            False,
            f"freshness violation: last load was {hours_stale:.1f}h ago (sla: {max_hours}h)",
        )
    return True, ""


def run_all_checks(
    cursor,
    table: str,
    staging_table: str,
    rate_date: date,
    config: dict,
) -> tuple[bool, str]:
    """
    Run all checks configured for this table.

    Checks run against staging_table (WAP audit stage), except freshness
    which checks the production table (loaded_at reflects last publish).

    Returns (all_passed, first_failure_reason).
    """
    checks = [
        lambda: check_row_count(cursor, staging_table, rate_date, config),
        lambda: check_required_currencies(cursor, staging_table, rate_date, config),
        lambda: check_rate_bounds(cursor, staging_table, rate_date, config),
        lambda: check_country_code_distribution(cursor, staging_table, rate_date, config),
        lambda: check_volume_anomaly(cursor, staging_table, rate_date, config),
        lambda: check_freshness(cursor, table, rate_date, config),
    ]

    for check in checks:
        passed, reason = check()
        if not passed:
            return False, reason

    return True, ""