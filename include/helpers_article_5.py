"""
include/helpers_article_5.py

Simulated vendor fetch functions for Article 5.

Mirrors the pattern from include/helpers.py:
  - fetch_rates_clean()     -> correct ISO country codes
  - fetch_rates_corrupted() -> full country names instead of ISO codes
"""

from __future__ import annotations

from datetime import date


def fetch_rates_clean(rate_date: date) -> list[dict]:  # rate_date unused — fixed payload for the exercise
    """Simulated vendor API response — correct ISO 3166 country codes."""
    return [
        {"currency": "USD", "rate": 1.000, "country_code": "US"},
        {"currency": "EUR", "rate": 0.921, "country_code": "EU"},
        {"currency": "GBP", "rate": 0.790, "country_code": "GB"},
    ]


def fetch_rates_corrupted(rate_date: date) -> list[dict]:
    """
    Simulated vendor API response — full country names instead of ISO codes.
    Passes row count and null checks, but downstream joins on country_code return zero rows.
    The distribution check in quality_checks.py catches this; nothing else does.
    """
    return [
        {"currency": "USD", "rate": 1.000, "country_code": "United States"},
        {"currency": "EUR", "rate": 0.921, "country_code": "European Union"},
        {"currency": "GBP", "rate": 0.790, "country_code": "United Kingdom"},
    ]