# include/mock_api.py

from __future__ import annotations
import logging
import time


class MockCRMAPI:
    @staticmethod
    def create_lead(payload: dict, headers: dict = None):
        logging.info(f"mock CRM api called — payload: {payload} | headers: {headers}")
        time.sleep(1)  # rough API latency
        return {"status": 200, "message": "lead created"}


def simulate_slack_alert(message: str):
    with open("/tmp/alerts.log", "a") as f:
        f.write(f"{message}\n")
    logging.info(f"mock slack alert fired: {message}")