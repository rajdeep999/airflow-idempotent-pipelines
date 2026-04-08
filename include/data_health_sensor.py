"""
include/data_health_sensor.py

Custom Airflow sensor that reads pipeline_registry before
allowing a downstream DAG to proceed.

Uses PostgresHook with the same connection ID as the rest of the series.

Key design: mode='reschedule'
    Releases the worker slot between pokes — zero compute cost while waiting.
    Use mode='poke' only for very short expected wait times.
"""

from __future__ import annotations

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sensors.base import BaseSensorOperator

POSTGRES_CONN_ID = "postgres_warehouse"


class DataHealthSensor(BaseSensorOperator):
    """
    Blocks a downstream DAG if its upstream table's circuit is RED or YELLOW.

    Args:
        upstream_table: The table_name key in pipeline_registry to check.

    Raises:
        ValueError if the table is not registered in pipeline_registry.
    """

    template_fields = ("upstream_table",)

    def __init__(self, upstream_table: str, **kwargs) -> None:
        super().__init__(**kwargs)
        self.upstream_table = upstream_table

    def poke(self, context: dict) -> bool:
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = hook.get_conn()
        try:
            cursor = conn.cursor()
            cursor.execute(
                """
                SELECT status, failure_reason
                FROM pipeline_registry
                WHERE table_name = %s
                """,
                (self.upstream_table,),
            )
            row = cursor.fetchone()
        finally:
            cursor.close()
            conn.close()

        if row is None:
            raise ValueError(
                f"'{self.upstream_table}' not found in pipeline_registry"
            )

        status, reason = row

        if status == "GREEN":
            self.log.info("'%s' is GREEN — proceeding", self.upstream_table)
            return True

        self.log.warning(
            "'%s' is %s | %s",
            self.upstream_table,
            status,
            reason or "no reason recorded",
        )
        return False