"""
dags/article_5/sensor_factory.py

Config-driven sensor generation.

Instead of manually adding a DataHealthSensor to every new DAG,
call attach_health_sensor(dag, 'my_table') and the sensor is
generated from the registry automatically.

Adding a sensor means inserting one row into pipeline_registry —
the safe path is automatic rather than something each DAG has to opt into.
"""

from __future__ import annotations

import logging

from airflow import DAG

from include.data_health_sensor import DataHealthSensor
from include.db import get_hook

log = logging.getLogger(__name__)


def attach_health_sensor(
    dag_instance: DAG,
    downstream_table: str,
    poke_interval: int = 60,
    timeout: int = 86400,
) -> DataHealthSensor | None:
    """
    Look up the upstream dependency for downstream_table in the registry.
    If one exists, return a configured DataHealthSensor.
    If not, return None — caller handles the no-sensor case.

    Returns:
        DataHealthSensor | None

    Example:
        sensor = attach_health_sensor(dag, 'revenue_daily')
        if sensor:
            sensor >> transform >> load
        else:
            transform >> load
    """
    hook = get_hook()
    row = hook.get_first(
        """
        SELECT upstream_dep
        FROM pipeline_registry
        WHERE table_name = %s
          AND upstream_dep IS NOT NULL
        """,
        parameters=[downstream_table],
    )

    if row is None or row[0] is None:
        log.info(
            "sensor_factory: no upstream dependency for '%s' — no sensor created",
            downstream_table,
        )
        return None

    upstream = row[0]
    log.info(
        "sensor_factory: '%s' depends on '%s' — creating DataHealthSensor",
        downstream_table,
        upstream,
    )

    return DataHealthSensor(
        task_id=f"check_{upstream}_health",
        upstream_table=upstream,
        mode="reschedule",
        poke_interval=poke_interval,
        timeout=timeout,
        dag=dag_instance,
    )