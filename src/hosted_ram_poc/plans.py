"""Plan timeline helpers shared by the Scala meter bridge, the legacy metering path, and actuals."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import duckdb

from hosted_ram_poc.models import PlanSegment, hour_floor


def load_plans(con: duckdb.DuckDBPyConnection) -> list[PlanSegment]:
    rows = con.execute(
        """
        SELECT cluster_id, organization_id, region, kind, instance_configuration_id,
               instance_config_name, instance_size_gb, instance_count, availability_zones,
               level, started, stopped, plan_attempt_id, is_hidden,
               instance_configuration_version, coalesce(role, 'data')
        FROM plans
        ORDER BY cluster_id, started, plan_attempt_id
        """
    ).fetchall()
    return [
        PlanSegment(
            cluster_id=r[0],
            organization_id=r[1],
            region=r[2],
            kind=r[3],
            instance_configuration_id=r[4],
            instance_config_name=r[5],
            instance_size_gb=r[6],
            instance_count=r[7],
            availability_zones=r[8],
            level=r[9],
            started=r[10],
            stopped=r[11],
            plan_attempt_id=r[12],
            is_hidden=r[13],
            instance_configuration_version=r[14],
            role=r[15],
        )
        for r in rows
    ]


def overlap_fraction(
    started: datetime, stopped: datetime | None, hour: datetime
) -> float:
    """Fraction of the hour [hour, hour+1h) covered by [started, stopped)."""
    hour = hour_floor(hour)
    hour_end = hour + timedelta(hours=1)
    seg_end = stopped if stopped is not None else hour_end
    start = max(started.astimezone(timezone.utc), hour)
    end = min(seg_end.astimezone(timezone.utc), hour_end)
    if end <= start:
        return 0.0
    return (end - start).total_seconds() / 3600.0
