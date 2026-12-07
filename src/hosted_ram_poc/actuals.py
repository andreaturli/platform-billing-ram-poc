from __future__ import annotations

from datetime import datetime, timedelta, timezone

import duckdb

from hosted_ram_poc.plans import load_plans
from hosted_ram_poc.models import hour_floor


def synthesize_actuals_from_plans(
    con: duckdb.DuckDBPyConnection,
    region: str,
    hour: datetime,
    *,
    inflate_unbilled_cluster: str | None = None,
    inflate_gb: float = 0.0,
) -> int:
    """Push-style actuals: what hosts would report for this hour.

    Happy path: derive from the same plan state (perfect match).
    Fault demos can add extra running capacity that never got an intent record.
    """
    hour = hour_floor(hour)
    plans = [p for p in load_plans(con) if p.region == region]
    written = 0
    hour_end = hour + timedelta(hours=1)

    # Plan rows split by an org level change are one running instance, so seconds add up.
    instances: dict[tuple[str, str], tuple[float, int]] = {}
    for plan in plans:
        if plan.capacity_gb <= 0:
            continue
        started = plan.started.astimezone(timezone.utc)
        stopped = plan.stopped.astimezone(timezone.utc) if plan.stopped else hour_end
        start = max(started, hour)
        end = min(stopped, hour_end)
        if end <= start:
            continue
        seconds = int((end - start).total_seconds())
        # One synthetic instance id per plan attempt for the hour.
        instance_id = f"{plan.cluster_id}-{plan.instance_configuration_id}-{plan.plan_attempt_id}"
        memory_limit_gb = plan.instance_size_gb * plan.instance_count * plan.availability_zones
        prev = instances.get((plan.cluster_id, instance_id), (memory_limit_gb, 0))
        instances[(plan.cluster_id, instance_id)] = (memory_limit_gb, prev[1] + seconds)

    for (cluster_id, instance_id), (memory_limit_gb, seconds) in instances.items():
        con.execute(
            """
            INSERT INTO actuals VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (cluster_id, instance_id, hour) DO UPDATE SET
                memory_limit_gb = excluded.memory_limit_gb,
                seconds_alive = excluded.seconds_alive
            """,
            [cluster_id, instance_id, region, hour, memory_limit_gb, seconds],
        )
        written += 1

    if inflate_unbilled_cluster and inflate_gb > 0:
        con.execute(
            """
            INSERT INTO actuals VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (cluster_id, instance_id, hour) DO UPDATE SET
                memory_limit_gb = excluded.memory_limit_gb,
                seconds_alive = excluded.seconds_alive
            """,
            [
                inflate_unbilled_cluster,
                f"{inflate_unbilled_cluster}-ghost-1",
                region,
                hour,
                inflate_gb,
                3600,
            ],
        )
        written += 1
    return written
