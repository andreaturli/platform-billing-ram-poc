from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

import duckdb

from hosted_ram_poc.models import hour_floor


@dataclass(frozen=True)
class ReconcileResult:
    region: str
    hour: datetime
    fleet_gb_hours: float
    billed_gb_hours: float
    free_gb_hours: float
    unattributed_gb_hours: float
    overbilled_gb_hours: float
    quarantined_count: int
    status: str
    detail: str
    coverage_deployments: int


def reconcile_hour(
    con: duckdb.DuckDBPyConnection,
    region: str,
    hour: datetime,
    *,
    free_org_ids: frozenset[str] = frozenset(),
    unattributed_tolerance: float = 0.01,
) -> ReconcileResult:
    """Compare billed intent to host actuals for one region-hour (§5).

    Shares only cluster_id and hour with the billing path.
    """
    hour = hour_floor(hour)

    # Dead man's switch: missing manifest means producer did not ack this hour.
    manifest = con.execute(
        "SELECT record_count, total_gb_hours FROM manifests WHERE region = ? AND hour = ?",
        [region, hour],
    ).fetchone()

    actual_rows = con.execute(
        """
        SELECT cluster_id,
               SUM(memory_limit_gb * seconds_alive / 3600.0) AS gb_hours
        FROM actuals
        WHERE region = ? AND hour = ?
        GROUP BY cluster_id
        """,
        [region, hour],
    ).fetchall()
    actual_by_cluster = {r[0]: float(r[1]) for r in actual_rows}
    fleet = sum(actual_by_cluster.values())

    billed_rows = con.execute(
        """
        SELECT cluster_id, organization_id, SUM(usage_count) AS gb_hours
        FROM ledger
        WHERE region = ? AND usage_timestamp = ?
        GROUP BY cluster_id, organization_id
        """,
        [region, hour],
    ).fetchall()

    billed = 0.0
    free = 0.0
    billed_by_cluster: dict[str, float] = {}
    for cluster_id, org_id, gb in billed_rows:
        gb = float(gb)
        billed_by_cluster[cluster_id] = billed_by_cluster.get(cluster_id, 0.0) + gb
        if org_id in free_org_ids:
            free += gb
        else:
            billed += gb

    reasons = con.execute(
        """
        SELECT reason, COUNT(*) FROM quarantine
        WHERE region = ? AND usage_timestamp = ?
        GROUP BY reason ORDER BY reason
        """,
        [region, hour],
    ).fetchall()
    quarantined = sum(n for _, n in reasons)

    # Unattributed: running actuals with no (or less) billed intent.
    unattributed = 0.0
    overbilled = 0.0
    all_clusters = set(actual_by_cluster) | set(billed_by_cluster)
    for cluster_id in all_clusters:
        a = actual_by_cluster.get(cluster_id, 0.0)
        b = billed_by_cluster.get(cluster_id, 0.0)
        if a > b + unattributed_tolerance:
            unattributed += a - b
        elif b > a + unattributed_tolerance:
            overbilled += b - a

    if manifest is None:
        status = "producer_down"
        detail = "No manifest for this hour (dead man's switch)"
    elif quarantined > 0:
        status = "quarantine"
        by_reason = ", ".join(f"{reason}={n}" for reason, n in reasons)
        detail = f"{quarantined} record(s) in quarantine ({by_reason})"
    elif unattributed > unattributed_tolerance:
        status = "unattributed"
        detail = f"{unattributed:.3f} GB-hours running with no matching bill"
    elif overbilled > unattributed_tolerance:
        status = "overbilled"
        detail = f"{overbilled:.3f} GB-hours billed above actuals"
    else:
        status = "green"
        detail = "ok"

    result = ReconcileResult(
        region=region,
        hour=hour,
        fleet_gb_hours=fleet,
        billed_gb_hours=billed,
        free_gb_hours=free,
        unattributed_gb_hours=unattributed,
        overbilled_gb_hours=overbilled,
        quarantined_count=int(quarantined),
        status=status,
        detail=detail,
        coverage_deployments=len(all_clusters),
    )
    con.execute(
        """
        INSERT INTO reconcile_results VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (region, hour) DO UPDATE SET
            fleet_gb_hours = excluded.fleet_gb_hours,
            billed_gb_hours = excluded.billed_gb_hours,
            free_gb_hours = excluded.free_gb_hours,
            unattributed_gb_hours = excluded.unattributed_gb_hours,
            overbilled_gb_hours = excluded.overbilled_gb_hours,
            quarantined_count = excluded.quarantined_count,
            status = excluded.status,
            detail = excluded.detail,
            coverage_deployments = excluded.coverage_deployments
        """,
        [
            result.region,
            result.hour,
            result.fleet_gb_hours,
            result.billed_gb_hours,
            result.free_gb_hours,
            result.unattributed_gb_hours,
            result.overbilled_gb_hours,
            result.quarantined_count,
            result.status,
            result.detail,
            result.coverage_deployments,
        ],
    )
    return result
