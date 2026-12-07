"""Conservation ledger: fleet = billed + free + unattributed (close gate)."""

from __future__ import annotations

from datetime import datetime

import duckdb

from hosted_ram_poc.models import hour_floor
from hosted_ram_poc.reconcile import reconcile_hour


def close_hour(
    con: duckdb.DuckDBPyConnection,
    region: str,
    hour: datetime,
    *,
    free_org_ids: frozenset[str] = frozenset(),
    residual_tolerance: float = 0.01,
) -> dict:
    """Require fleet ≈ billed + free + unattributed before hour close."""
    hour = hour_floor(hour)
    result = reconcile_hour(con, region, hour, free_org_ids=free_org_ids)
    accounted = (
        result.billed_gb_hours + result.free_gb_hours + result.unattributed_gb_hours
    )
    residual = result.fleet_gb_hours - accounted - result.overbilled_gb_hours

    if result.status in ("producer_down", "quarantine"):
        status = "blocked"
        detail = result.detail
    elif abs(residual) > residual_tolerance:
        status = "leak"
        detail = (
            f"residual={residual:.3f} (fleet={result.fleet_gb_hours:.3f} "
            f"accounted={accounted:.3f}) reconcile={result.status}"
        )
    else:
        status = "closed"
        detail = (
            f"fleet={result.fleet_gb_hours:.3f} = "
            f"billed={result.billed_gb_hours:.3f} + "
            f"free={result.free_gb_hours:.3f} + "
            f"unattributed={result.unattributed_gb_hours:.3f}"
        )

    con.execute(
        """
        INSERT INTO conservation_closes VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (region, hour) DO UPDATE SET
            fleet_gb_hours = excluded.fleet_gb_hours,
            billed_gb_hours = excluded.billed_gb_hours,
            free_gb_hours = excluded.free_gb_hours,
            unattributed_gb_hours = excluded.unattributed_gb_hours,
            residual_gb_hours = excluded.residual_gb_hours,
            status = excluded.status,
            detail = excluded.detail
        """,
        [
            region,
            hour,
            result.fleet_gb_hours,
            result.billed_gb_hours,
            result.free_gb_hours,
            result.unattributed_gb_hours,
            residual,
            status,
            detail,
        ],
    )
    return {
        "hour": hour,
        "status": status,
        "fleet_gb_hours": result.fleet_gb_hours,
        "billed_gb_hours": result.billed_gb_hours,
        "free_gb_hours": result.free_gb_hours,
        "unattributed_gb_hours": result.unattributed_gb_hours,
        "residual_gb_hours": residual,
        "detail": detail,
        "ok": status == "closed",
    }


def close_hours(
    con: duckdb.DuckDBPyConnection,
    region: str,
    hours: list[datetime],
    **kwargs,
) -> dict:
    rows = [close_hour(con, region, h, **kwargs) for h in hours]
    return {"ok": all(r["ok"] for r in rows), "hours": rows}
