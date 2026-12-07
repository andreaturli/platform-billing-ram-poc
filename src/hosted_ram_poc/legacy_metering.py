"""Legacy metering path: change-only work items, delete-on-read, one-shot hour bill.

Simulates why the legacy path underbills: dropped/unread items are gone; the hourly
billing step closes an hour by plan `started` once and never revisits (late state
never bills that hour).
"""

from __future__ import annotations

from datetime import datetime, timezone
from hashlib import sha256

import duckdb

from hosted_ram_poc.models import PlanSegment, hour_floor
from hosted_ram_poc.plans import load_plans, overlap_fraction


def work_item_id(
    cluster_id: str,
    plan_attempt_id: int,
    started: datetime,
    instance_configuration_id: str,
) -> str:
    """One work-item id per (deployment, IC, attempt) — deployments have many SKUs."""
    raw = (
        f"{cluster_id}|{instance_configuration_id}|{plan_attempt_id}|"
        f"{started.astimezone(timezone.utc).isoformat()}"
    )
    return sha256(raw.encode()).hexdigest()[:24]


def enqueue_work_items_from_truth(con: duckdb.DuckDBPyConnection) -> int:
    """One work item per truth plan segment (plan-completed events)."""
    plans = load_plans(con)
    n = 0
    for p in plans:
        wid = work_item_id(
            p.cluster_id, p.plan_attempt_id, p.started, p.instance_configuration_id
        )
        exists = con.execute("SELECT 1 FROM legacy_work_items WHERE id = ?", [wid]).fetchone()
        if exists:
            continue
        con.execute(
            """
            INSERT INTO legacy_work_items VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            """,
            [
                wid,
                p.cluster_id,
                p.organization_id,
                p.region,
                p.kind,
                p.instance_configuration_id,
                p.instance_config_name,
                p.instance_size_gb,
                p.instance_count,
                p.availability_zones,
                p.level,
                p.started,
                p.stopped,
                p.plan_attempt_id,
                p.is_hidden,
                p.started,
            ],
        )
        n += 1
    return n


def sync_work_items(
    con: duckdb.DuckDBPyConnection,
    *,
    auth_fail: bool = False,
    drop_ids: set[str] | None = None,
) -> dict[str, int]:
    """Apply work items into legacy_plans, then delete them (delete-on-read).

    auth_fail: simulate an expired admin API credential — items stay, nothing applied.
    drop_ids: delete without applying (lost forever).
    """
    drop_ids = drop_ids or set()
    if auth_fail:
        pending = con.execute("SELECT COUNT(*) FROM legacy_work_items").fetchone()[0]
        return {"applied": 0, "dropped": 0, "skipped_auth": pending}

    rows = con.execute("SELECT * FROM legacy_work_items ORDER BY created_at, id").fetchall()
    applied = 0
    dropped = 0
    for row in rows:
        wid = row[0]
        if wid in drop_ids:
            con.execute("DELETE FROM legacy_work_items WHERE id = ?", [wid])
            dropped += 1
            continue
        con.execute(
            """
            INSERT INTO legacy_plans VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            """,
            list(row[1:15]),
        )
        con.execute("DELETE FROM legacy_work_items WHERE id = ?", [wid])
        applied += 1
    return {"applied": applied, "dropped": dropped, "skipped_auth": 0}


def load_legacy_plans(con: duckdb.DuckDBPyConnection) -> list[PlanSegment]:
    rows = con.execute(
        """
        SELECT cluster_id, organization_id, region, kind, instance_configuration_id,
               instance_config_name, instance_size_gb, instance_count, availability_zones,
               level, started, stopped, plan_attempt_id, is_hidden
        FROM legacy_plans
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
        )
        for r in rows
    ]


def legacy_monetize_hour(
    con: duckdb.DuckDBPyConnection,
    region: str,
    hour: datetime,
) -> dict[str, float | int]:
    """Bill hour H once from legacy_plans known *now*; never revisit (closed hour).

    Uses capacity overlap like the gauge path, but only over legacy_plans state.
    If a plan change was never synced, that capacity is missing forever for closed hours.
    """
    hour = hour_floor(hour)
    already = con.execute(
        "SELECT 1 FROM legacy_closed_hours WHERE region = ? AND hour = ?",
        [region, hour],
    ).fetchone()
    if already:
        return {"billed_rows": 0, "gb_hours": 0.0, "units": 0.0, "already_closed": 1}

    plans = [p for p in load_legacy_plans(con) if p.region == region and not p.is_hidden]
    billed_rows = 0
    total_gb = 0.0
    total_units = 0.0
    now = datetime.now(timezone.utc)

    # Aggregate by cluster+IC+level: a level change splits plans, each priced at its own level
    by_key: dict[tuple[str, str, str], tuple[PlanSegment, float]] = {}
    for plan in plans:
        if plan.capacity_gb <= 0:
            continue
        frac = overlap_fraction(plan.started, plan.stopped, hour)
        if frac <= 0:
            continue
        key = (plan.cluster_id, plan.instance_configuration_id, plan.level)
        gb = plan.capacity_gb * frac
        if key in by_key:
            prev_plan, prev_gb = by_key[key]
            by_key[key] = (prev_plan, prev_gb + gb)
        else:
            by_key[key] = (plan, gb)

    for (cluster_id, ic_id, level), (plan, gb) in by_key.items():
        pli = f"hosted.ram.{plan.instance_config_name}"
        rate_row = con.execute(
            "SELECT price_centicents FROM rates WHERE pli = ? AND region = ? AND level = ?",
            [pli, region, plan.level],
        ).fetchone()
        if rate_row is None:
            continue
        rate = rate_row[0]
        units = gb * rate
        rid = sha256(
            f"legacy|{cluster_id}|{ic_id}|{level}|{hour.isoformat()}".encode()
        ).hexdigest()[:32]
        # The legacy path bills into the metered hour as if selected by started (closed window).
        con.execute(
            """
            INSERT INTO legacy_ledger VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (id) DO NOTHING
            """,
            [
                rid,
                plan.organization_id,
                cluster_id,
                pli,
                region,
                plan.level,
                hour,
                hour,  # indexed_at = hour (pretend billed inside closed window)
                gb,
                rate,
                units,
                "legacy",
            ],
        )
        billed_rows += 1
        total_gb += gb
        total_units += units

    con.execute(
        "INSERT INTO legacy_closed_hours VALUES (?, ?, ?)",
        [region, hour, now],
    )
    return {
        "billed_rows": billed_rows,
        "gb_hours": total_gb,
        "units": total_units,
        "already_closed": 0,
    }


def legacy_pending_work_items(con: duckdb.DuckDBPyConnection) -> int:
    return con.execute("SELECT COUNT(*) FROM legacy_work_items").fetchone()[0]
