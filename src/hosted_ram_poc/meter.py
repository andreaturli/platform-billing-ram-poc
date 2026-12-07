"""POC capacity meter: Scala `capacity-meter/` via scala-cli → DuckDB.

Replaces the former Python gauge. Production shape lives in capacity-meter/
(PlanCapacitySampler + CapacityMeterService + UsageApiClient + WatermarkStore).
"""

from __future__ import annotations

import json
import shutil
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb

from hosted_ram_poc.models import Manifest, UsageRecord, hour_floor
from hosted_ram_poc.plans import load_plans

ROOT = Path(__file__).resolve().parents[2]
METER_DIR = ROOT / "capacity-meter"
DEFAULT_WORK = ROOT / ".poc" / "scala"


def work_dir_for(con: duckdb.DuckDBPyConnection, override: Path | None = None) -> Path:
    """Scala I/O next to the DuckDB file so each POC/test DB stays isolated."""
    if override is not None:
        return override
    rows = con.execute("PRAGMA database_list").fetchall()
    db_path = rows[0][2] if rows else ""
    if db_path:
        return Path(db_path).resolve().parent / "scala"
    return DEFAULT_WORK


def _iso_z(ts: datetime) -> str:
    return hour_floor(ts).strftime("%Y-%m-%dT%H:%M:%SZ")


def export_plans_jsonl(con: duckdb.DuckDBPyConnection, path: Path, region: str) -> int:
    plans = [p for p in load_plans(con) if p.region == region]
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for p in plans:
            row = {
                "cluster_id": p.cluster_id,
                "organization_id": p.organization_id,
                "region": p.region,
                "kind": p.kind,
                "instance_configuration_id": p.instance_configuration_id,
                "instance_size_gb": p.instance_size_gb,
                "instance_count": p.instance_count,
                "availability_zones": p.availability_zones,
                "level": p.level,
                "started": p.started.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "stopped": (
                    None
                    if p.stopped is None
                    else p.stopped.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                ),
                "plan_attempt_id": p.plan_attempt_id,
                "is_hidden": p.is_hidden,
                "instance_configuration_version": p.instance_configuration_version,
                "role": p.role,
            }
            f.write(json.dumps(row) + "\n")
    return len(plans)


def _require_scala_cli() -> str:
    exe = shutil.which("scala-cli")
    if not exe:
        raise RuntimeError(
            "scala-cli not found on PATH. Install with: brew install --cask scala-cli"
        )
    return exe


def run_scala_hour(
    *,
    plans_path: Path,
    out_dir: Path,
    watermarks_path: Path,
    region: str,
    hour: datetime,
) -> dict:
    _require_scala_cli()
    out_dir.mkdir(parents=True, exist_ok=True)
    cmd = [
        "scala-cli",
        "run",
        str(METER_DIR),
        "--",
        "--plans",
        str(plans_path),
        "--out",
        str(out_dir),
        "--watermarks",
        str(watermarks_path),
        "--region",
        region,
        "--hour",
        _iso_z(hour),
    ]
    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        check=False,
        cwd=str(METER_DIR),
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"scala-cli failed ({proc.returncode}):\n{proc.stderr or proc.stdout}"
        )
    lines = [ln.strip() for ln in proc.stdout.splitlines() if ln.strip()]
    if not lines:
        raise RuntimeError(f"scala-cli produced no stdout:\n{proc.stderr}")
    return json.loads(lines[-1])


def _parse_instant(value: str) -> datetime:
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    return datetime.fromisoformat(value).astimezone(timezone.utc)


def get_watermark(con: duckdb.DuckDBPyConnection, region: str) -> datetime | None:
    row = con.execute(
        "SELECT last_acked_hour FROM meter_watermark WHERE region = ?", [region]
    ).fetchone()
    return row[0] if row else None


def set_watermark(con: duckdb.DuckDBPyConnection, region: str, hour: datetime) -> None:
    """Advance DuckDB watermark contiguously (mirrors Scala WatermarkStore)."""
    hour = hour_floor(hour)
    current = get_watermark(con, region)
    if current is None:
        con.execute(
            "INSERT INTO meter_watermark (region, last_acked_hour) VALUES (?, ?)",
            [region, hour],
        )
        return
    if hour == current + timedelta(hours=1):
        con.execute(
            "UPDATE meter_watermark SET last_acked_hour = ? WHERE region = ?",
            [hour, region],
        )


def _read_scala_records(out_dir: Path, region: str, hour: datetime) -> list[UsageRecord]:
    hour = hour_floor(hour)
    records_path = out_dir / f"records-{region}.jsonl"
    records: list[UsageRecord] = []
    if records_path.exists():
        with records_path.open(encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                obj = json.loads(line)
                usage_ts = _parse_instant(obj["usage_timestamp"])
                if hour_floor(usage_ts) != hour:
                    continue
                records.append(
                    UsageRecord(
                        id=obj["id"],
                        cluster_id=obj["cluster_id"],
                        organization_id=obj["organization_id"],
                        region=obj["region"],
                        kind=obj["kind"],
                        instance_configuration_id=obj["instance_configuration_id"],
                        instance_config_name=obj["instance_config_name"],
                        level=obj["level"],
                        usage_timestamp=usage_ts,
                        creation_timestamp=_parse_instant(obj["creation_timestamp"]),
                        usage_count=float(obj["usage_count"]),
                        pli=obj["pli"],
                        plan_attempt_id=int(obj["plan_attempt_id"]),
                        is_hidden=bool(obj["is_hidden"]),
                        role=obj.get("role", "data"),
                        instance_configuration_version=obj.get("instance_configuration_version"),
                    )
                )
    return records


def import_scala_output(
    con: duckdb.DuckDBPyConnection,
    out_dir: Path,
    region: str,
    hour: datetime,
    *,
    indexed_at: datetime | None = None,
) -> tuple[list[UsageRecord], Manifest]:
    hour = hour_floor(hour)
    indexed_at = indexed_at or datetime.now(timezone.utc)
    records = _read_scala_records(out_dir, region, hour)

    for r in records:
        con.execute(
            """
            INSERT INTO usage_records VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            ON CONFLICT (id) DO UPDATE SET
                usage_count = excluded.usage_count,
                creation_timestamp = excluded.creation_timestamp,
                indexed_at = excluded.indexed_at
            """,
            [
                r.id,
                r.cluster_id,
                r.organization_id,
                r.region,
                r.kind,
                r.instance_configuration_id,
                r.instance_config_name,
                r.level,
                r.usage_timestamp,
                r.creation_timestamp,
                indexed_at,
                r.usage_count,
                r.pli,
                r.plan_attempt_id,
                r.is_hidden,
                r.role,
                r.instance_configuration_version,
            ],
        )

    manifest_path = out_dir / f"manifest-{region}.jsonl"
    content_hash = ""
    total = sum(r.usage_count for r in records)
    if manifest_path.exists():
        with manifest_path.open(encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                obj = json.loads(line)
                if hour_floor(_parse_instant(obj["hour"])) == hour:
                    content_hash = obj.get("content_hash", "")
                    total = float(obj.get("total_gb_hours", total))

    manifest = Manifest(
        region=region,
        hour=hour,
        record_count=len(records),
        total_gb_hours=total,
        content_hash=content_hash or "scala",
    )
    con.execute(
        """
        INSERT INTO manifests VALUES (?, ?, ?, ?, ?)
        ON CONFLICT (region, hour) DO UPDATE SET
            record_count = excluded.record_count,
            total_gb_hours = excluded.total_gb_hours,
            content_hash = excluded.content_hash
        """,
        [
            manifest.region,
            manifest.hour,
            manifest.record_count,
            manifest.total_gb_hours,
            manifest.content_hash,
        ],
    )
    set_watermark(con, region, hour)
    return records, manifest


def emit_hour(
    con: duckdb.DuckDBPyConnection,
    region: str,
    hour: datetime,
    *,
    indexed_at: datetime | None = None,
    skip: bool = False,
    work_dir: Path | None = None,
) -> tuple[list[UsageRecord], Manifest | None]:
    """Emit (or skip) one region-hour via capacity-meter (scala-cli)."""
    hour = hour_floor(hour)
    if skip:
        return [], None

    work = work_dir_for(con, work_dir)
    plans_path = work / "plans.jsonl"
    out_dir = work / "scala-out"
    wm_path = work / "scala-watermarks.jsonl"
    export_plans_jsonl(con, plans_path, region)
    run_scala_hour(
        plans_path=plans_path,
        out_dir=out_dir,
        watermarks_path=wm_path,
        region=region,
        hour=hour,
    )
    return import_scala_output(con, out_dir, region, hour, indexed_at=indexed_at)


def catch_up(
    con: duckdb.DuckDBPyConnection,
    region: str,
    through_hour: datetime,
    *,
    start_hour: datetime | None = None,
    work_dir: Path | None = None,
) -> list[datetime]:
    """Emit every hour from watermark+1 through through_hour (G1, G5)."""
    through_hour = hour_floor(through_hour)
    watermark = get_watermark(con, region)
    if start_hour is not None:
        cursor = hour_floor(start_hour)
    elif watermark is None:
        raise ValueError("No watermark and no start_hour; seed meter with an explicit start")
    else:
        cursor = watermark + timedelta(hours=1)

    emitted: list[datetime] = []
    while cursor <= through_hour:
        emit_hour(con, region, cursor, work_dir=work_dir)
        emitted.append(cursor)
        cursor += timedelta(hours=1)
    return emitted


def meter_hour_dry(
    con: duckdb.DuckDBPyConnection,
    region: str,
    hour: datetime,
    *,
    work_dir: Path | None = None,
) -> dict[str, float]:
    """Re-meter one hour from current plan state without posting it or moving the watermark."""
    hour = hour_floor(hour)
    work = work_dir_for(con, work_dir) / "dry-run"
    plans_path = work / "plans.jsonl"
    out_dir = work / "out"
    wm_path = work / "watermarks.jsonl"
    wm_path.unlink(missing_ok=True)
    export_plans_jsonl(con, plans_path, region)
    run_scala_hour(
        plans_path=plans_path,
        out_dir=out_dir,
        watermarks_path=wm_path,
        region=region,
        hour=hour,
    )
    return {r.id: r.usage_count for r in _read_scala_records(out_dir, region, hour)}


def check_late_changes(
    con: duckdb.DuckDBPyConnection,
    region: str,
    hours: list[datetime],
    *,
    tolerance: float = 1e-6,
    work_dir: Path | None = None,
) -> list[dict]:
    """Lateness alarm: re-meter already-posted hours and report any that plan state now disagrees with.

    A difference means the metering/plan service committed a change after the hour was posted
    (late at source). Detection only: nothing is re-posted or corrected.
    """
    alarms: list[dict] = []
    for hour in hours:
        hour = hour_floor(hour)
        posted = dict(
            con.execute(
                "SELECT id, usage_count FROM usage_records WHERE region = ? AND usage_timestamp = ?",
                [region, hour],
            ).fetchall()
        )
        now = meter_hour_dry(con, region, hour, work_dir=work_dir)
        changed = sorted(
            i for i in posted.keys() | now.keys()
            if abs(now.get(i, 0.0) - posted.get(i, 0.0)) > tolerance
        )
        if changed:
            alarms.append(
                {
                    "region": region,
                    "hour": hour,
                    "ids": changed,
                    "delta_gb_hours": sum(now.values()) - sum(posted.values()),
                }
            )
    return alarms
