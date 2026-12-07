"""Mini pipeline hops: meter → usage API → Glue → usage_shaped → priced_costs.

Each hop stores a content hash so a broken transform fails the chain.
"""

from __future__ import annotations

import json
from datetime import datetime
from hashlib import sha256

import duckdb

from hosted_ram_poc.models import hour_floor
from hosted_ram_poc.pricing import price_pending


HOPS = ("meter", "usage_api", "glue", "usage_shaped", "priced_costs")


def _records_hash(rows: list[tuple]) -> str:
    """Stable hash over (id, pli, usage_count) triples."""
    parts = []
    for row in sorted(rows, key=lambda r: r[0]):
        rid, pli, count = row[0], row[1], row[2]
        parts.append(f"{rid}|{pli}|{float(count):.9f}")
    return sha256("\n".join(parts).encode()).hexdigest()[:32]


def _meter_snapshot(
    con: duckdb.DuckDBPyConnection, region: str, hour: datetime
) -> tuple[list[tuple], int, float, str]:
    hour = hour_floor(hour)
    rows = con.execute(
        """
        SELECT id, pli, usage_count, organization_id, cluster_id, region, level,
               usage_timestamp, indexed_at
        FROM usage_records
        WHERE region = ? AND usage_timestamp = ?
        ORDER BY id
        """,
        [region, hour],
    ).fetchall()
    triples = [(r[0], r[1], r[2]) for r in rows]
    total = sum(float(r[2]) for r in rows)
    return rows, len(rows), total, _records_hash(triples)


def _upsert_hop(
    con: duckdb.DuckDBPyConnection,
    hop: str,
    region: str,
    hour: datetime,
    record_count: int,
    total_gb: float,
    content_hash: str,
    status: str,
    detail: str,
) -> None:
    con.execute(
        """
        INSERT INTO pipeline_hops VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (hop, region, hour) DO UPDATE SET
            record_count = excluded.record_count,
            total_gb_hours = excluded.total_gb_hours,
            content_hash = excluded.content_hash,
            status = excluded.status,
            detail = excluded.detail
        """,
        [hop, region, hour, record_count, total_gb, content_hash, status, detail],
    )


def run_pipeline_hour(
    con: duckdb.DuckDBPyConnection,
    region: str,
    hour: datetime,
    *,
    corrupt_glue: bool = False,
    drop_usage_api: bool = False,
) -> dict:
    """Advance one region-hour through all hops; return chain status."""
    hour = hour_floor(hour)
    rows, n, total, h_meter = _meter_snapshot(con, region, hour)
    manifest = con.execute(
        "SELECT content_hash, record_count, total_gb_hours FROM manifests WHERE region = ? AND hour = ?",
        [region, hour],
    ).fetchone()

    if manifest is None and n == 0:
        for hop in HOPS:
            _upsert_hop(con, hop, region, hour, 0, 0.0, "", "missing", "no meter output")
        return {"hour": hour, "ok": False, "status": "missing_meter", "hops": {}}

    # Hop 1: meter (source of truth for the chain)
    _upsert_hop(con, "meter", region, hour, n, total, h_meter, "ok", "capacity meter emit")

    # Hop 2: usage API (accept + ack; same payload)
    if drop_usage_api:
        _upsert_hop(
            con, "usage_api", region, hour, 0, 0.0, "", "drop", "usage-api unavailable"
        )
        for hop in ("glue", "usage_shaped", "priced_costs"):
            _upsert_hop(con, hop, region, hour, 0, 0.0, "", "blocked", "upstream drop")
        return {"hour": hour, "ok": False, "status": "usage_api_drop", "hash": h_meter}

    _upsert_hop(con, "usage_api", region, hour, n, total, h_meter, "ok", "accepted")

    # Hop 3: Glue transform → usage_shaped rows
    glue_rows = []
    for r in rows:
        rid, pli, count, org, cluster, reg, level, uts, indexed = r
        out_count = float(count)
        out_pli = pli
        if corrupt_glue:
            out_count = out_count * 0.5  # silent undercount
            out_pli = pli + ".corrupted"
        glue_rows.append((rid, out_pli, out_count, org, cluster, reg, level, uts, indexed))

    h_glue = _records_hash([(r[0], r[1], r[2]) for r in glue_rows])
    glue_total = sum(r[2] for r in glue_rows)
    glue_status = "ok" if h_glue == h_meter else "hash_mismatch"
    glue_detail = (
        "transform preserved payload"
        if glue_status == "ok"
        else f"hash {h_glue} != meter {h_meter}"
    )
    _upsert_hop(
        con, "glue", region, hour, len(glue_rows), glue_total, h_glue, glue_status, glue_detail
    )

    # Hop 4: write usage_shaped
    for r in glue_rows:
        rid, pli, count, org, cluster, reg, level, uts, indexed = r
        payload = json.dumps({"usage.count": count, "usage.pli": pli, "cluster_id": cluster})
        con.execute(
            """
            INSERT INTO usage_shaped VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (id) DO UPDATE SET
                usage_count = excluded.usage_count,
                pli = excluded.pli,
                payload = excluded.payload
            """,
            [rid, org, cluster, pli, reg, level, uts, indexed, count, payload],
        )
    shaped_hash = _records_hash([(r[0], r[1], r[2]) for r in glue_rows])
    shaped_status = "ok" if shaped_hash == h_meter else "hash_mismatch"
    _upsert_hop(
        con,
        "usage_shaped",
        region,
        hour,
        len(glue_rows),
        glue_total,
        shaped_hash,
        shaped_status,
        "indexed" if shaped_status == "ok" else glue_detail,
    )

    # Hop 5: priced_costs (price from usage_shaped; reuse rates)
    # Mirrors the ledger path for this hour.
    priced = 0
    units_sum = 0.0
    for r in glue_rows:
        rid, pli, count, org, cluster, reg, level, uts, indexed = r
        rate_row = con.execute(
            "SELECT price_centicents FROM rates WHERE pli = ? AND region = ? AND level = ?",
            [pli, reg, level],
        ).fetchone()
        if rate_row is None:
            continue
        rate = rate_row[0]
        units = float(count) * rate
        con.execute(
            """
            INSERT INTO priced_costs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (id) DO UPDATE SET
                usage_count = excluded.usage_count,
                rate_centicents = excluded.rate_centicents,
                units_total = excluded.units_total
            """,
            [rid, org, cluster, pli, reg, level, uts, indexed, count, rate, units],
        )
        priced += 1
        units_sum += units

    # Also keep the main ledger in sync for demos that already priced via price_pending
    price_pending(con)

    costs_ok = glue_status == "ok" and priced == n
    _upsert_hop(
        con,
        "priced_costs",
        region,
        hour,
        priced,
        glue_total if costs_ok else 0.0,
        shaped_hash if costs_ok else "",
        "ok" if costs_ok else "failed",
        f"priced={priced} units={units_sum:.2f}",
    )

    chain_ok = glue_status == "ok" and costs_ok
    return {
        "hour": hour,
        "ok": chain_ok,
        "status": "green" if chain_ok else glue_status,
        "meter_hash": h_meter,
        "glue_hash": h_glue,
        "records": n,
        "gb_hours": total,
        "units": units_sum,
    }


def run_pipeline(
    con: duckdb.DuckDBPyConnection,
    region: str,
    hours: list[datetime],
    *,
    corrupt_glue: bool = False,
    drop_usage_api: bool = False,
) -> dict:
    results = [
        run_pipeline_hour(
            con,
            region,
            h,
            corrupt_glue=corrupt_glue,
            drop_usage_api=drop_usage_api,
        )
        for h in hours
    ]
    return {
        "ok": all(r["ok"] for r in results),
        "hours": results,
    }


def pipeline_summary(con: duckdb.DuckDBPyConnection) -> list[tuple]:
    return con.execute(
        """
        SELECT hop, hour, record_count, total_gb_hours, status, content_hash, detail
        FROM pipeline_hops
        ORDER BY hour, CASE hop
            WHEN 'meter' THEN 1 WHEN 'usage_api' THEN 2 WHEN 'glue' THEN 3
            WHEN 'usage_shaped' THEN 4 WHEN 'priced_costs' THEN 5 ELSE 9 END
        """
    ).fetchall()
