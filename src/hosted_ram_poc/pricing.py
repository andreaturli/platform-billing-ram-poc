from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import duckdb


def load_rates_csv(con: duckdb.DuckDBPyConnection, path: Path) -> int:
    """Load hosted.ram.* rates: pli,region,level,price_centicents."""
    con.execute("DELETE FROM rates")
    con.execute(
        """
        INSERT INTO rates
        SELECT pli, region, level, CAST(price_centicents AS INTEGER)
        FROM read_csv_auto(?, header=true)
        """,
        [str(path)],
    )
    return con.execute("SELECT COUNT(*) FROM rates").fetchone()[0]


_SELECT_USAGE = """
    SELECT u.id, u.organization_id, u.cluster_id, u.pli, u.region, u.level,
           u.usage_timestamp, u.indexed_at, u.usage_count,
           u.instance_configuration_id, u.kind, u.plan_attempt_id, u.role
    FROM usage_records u
"""


def _rate(con: duckdb.DuckDBPyConnection, pli: str, region: str, level: str) -> int | None:
    row = con.execute(
        "SELECT price_centicents FROM rates WHERE pli = ? AND region = ? AND level = ?",
        [pli, region, level],
    ).fetchone()
    return None if row is None else row[0]


def _tiebreaker_fallback(
    con: duckdb.DuckDBPyConnection, cluster_id: str, usage_ts: datetime, region: str, level: str
) -> tuple[str, int] | None:
    """A tiebreaker (voting-only node) is billed at its cluster's master price,
    else its first data section's price, from the same metered hour."""
    for role in ("master", "data"):
        plis = con.execute(
            """
            SELECT DISTINCT pli FROM usage_records
            WHERE cluster_id = ? AND usage_timestamp = ? AND role = ?
            ORDER BY pli
            """,
            [cluster_id, usage_ts, role],
        ).fetchall()
        for (pli,) in plis:
            rate = _rate(con, pli, region, level)
            if rate is not None:
                return pli, rate
    return None


def _price_rows(con: duckdb.DuckDBPyConnection, rows: list[tuple]) -> dict[str, int]:
    now = datetime.now(timezone.utc)
    billed = 0
    quarantined = 0
    for row in rows:
        (
            rid,
            org_id,
            cluster_id,
            pli,
            region,
            level,
            usage_ts,
            indexed_at,
            usage_count,
            ic_id,
            kind,
            plan_attempt_id,
            role,
        ) = row
        billed_pli, rate = pli, _rate(con, pli, region, level)
        if rate is None and role == "tiebreaker":
            fallback = _tiebreaker_fallback(con, cluster_id, usage_ts, region, level)
            if fallback is not None:
                billed_pli, rate = fallback
        if rate is None:
            con.execute(
                """
                INSERT INTO quarantine VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?::JSON)
                ON CONFLICT (id) DO NOTHING
                """,
                [
                    rid,
                    "missing_rate",
                    pli,
                    region,
                    level,
                    usage_count,
                    usage_ts,
                    indexed_at or now,
                    json.dumps(
                        {
                            "cluster_id": cluster_id,
                            "instance_configuration_id": ic_id,
                            "role": role,
                            "kind": kind,
                            "plan_attempt_id": plan_attempt_id,
                        }
                    ),
                ],
            )
            quarantined += 1
            continue

        con.execute(
            """
            INSERT INTO ledger VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (id) DO NOTHING
            """,
            [
                rid,
                org_id,
                cluster_id,
                billed_pli,
                region,
                level,
                usage_ts,
                indexed_at or now,
                usage_count,
                rate,
                usage_count * rate,
                "usage",
            ],
        )
        billed += 1
    return {"billed": billed, "quarantined": quarantined}


def price_pending(con: duckdb.DuckDBPyConnection) -> dict[str, int]:
    """Price unpriced usage_records into ledger, or quarantine if no rate (G3).

    Rating, not metering: prices are keyed by instance configuration id
    (pli hosted.ram.<ic_id>); the meter never resolves SKUs. A tiebreaker with
    no price of its own is billed at its cluster's master price. Never writes
    units_total=0 for a missing rate, so no $0 "unknown" product exists.
    """
    pending = con.execute(
        _SELECT_USAGE
        + """
        LEFT JOIN ledger l ON u.id = l.id
        WHERE l.id IS NULL
          AND u.id NOT IN (SELECT id FROM quarantine)
        ORDER BY u.usage_timestamp, u.id
        """
    ).fetchall()
    return _price_rows(con, pending)


def reprice_quarantine(con: duckdb.DuckDBPyConnection) -> dict[str, int]:
    """Retry quarantined records against the current price list.

    Rows that now have a rate move to the ledger; the rest stay quarantined.
    The usage records are untouched: nothing is re-metered.
    """
    rows = con.execute(
        _SELECT_USAGE
        + """
        JOIN quarantine q ON u.id = q.id
        ORDER BY u.usage_timestamp, u.id
        """
    ).fetchall()
    ids = [r[0] for r in rows]
    if ids:
        con.executemany("DELETE FROM quarantine WHERE id = ?", [[i] for i in ids])
    return _price_rows(con, rows)
