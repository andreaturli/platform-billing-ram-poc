"""Per-org invoice gate: an org's invoice for a period is blocked while its usage is held.

Usage with no rate is quarantined, never billed at $0. This gate stops the invoice from going out
without it. If the rate is still missing at the close deadline, finance may release the invoice:
the held usage is carried forward and billed on a later invoice once priced.

A period is ``[start, end)``: one hour in the POC, a month in production.
"""

from __future__ import annotations

from datetime import datetime

import duckdb

READY = "ready"
HELD = "held"
OVERDUE = "overdue"
RELEASED = "released"


def _held(con: duckdb.DuckDBPyConnection, org: str, start: datetime, end: datetime) -> list[tuple]:
    """Quarantined usage for the org and period that finance has not released."""
    return con.execute(
        """
        SELECT q.id, q.reason, q.usage_count
        FROM quarantine q
        JOIN usage_records u USING (id)
        LEFT JOIN invoice_carry_forward c ON c.usage_id = q.id
        WHERE u.organization_id = ? AND q.usage_timestamp >= ? AND q.usage_timestamp < ?
          AND c.usage_id IS NULL
        ORDER BY q.id
        """,
        [org, start, end],
    ).fetchall()


def _carried_out_gb_hours(
    con: duckdb.DuckDBPyConnection, org: str, start: datetime
) -> float:
    return con.execute(
        """
        SELECT COALESCE(SUM(u.usage_count), 0)
        FROM invoice_carry_forward c JOIN usage_records u ON u.id = c.usage_id
        WHERE c.organization_id = ? AND c.from_period_start = ?
        """,
        [org, start],
    ).fetchone()[0]


def invoice_status(
    con: duckdb.DuckDBPyConnection,
    org: str,
    start: datetime,
    end: datetime,
    *,
    now: datetime,
    deadline: datetime,
) -> dict:
    held = _held(con, org, start, end)
    carried_out = _carried_out_gb_hours(con, org, start)
    if held:
        status = OVERDUE if now >= deadline else HELD
    elif carried_out > 0:
        status = RELEASED
    else:
        status = READY
    return {
        "organization_id": org,
        "period_start": start,
        "status": status,
        "can_finalize": status in (READY, RELEASED),
        "held_events": len(held),
        "held_gb_hours": sum(r[2] for r in held),
        "held_reasons": sorted({r[1] for r in held}),
        "carried_forward_gb_hours": carried_out,
        "units_total": invoice_total(con, org, start, end),
    }


def release_invoice(
    con: duckdb.DuckDBPyConnection,
    org: str,
    start: datetime,
    end: datetime,
    *,
    now: datetime,
    deadline: datetime,
    next_start: datetime,
) -> int:
    """Finance release: only once overdue. Held usage moves to the invoice starting at next_start."""
    if now < deadline:
        raise ValueError(f"{org}: cannot release before the close deadline ({deadline:%Y-%m-%d %H:%M})")
    held = _held(con, org, start, end)
    con.executemany(
        "INSERT INTO invoice_carry_forward VALUES (?, ?, ?, ?, ?)",
        [[usage_id, org, start, next_start, now] for usage_id, _, _ in held],
    )
    return len(held)


def invoice_total(
    con: duckdb.DuckDBPyConnection, org: str, start: datetime, end: datetime
) -> float:
    """Units on the org's invoice for the period.

    Ledger lines for usage in the period, minus usage released to a later invoice,
    plus usage carried forward into this one (counted only once it is priced).
    """
    return con.execute(
        """
        SELECT COALESCE(SUM(l.units_total), 0)
        FROM ledger l
        LEFT JOIN invoice_carry_forward c ON c.usage_id = l.id
        WHERE l.organization_id = ?
          AND (
            (c.usage_id IS NULL AND l.usage_timestamp >= ? AND l.usage_timestamp < ?)
            OR c.to_period_start = ?
          )
        """,
        [org, start, end, start],
    ).fetchone()[0]
