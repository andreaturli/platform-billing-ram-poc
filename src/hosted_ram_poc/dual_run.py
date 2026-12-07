"""Shadow dual-run: compare gauge ledger vs legacy metering ledger per hour."""

from __future__ import annotations

from datetime import datetime

import duckdb

from hosted_ram_poc.models import hour_floor


def compare_hour(
    con: duckdb.DuckDBPyConnection,
    region: str,
    hour: datetime,
) -> dict:
    hour = hour_floor(hour)
    gauge = con.execute(
        """
        SELECT COALESCE(SUM(usage_count), 0), COALESCE(SUM(units_total), 0),
               LIST(DISTINCT cluster_id)
        FROM ledger
        WHERE region = ? AND usage_timestamp = ?
        """,
        [region, hour],
    ).fetchone()
    legacy = con.execute(
        """
        SELECT COALESCE(SUM(usage_count), 0), COALESCE(SUM(units_total), 0),
               LIST(DISTINCT cluster_id)
        FROM legacy_ledger
        WHERE region = ? AND usage_timestamp = ?
        """,
        [region, hour],
    ).fetchone()

    gauge_gb, gauge_units, gauge_clusters = gauge[0], gauge[1], set(gauge[2] or [])
    legacy_gb, legacy_units, legacy_clusters = (
        legacy[0],
        legacy[1],
        set(legacy[2] or []),
    )
    missing = sorted(gauge_clusters - legacy_clusters)
    gb_delta = float(gauge_gb) - float(legacy_gb)
    units_delta = float(gauge_units) - float(legacy_units)

    if abs(gb_delta) < 1e-9 and abs(units_delta) < 1e-9 and not missing:
        status = "match"
        detail = "legacy and gauge agree"
    elif missing or gb_delta > 1e-9:
        status = "legacy_underbill"
        detail = (
            f"gauge−legacy gb={gb_delta:.2f} units={units_delta:.2f}; "
            f"missing_on_legacy={missing or '[]'}"
        )
    else:
        status = "legacy_overbill"
        detail = f"gauge−legacy gb={gb_delta:.2f} units={units_delta:.2f}"

    con.execute(
        """
        INSERT INTO dual_run_results VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (region, hour) DO UPDATE SET
            gauge_gb_hours = excluded.gauge_gb_hours,
            legacy_gb_hours = excluded.legacy_gb_hours,
            gauge_units = excluded.gauge_units,
            legacy_units = excluded.legacy_units,
            missing_on_legacy = excluded.missing_on_legacy,
            status = excluded.status,
            detail = excluded.detail
        """,
        [
            region,
            hour,
            float(gauge_gb),
            float(legacy_gb),
            float(gauge_units),
            float(legacy_units),
            len(missing),
            status,
            detail,
        ],
    )
    return {
        "hour": hour,
        "gauge_gb_hours": float(gauge_gb),
        "legacy_gb_hours": float(legacy_gb),
        "gauge_units": float(gauge_units),
        "legacy_units": float(legacy_units),
        "missing_on_legacy": missing,
        "status": status,
        "detail": detail,
    }


def summarize_dual_run(con: duckdb.DuckDBPyConnection) -> list[tuple]:
    return con.execute(
        """
        SELECT hour, status, gauge_gb_hours, legacy_gb_hours, gauge_units, legacy_units,
               missing_on_legacy, detail
        FROM dual_run_results
        ORDER BY hour
        """
    ).fetchall()
