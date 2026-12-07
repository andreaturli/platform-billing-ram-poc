"""PLI cardinality experiment: region as price dimension vs region-in-identifier.

Open question §8.7 — Pricing preference. This POC measures rate-row explosion.
"""

from __future__ import annotations

from pathlib import Path

import duckdb

# Representative commercial regions (subset; prod has more).
SAMPLE_REGIONS = (
    "us-east-1",
    "us-west-2",
    "eu-west-1",
    "eu-central-1",
    "ap-southeast-1",
    "ap-northeast-1",
    "ap-south-1",
    "sa-east-1",
)

LEVELS = ("standard", "gold", "platinum", "enterprise")


def _base_plis_from_rates(con: duckdb.DuckDBPyConnection) -> list[tuple[str, int]]:
    """Distinct base PLI + a representative rate (standard us-east-1 if present)."""
    rows = con.execute(
        """
        SELECT pli, MIN(price_centicents) AS rate
        FROM rates
        GROUP BY pli
        ORDER BY pli
        """
    ).fetchall()
    return [(r[0], int(r[1])) for r in rows]


def run_pli_experiment(
    con: duckdb.DuckDBPyConnection,
    *,
    regions: tuple[str, ...] = SAMPLE_REGIONS,
    levels: tuple[str, ...] = LEVELS,
) -> dict:
    """Materialize both strategies and compare cardinality."""
    con.execute("DELETE FROM pli_experiment")
    bases = _base_plis_from_rates(con)
    if not bases:
        return {"ok": False, "error": "no rates loaded"}

    # Strategy A: region as price dimension — PLI stays hosted.ram.{ic}; (pli, region, level)
    for pli, rate in bases:
        for region in regions:
            for level in levels:
                # crude regional uplift so rows are distinct
                uplift = 1.0 + 0.02 * regions.index(region)
                level_mult = 1.0 + 0.1 * levels.index(level)
                price = int(rate * uplift * level_mult)
                con.execute(
                    "INSERT INTO pli_experiment VALUES (?, ?, ?, ?, ?)",
                    ["region_dimension", pli, region, level, price],
                )

    # Strategy B: region in identifier — hosted.ram.{region}.{ic}; region column still set
    for pli, rate in bases:
        # strip hosted.ram. prefix to rebuild
        suffix = pli.removeprefix("hosted.ram.")
        for region in regions:
            for level in levels:
                region_pli = f"hosted.ram.{region}.{suffix}"
                uplift = 1.0 + 0.02 * regions.index(region)
                level_mult = 1.0 + 0.1 * levels.index(level)
                price = int(rate * uplift * level_mult)
                con.execute(
                    "INSERT INTO pli_experiment VALUES (?, ?, ?, ?, ?)",
                    ["region_in_id", region_pli, region, level, price],
                )

    dim_n = con.execute(
        "SELECT COUNT(*) FROM pli_experiment WHERE strategy = 'region_dimension'"
    ).fetchone()[0]
    id_n = con.execute(
        "SELECT COUNT(*) FROM pli_experiment WHERE strategy = 'region_in_id'"
    ).fetchone()[0]
    distinct_pli_dim = con.execute(
        "SELECT COUNT(DISTINCT pli) FROM pli_experiment WHERE strategy = 'region_dimension'"
    ).fetchone()[0]
    distinct_pli_id = con.execute(
        "SELECT COUNT(DISTINCT pli) FROM pli_experiment WHERE strategy = 'region_in_id'"
    ).fetchone()[0]

    # Extrapolate to ~45 commercial regions (order-of-magnitude for open Q)
    extrapolate_regions = 45
    n_base = len(bases)
    n_levels = len(levels)
    forecast_dim = n_base * extrapolate_regions * n_levels
    forecast_id_plis = n_base * extrapolate_regions  # each region gets its own PLI set
    forecast_id_rows = forecast_id_plis * n_levels

    recommendation = (
        "prefer_region_dimension"
        if distinct_pli_dim < distinct_pli_id
        else "prefer_region_in_id"
    )

    return {
        "ok": True,
        "base_plis": n_base,
        "sample_regions": len(regions),
        "levels": n_levels,
        "region_dimension": {
            "rate_rows": dim_n,
            "distinct_plis": distinct_pli_dim,
            "forecast_45_regions_rows": forecast_dim,
        },
        "region_in_id": {
            "rate_rows": id_n,
            "distinct_plis": distinct_pli_id,
            "forecast_45_regions_plis": forecast_id_plis,
            "forecast_45_regions_rows": forecast_id_rows,
        },
        "recommendation": recommendation,
        "rationale": (
            "Region as price dimension keeps PLI count = instance configs; "
            "region-in-id multiplies PLIs by region count (SKU explosion)."
        ),
    }


def export_experiment_csv(con: duckdb.DuckDBPyConnection, path: Path) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    con.execute(
        f"COPY (SELECT * FROM pli_experiment ORDER BY strategy, pli, region, level) "
        f"TO '{path}' (HEADER, DELIMITER ',')"
    )
    return con.execute("SELECT COUNT(*) FROM pli_experiment").fetchone()[0]
