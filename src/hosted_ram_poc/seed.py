from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import duckdb

from hosted_ram_poc.pricing import load_rates_csv
from hosted_ram_poc.store import PLAN_INSERT, PLAN_INSERT_FULL, connect

# Fixed timeline for demos (UTC).
H0 = datetime(2026, 11, 27, 10, 0, tzinfo=timezone.utc)
H1 = datetime(2026, 11, 27, 11, 0, tzinfo=timezone.utc)
H2 = datetime(2026, 11, 27, 12, 0, tzinfo=timezone.utc)
H3 = datetime(2026, 11, 27, 13, 0, tzinfo=timezone.utc)
REGION = "us-east-1"
ORG = "org-paying"
# Subscription level is org/deployment subscription — same for every IC on every
# deployment under this org in the POC.
LEVEL = "gold"

CLUSTER_ACME = "cluster-acme"
CLUSTER_BRAVO = "cluster-bravo"
# Alias used by cutover / fault demos that target the scaling deployment.
CLUSTER = CLUSTER_ACME

SCALE_AT = datetime(2026, 11, 27, 11, 30, tzinfo=timezone.utc)
# Mid-hour in H2, so that hour holds half gold and half platinum.
LEVEL_CHANGE_AT = datetime(2026, 11, 27, 12, 30, tzinfo=timezone.utc)


def reset_db(poc_dir: Path) -> duckdb.DuckDBPyConnection:
    db_path = poc_dir / "poc.duckdb"
    if db_path.exists():
        db_path.unlink()
    return connect(db_path)


def seed_plans(con: duckdb.DuckDBPyConnection) -> None:
    """Two deployments under one org, each with multiple SKUs.

    capacity_gb = instance_size_gb × instance_count × availability_zones

    cluster-acme (plot device):
      aws.es.datahot.i3       — scales 8→16 GB at 11:30 (1×2 AZ)
      aws.es.datacold.i3en.2  — terminates at H2
      aws.es.master.c5d       — steady 1×1×1 AZ

    cluster-bravo (steady sibling under the same org):
      aws.es.datahot.m5d      — 4×1×2 AZ = 8 GB, whole window
      aws.es.master.c5d       — steady 1×1×1 AZ

    All nodes share LEVEL. Meter emits one record per (deployment, IC, hour).
    """
    rows = [
        # --- cluster-acme plan attempt 1 (create): hot + cold + master ---
        (
            CLUSTER_ACME,
            ORG,
            REGION,
            "elasticsearch",
            "aws.es.datahot.i3",
            "aws.es.datahot.i3",
            8.0,
            1,
            2,
            LEVEL,
            H0,
            SCALE_AT,
            1,
            False,
        ),
        (
            CLUSTER_ACME,
            ORG,
            REGION,
            "elasticsearch",
            "aws.es.datacold.i3en.2",
            "aws.es.datacold.i3en.2",
            15.0,
            1,
            1,
            LEVEL,
            H0,
            H2,
            1,
            False,
        ),
        (
            CLUSTER_ACME,
            ORG,
            REGION,
            "elasticsearch",
            "aws.es.master.c5d",
            "aws.es.master.c5d",
            1.0,
            1,
            1,
            LEVEL,
            H0,
            None,
            1,
            False,
        ),
        # --- cluster-acme plan attempt 2 (scale hot at 11:30) ---
        (
            CLUSTER_ACME,
            ORG,
            REGION,
            "elasticsearch",
            "aws.es.datahot.i3",
            "aws.es.datahot.i3",
            16.0,
            1,
            2,
            LEVEL,
            SCALE_AT,
            None,
            2,
            False,
        ),
        # --- cluster-bravo (steady): hot + master ---
        (
            CLUSTER_BRAVO,
            ORG,
            REGION,
            "elasticsearch",
            "aws.es.datahot.m5d",
            "aws.es.datahot.m5d",
            4.0,
            1,
            2,
            LEVEL,
            H0,
            None,
            1,
            False,
        ),
        (
            CLUSTER_BRAVO,
            ORG,
            REGION,
            "elasticsearch",
            "aws.es.master.c5d",
            "aws.es.master.c5d",
            1.0,
            1,
            1,
            LEVEL,
            H0,
            None,
            1,
            False,
        ),
    ]
    con.executemany(
        PLAN_INSERT + """
        VALUES (
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
        )
        """,
        rows,
    )


def set_org_level(
    con: duckdb.DuckDBPyConnection, organization_id: str, level: str, effective_from: datetime
) -> None:
    """Org changes level at ``effective_from``, like production ``set_organization_level``.

    Plans starting at or after it take the new level. A plan spanning it is split in two at
    that instant. Earlier plans keep their level.
    """
    org_plans = "organization_id = ?"
    con.execute(
        f"UPDATE plans SET level = ? WHERE {org_plans} AND started >= ?",
        [level, organization_id, effective_from],
    )
    spanning = (
        f"{org_plans} AND started < ? AND (stopped IS NULL OR stopped > ?) AND level <> ?"
    )
    args = [organization_id, effective_from, effective_from, level]
    con.execute(
        PLAN_INSERT_FULL
        + f"""
        SELECT cluster_id, organization_id, region, kind, instance_configuration_id,
               instance_config_name, instance_size_gb, instance_count, availability_zones,
               ?, ?, stopped, plan_attempt_id, is_hidden, instance_configuration_version, role
        FROM plans WHERE {spanning}
        """,
        [level, effective_from, *args],
    )
    con.execute(
        f"UPDATE plans SET stopped = ? WHERE {spanning}",
        [effective_from, *args],
    )


CLUSTER_LEGACY = "cluster-legacy"
CLUSTER_NO_SKU = "cluster-default"
CLUSTER_VERSIONED = "cluster-versioned"
CLUSTER_TIEBREAKER = "cluster-tiebreaker"
LEGACY_IC = "aws.es.datawarm.d3"
NO_SKU_IC = "data.default"
UNVERSIONED_IC = "aws.es.datahot.i3en"
TIEBREAKER_IC = "aws.es.master.legacy"
TIEBREAKER_MASTER_IC = "aws.es.master.c6gd"
TIEBREAKER_DATA_IC = "aws.es.datahot.c6gd"
MISSING_SKU_CLUSTERS = (CLUSTER_LEGACY, CLUSTER_NO_SKU, CLUSTER_VERSIONED, CLUSTER_TIEBREAKER)


def seed_missing_sku_plans(con: duckdb.DuckDBPyConnection) -> None:
    """Unknown-SKU shapes: plan sections with no SKU in plan metadata (H0 onwards).

    The meter ignores plan SKUs; rating prices by instance configuration id.
    cluster-legacy      legacy plan; its IC id has a price → billed.
    cluster-default     plan on data.default, which has no price → quarantined
                        (missing_rate) until the price list is fixed.
    cluster-versioned   pins version 2 of an unversioned IC (an earlier plan-writer
                        bug, since fixed); the price ignores versions → billed.
    cluster-tiebreaker  hot + dedicated master, plus a tiebreaker on an IC with
                        no price → billed at the master section's price.
    """
    con.executemany(
        PLAN_INSERT_FULL
        + """
        VALUES (?, ?, ?, 'elasticsearch', ?, ?, ?, ?, ?, ?, ?, NULL, 1, false, ?, ?)
        """,
        [
            (CLUSTER_LEGACY, ORG, REGION, LEGACY_IC, None, 4.0, 1, 2, LEVEL, H0, None, "data"),
            (CLUSTER_NO_SKU, ORG, REGION, NO_SKU_IC, None, 4.0, 1, 1, LEVEL, H0, None, "data"),
            (CLUSTER_VERSIONED, ORG, REGION, UNVERSIONED_IC, None, 4.0, 1, 1, LEVEL, H0, 2, "data"),
            (CLUSTER_TIEBREAKER, ORG, REGION, TIEBREAKER_DATA_IC, TIEBREAKER_DATA_IC,
             4.0, 1, 2, LEVEL, H0, None, "data"),
            (CLUSTER_TIEBREAKER, ORG, REGION, TIEBREAKER_MASTER_IC, TIEBREAKER_MASTER_IC,
             1.0, 1, 2, LEVEL, H0, None, "master"),
            (CLUSTER_TIEBREAKER, ORG, REGION, TIEBREAKER_IC, None,
             1.0, 1, 1, LEVEL, H0, None, "tiebreaker"),
        ],
    )


def bootstrap(poc_dir: Path, rates_csv: Path) -> duckdb.DuckDBPyConnection:
    con = reset_db(poc_dir)
    seed_plans(con)
    n = load_rates_csv(con, rates_csv)
    assert n > 0, "rates.csv loaded zero rows"
    return con
