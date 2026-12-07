from datetime import datetime, timezone
from pathlib import Path

from hosted_ram_poc.actuals import synthesize_actuals_from_plans
from hosted_ram_poc.meter import emit_hour
from hosted_ram_poc.pricing import price_pending, reprice_quarantine
from hosted_ram_poc.reconcile import reconcile_hour
from hosted_ram_poc.store import PLAN_INSERT
from hosted_ram_poc.seed import (
    CLUSTER_LEGACY,
    CLUSTER_NO_SKU,
    CLUSTER_TIEBREAKER,
    CLUSTER_VERSIONED,
    H0,
    H1,
    LEGACY_IC,
    LEVEL,
    NO_SKU_IC,
    REGION,
    TIEBREAKER_DATA_IC,
    TIEBREAKER_IC,
    TIEBREAKER_MASTER_IC,
    UNVERSIONED_IC,
    bootstrap,
    seed_missing_sku_plans,
)

ROOT = Path(__file__).resolve().parents[1]
RATES = ROOT / "data" / "rates.csv"


def test_happy_path_green(tmp_path: Path):
    con = bootstrap(tmp_path, RATES)
    emit_hour(con, REGION, H0, indexed_at=H0)
    synthesize_actuals_from_plans(con, REGION, H0)
    stats = price_pending(con)
    assert stats["quarantined"] == 0
    assert stats["billed"] >= 1
    result = reconcile_hour(con, REGION, H0)
    assert result.status == "green"
    assert result.unattributed_gb_hours < 0.01


def test_missing_hour_flags_producer_down(tmp_path: Path):
    con = bootstrap(tmp_path, RATES)
    emit_hour(con, REGION, H0, indexed_at=H0)
    emit_hour(con, REGION, H1, skip=True)
    synthesize_actuals_from_plans(con, REGION, H1)
    price_pending(con)
    result = reconcile_hour(con, REGION, H1)
    assert result.status == "producer_down"
    assert result.unattributed_gb_hours > 0


def test_unknown_pli_quarantined_not_zero_billed(tmp_path: Path):
    con = bootstrap(tmp_path, RATES)
    con.execute(
        PLAN_INSERT + """
        VALUES (
            'cluster-bad', 'org-paying', ?, 'elasticsearch', 'aws.es.datacold.i3en.X',
            'aws.es.datacold.i3en.X', 15.0, 1, 1, 'standard',
            ?, ?, 1, false
        )
        """,
        [REGION, H0, H1],
    )
    emit_hour(con, REGION, H0, indexed_at=H0)
    stats = price_pending(con)
    assert stats["quarantined"] >= 1
    zero = con.execute(
        "SELECT COUNT(*) FROM ledger WHERE units_total = 0 AND usage_count > 0"
    ).fetchone()[0]
    assert zero == 0
    q = con.execute(
        "SELECT pli FROM quarantine WHERE pli = 'hosted.ram.aws.es.datacold.i3en.X'"
    ).fetchone()
    assert q is not None


def test_reemit_is_idempotent(tmp_path: Path):
    con = bootstrap(tmp_path, RATES)
    emit_hour(con, REGION, H0, indexed_at=H0)
    emit_hour(con, REGION, H0, indexed_at=datetime.now(timezone.utc))
    n = con.execute("SELECT COUNT(*) FROM usage_records WHERE usage_timestamp = ?", [H0]).fetchone()[
        0
    ]
    # Still one row per (cluster, ic) for the hour
    assert n == 5  # acme (3) + bravo (2)


def test_priced_by_instance_configuration_id_without_plan_sku(tmp_path: Path):
    con = bootstrap(tmp_path, RATES)
    seed_missing_sku_plans(con)
    emit_hour(con, REGION, H0, indexed_at=H0)
    price_pending(con)
    rows = dict(
        con.execute(
            "SELECT cluster_id, pli FROM ledger WHERE cluster_id IN (?, ?) AND units_total > 0",
            [CLUSTER_LEGACY, CLUSTER_VERSIONED],
        ).fetchall()
    )
    # Legacy plan (no SKU) and a bad pinned version are both billed by IC id.
    assert rows == {
        CLUSTER_LEGACY: f"hosted.ram.{LEGACY_IC}",
        CLUSTER_VERSIONED: f"hosted.ram.{UNVERSIONED_IC}",
    }
    assert con.execute(
        "SELECT COUNT(*) FROM usage_records WHERE pli LIKE '%unknown%'"
    ).fetchone()[0] == 0


def test_missing_price_held_then_repriced(tmp_path: Path):
    con = bootstrap(tmp_path, RATES)
    seed_missing_sku_plans(con)
    emit_hour(con, REGION, H0, indexed_at=H0)
    synthesize_actuals_from_plans(con, REGION, H0)
    price_pending(con)
    assert con.execute(
        "SELECT q.reason, q.usage_count FROM quarantine q JOIN usage_records u USING (id) "
        "WHERE u.cluster_id = ?",
        [CLUSTER_NO_SKU],
    ).fetchall() == [("missing_rate", 4.0)]
    result = reconcile_hour(con, REGION, H0)
    assert result.status == "quarantine"
    assert abs(result.unattributed_gb_hours - 4.0) < 0.01

    # Nothing to do until the price list changes.
    assert reprice_quarantine(con) == {"billed": 0, "quarantined": 1}
    con.execute(
        "INSERT INTO rates VALUES (?, ?, ?, 300)", [f"hosted.ram.{NO_SKU_IC}", REGION, LEVEL]
    )
    usage_before = con.execute("SELECT COUNT(*) FROM usage_records").fetchone()[0]
    assert reprice_quarantine(con) == {"billed": 1, "quarantined": 0}
    assert con.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0] == 0
    assert con.execute(
        "SELECT units_total FROM ledger WHERE cluster_id = ?", [CLUSTER_NO_SKU]
    ).fetchone()[0] == 1200.0
    assert con.execute("SELECT COUNT(*) FROM usage_records").fetchone()[0] == usage_before
    assert reconcile_hour(con, REGION, H0).status == "green"


def test_tiebreaker_without_price_billed_at_master_price(tmp_path: Path):
    con = bootstrap(tmp_path, RATES)
    seed_missing_sku_plans(con)
    emit_hour(con, REGION, H0, indexed_at=H0)
    price_pending(con)
    row = con.execute(
        "SELECT l.pli, l.usage_count, l.units_total FROM ledger l JOIN usage_records u USING (id) "
        "WHERE u.cluster_id = ? AND u.instance_configuration_id = ?",
        [CLUSTER_TIEBREAKER, TIEBREAKER_IC],
    ).fetchone()
    assert row is not None
    assert row[0] == f"hosted.ram.{TIEBREAKER_MASTER_IC}"
    assert row[1] == 1.0 and row[2] > 0


def test_tiebreaker_falls_back_to_data_then_quarantine(tmp_path: Path):
    con = bootstrap(tmp_path, RATES)
    seed_missing_sku_plans(con)
    emit_hour(con, REGION, H0, indexed_at=H0)
    con.execute("DELETE FROM rates WHERE pli = ?", [f"hosted.ram.{TIEBREAKER_MASTER_IC}"])
    price_pending(con)
    pli = con.execute(
        "SELECT l.pli FROM ledger l JOIN usage_records u USING (id) "
        "WHERE u.instance_configuration_id = ?",
        [TIEBREAKER_IC],
    ).fetchone()[0]
    assert pli == f"hosted.ram.{TIEBREAKER_DATA_IC}"

    con2 = bootstrap(tmp_path / "b", RATES)
    seed_missing_sku_plans(con2)
    emit_hour(con2, REGION, H0, indexed_at=H0)
    con2.execute(
        "DELETE FROM rates WHERE pli IN (?, ?)",
        [f"hosted.ram.{TIEBREAKER_MASTER_IC}", f"hosted.ram.{TIEBREAKER_DATA_IC}"],
    )
    price_pending(con2)
    assert con2.execute(
        "SELECT q.reason FROM quarantine q JOIN usage_records u USING (id) "
        "WHERE u.instance_configuration_id = ?",
        [TIEBREAKER_IC],
    ).fetchall() == [("missing_rate",)]
