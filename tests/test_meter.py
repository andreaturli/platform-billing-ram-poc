from datetime import datetime, timezone
from pathlib import Path

import pytest

from hosted_ram_poc.meter import emit_hour
from hosted_ram_poc.models import record_id
from hosted_ram_poc.seed import H0, H1, H2, LEVEL_CHANGE_AT, ORG, REGION, bootstrap, set_org_level

ROOT = Path(__file__).resolve().parents[1]
RATES = ROOT / "data" / "rates.csv"


@pytest.fixture
def con(tmp_path: Path):
    return bootstrap(tmp_path, RATES)


def test_full_hour_gb_hours(con):
    records, manifest = emit_hour(con, REGION, H0, indexed_at=H0)
    assert manifest is not None
    assert len(records) == 5  # acme hot+cold+master + bravo hot+master
    assert {r.cluster_id for r in records} == {"cluster-acme", "cluster-bravo"}
    acme_hot = next(
        r
        for r in records
        if r.cluster_id == "cluster-acme" and r.pli == "hosted.ram.aws.es.datahot.i3"
    )
    bravo_hot = next(
        r
        for r in records
        if r.cluster_id == "cluster-bravo" and r.pli == "hosted.ram.aws.es.datahot.m5d"
    )
    assert acme_hot.usage_count == 16.0
    assert bravo_hot.usage_count == 8.0
    assert all(r.level == "gold" for r in records)


def test_mid_hour_scale_prorates(con):
    emit_hour(con, REGION, H0, indexed_at=H0)
    records, _ = emit_hour(con, REGION, H1, indexed_at=H1)
    hot = next(
        r
        for r in records
        if r.cluster_id == "cluster-acme" and r.pli == "hosted.ram.aws.es.datahot.i3"
    )
    # 0.5h * 16 GB + 0.5h * 32 GB = 24
    assert hot.usage_count == 24.0


def test_record_id_stable():
    hour = datetime(2026, 11, 27, 10, 0, tzinfo=timezone.utc)
    a = record_id("c1", "ic1", hour)
    b = record_id("c1", "ic1", hour)
    assert a == b
    assert a != record_id("c1", "ic2", hour)


def test_idempotent_reemit(con):
    emit_hour(con, REGION, H0, indexed_at=H0)
    n1 = con.execute("SELECT COUNT(*) FROM usage_records").fetchone()[0]
    emit_hour(con, REGION, H0, indexed_at=H0)
    n2 = con.execute("SELECT COUNT(*) FROM usage_records").fetchone()[0]
    assert n1 == n2 == 5


def test_level_change_splits_hour_by_level(con):
    set_org_level(con, ORG, "platinum", LEVEL_CHANGE_AT)
    records, _ = emit_hour(con, REGION, H2, indexed_at=H2)
    hot = [
        r
        for r in records
        if r.cluster_id == "cluster-acme" and r.pli == "hosted.ram.aws.es.datahot.i3"
    ]
    assert {r.level: r.usage_count for r in hot} == {"gold": 16.0, "platinum": 16.0}
    assert {r.id for r in hot} == {
        record_id("cluster-acme", "aws.es.datahot.i3", H2, level) for level in ("gold", "platinum")
    }
    # an hour with one level keeps the plain id
    plain, _ = emit_hour(con, REGION, H1, indexed_at=H1)
    assert all(r.level == "gold" for r in plain)
    assert record_id("cluster-acme", "aws.es.master.c5d", H1) in {r.id for r in plain}
