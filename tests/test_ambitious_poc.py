"""Ambitious POC steps: legacy path, dual-run, pipeline, conservation, PLI, cutover, faults."""

from datetime import timedelta
from pathlib import Path

import pytest

from hosted_ram_poc.actuals import synthesize_actuals_from_plans
from hosted_ram_poc.legacy_metering import (
    enqueue_work_items_from_truth,
    legacy_monetize_hour,
    sync_work_items,
    work_item_id,
)
from hosted_ram_poc.conservation import close_hours
from hosted_ram_poc.cutover import run_cutover_rehearsal
from hosted_ram_poc.dual_run import compare_hour
from hosted_ram_poc.faults import run_fault_suite
from hosted_ram_poc.invoice_gate import invoice_total, release_invoice
from hosted_ram_poc.meter import catch_up, check_late_changes, emit_hour, get_watermark
from hosted_ram_poc.pipeline import run_pipeline, run_pipeline_hour
from hosted_ram_poc.pli_experiment import run_pli_experiment
from hosted_ram_poc.pricing import price_pending, reprice_quarantine
from hosted_ram_poc.seed import (
    CLUSTER,
    H0,
    H1,
    H2,
    LEVEL,
    NO_SKU_IC,
    ORG,
    REGION,
    SCALE_AT,
    bootstrap,
    seed_missing_sku_plans,
)

ROOT = Path(__file__).resolve().parents[1]
RATES = ROOT / "data" / "rates.csv"


@pytest.fixture
def con(tmp_path: Path):
    return bootstrap(tmp_path, RATES)


def test_legacy_drop_underbills(con):
    enqueue_work_items_from_truth(con)
    scale = work_item_id(CLUSTER, 2, SCALE_AT, "aws.es.datahot.i3")
    sync = sync_work_items(con, drop_ids={scale})
    assert sync["dropped"] == 1
    legacy_monetize_hour(con, REGION, H0)
    legacy_monetize_hour(con, REGION, H1)
    emit_hour(con, REGION, H0, indexed_at=H0)
    catch_up(con, REGION, H1)
    price_pending(con)
    dual = compare_hour(con, REGION, H1)
    assert dual["status"] == "legacy_underbill"
    assert dual["gauge_gb_hours"] > dual["legacy_gb_hours"]


def test_cutover_rehearsal(con):
    result = run_cutover_rehearsal(con)
    assert result["ok"], result
    assert result["legacy_h2_rows"] == 0
    assert result["gauge_h2_gb_hours"] > 0
    assert result["id_overlap"] == 0


def test_pipeline_green_and_corrupt(con):
    emit_hour(con, REGION, H0, indexed_at=H0)
    catch_up(con, REGION, H2)
    good = run_pipeline(con, REGION, [H0, H1, H2])
    assert good["ok"]
    bad = run_pipeline_hour(con, REGION, H0, corrupt_glue=True)
    assert not bad["ok"]
    assert bad["status"] == "hash_mismatch"


def test_conservation_closes(con):
    emit_hour(con, REGION, H0, indexed_at=H0)
    catch_up(con, REGION, H2)
    for h in (H0, H1, H2):
        synthesize_actuals_from_plans(con, REGION, h)
    price_pending(con)
    result = close_hours(con, REGION, [H0, H1, H2])
    assert result["ok"], result


def test_pli_prefers_region_dimension(con):
    result = run_pli_experiment(con)
    assert result["ok"]
    assert result["recommendation"] == "prefer_region_dimension"
    assert (
        result["region_dimension"]["distinct_plis"]
        < result["region_in_id"]["distinct_plis"]
    )


def test_fault_suite_gate(tmp_path: Path):
    result = run_fault_suite(tmp_path, RATES)
    assert result["ok"], result["failed"]


def test_late_change_check_is_read_only(con):
    emit_hour(con, REGION, H0, indexed_at=H0)
    emit_hour(con, REGION, H1, indexed_at=H1)
    posted = con.execute("SELECT id, usage_count FROM usage_records ORDER BY id").fetchall()
    con.execute("UPDATE plans SET instance_size_gb = instance_size_gb * 2 WHERE cluster_id = ?", [CLUSTER])

    alarms = check_late_changes(con, REGION, [H0])

    assert [a["hour"] for a in alarms] == [H0]
    assert get_watermark(con, REGION) == H1
    assert con.execute("SELECT id, usage_count FROM usage_records ORDER BY id").fetchall() == posted


def test_released_usage_bills_once_on_the_next_invoice_after_pricing(con):
    seed_missing_sku_plans(con)
    emit_hour(con, REGION, H0, indexed_at=H0)
    price_pending(con)
    deadline = H1 + timedelta(days=3)
    priced_h0 = invoice_total(con, ORG, H0, H1)

    with pytest.raises(ValueError):
        release_invoice(con, ORG, H0, H1, now=H1, deadline=deadline, next_start=H1)
    assert release_invoice(con, ORG, H0, H1, now=deadline, deadline=deadline, next_start=H1) == 1
    assert invoice_total(con, ORG, H1, H2) == 0  # carried, but still unpriced

    con.execute("INSERT INTO rates VALUES (?, ?, ?, 300)", [f"hosted.ram.{NO_SKU_IC}", REGION, LEVEL])
    reprice_quarantine(con)

    assert invoice_total(con, ORG, H0, H1) == pytest.approx(priced_h0)
    assert invoice_total(con, ORG, H1, H2) > 0
