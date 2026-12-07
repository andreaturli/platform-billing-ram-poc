"""Cutover rehearsal: the legacy path underbills; gauge path + month-boundary handoff."""

from __future__ import annotations

import duckdb

from hosted_ram_poc.legacy_metering import (
    enqueue_work_items_from_truth,
    legacy_monetize_hour,
    sync_work_items,
    work_item_id,
)
from hosted_ram_poc.dual_run import compare_hour
from hosted_ram_poc.meter import catch_up, emit_hour
from hosted_ram_poc.models import hour_floor
from hosted_ram_poc.pricing import price_pending
from hosted_ram_poc.seed import CLUSTER, H0, H1, H2, REGION, SCALE_AT


def run_cutover_rehearsal(con: duckdb.DuckDBPyConnection) -> dict:
    """Demonstrate legacy underbill + gauge correctness + cutover with no gap/double-bill.

    Scenario:
    - Truth plans include mid-hour scale (H1:30) and cold terminate at H2.
    - The legacy path drops the hot-scale work item (delete-on-read without apply).
    - The legacy path bills H0 and H1 once → underbills H1 (still 16 GB-hot instead of 24).
    - Gauge emits H0..H2 correctly into ledger.
    - Cutover at H2: the legacy path stops; only gauge bills H2 (arrival-dated).
    """
    enqueued = enqueue_work_items_from_truth(con)
    # Drop the hot-tier scale work item (plan attempt 2) — other SKUs still sync.
    drop_scale = work_item_id(CLUSTER, 2, SCALE_AT, "aws.es.datahot.i3")
    sync_stats = sync_work_items(con, drop_ids={drop_scale})

    legacy_h0 = legacy_monetize_hour(con, REGION, H0)
    legacy_h1 = legacy_monetize_hour(con, REGION, H1)
    # H2 is the cutover hour — the legacy path does not bill it.

    emit_hour(con, REGION, H0, indexed_at=H0)
    catch_up(con, REGION, H2)
    price_pending(con)

    dual = [compare_hour(con, REGION, h) for h in (H0, H1, H2)]

    # Cutover assertions
    legacy_h2 = con.execute(
        "SELECT COUNT(*) FROM legacy_ledger WHERE usage_timestamp = ?", [H2]
    ).fetchone()[0]
    gauge_h2 = con.execute(
        "SELECT COALESCE(SUM(usage_count), 0) FROM ledger WHERE usage_timestamp = ?",
        [H2],
    ).fetchone()[0]

    # No double-bill: ids disjoint across ledgers by construction (legacy| vs gauge hash)
    overlap = con.execute(
        """
        SELECT COUNT(*) FROM ledger g
        INNER JOIN legacy_ledger c ON g.id = c.id
        """
    ).fetchone()[0]

    h1 = next(d for d in dual if hour_floor(d["hour"]) == H1)
    h0 = next(d for d in dual if hour_floor(d["hour"]) == H0)

    ok = (
        h0["status"] == "match"
        and h1["status"] == "legacy_underbill"
        and legacy_h2 == 0
        and float(gauge_h2) > 0
        and overlap == 0
        and sync_stats["dropped"] == 1
    )

    return {
        "ok": ok,
        "enqueued": enqueued,
        "sync": sync_stats,
        "legacy_h0": legacy_h0,
        "legacy_h1": legacy_h1,
        "legacy_h2_rows": legacy_h2,
        "gauge_h2_gb_hours": float(gauge_h2),
        "dual": dual,
        "id_overlap": overlap,
        "cutover_hour": H2.isoformat(),
    }
