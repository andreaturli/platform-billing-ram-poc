"""Fault-injection suite as a quality gate (design §9 / G1–G9 staging gate)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta, timezone
from pathlib import Path

import duckdb

from hosted_ram_poc.actuals import synthesize_actuals_from_plans
from hosted_ram_poc.legacy_metering import (
    enqueue_work_items_from_truth,
    legacy_monetize_hour,
    sync_work_items,
    work_item_id,
)
from hosted_ram_poc.dual_run import compare_hour
from hosted_ram_poc.invoice_gate import invoice_status, invoice_total, release_invoice
from hosted_ram_poc.meter import catch_up, check_late_changes, emit_hour, get_watermark
from hosted_ram_poc.pricing import price_pending, reprice_quarantine
from hosted_ram_poc.reconcile import reconcile_hour
from hosted_ram_poc.store import PLAN_INSERT
from hosted_ram_poc.seed import (
    CLUSTER,
    CLUSTER_LEGACY,
    CLUSTER_VERSIONED,
    H0,
    H1,
    H2,
    LEVEL,
    LEVEL_CHANGE_AT,
    NO_SKU_IC,
    ORG,
    REGION,
    SCALE_AT,
    TIEBREAKER_IC,
    TIEBREAKER_MASTER_IC,
    bootstrap,
    reset_db,
    seed_missing_sku_plans,
    seed_plans,
    set_org_level,
)


@dataclass(frozen=True)
class CaseResult:
    name: str
    ok: bool
    detail: str


# late_at_source: same scenario as the outbox matrix (cold tier stops at 12:00, committed 13:20).
LATE_COLD_IC = "aws.es.datacold.i3en.2"
LATE_COMMIT_AT = H2 + timedelta(hours=1, minutes=20)
# Must exceed the worst source lateness after the hour closes (20 min here).
LATE_POSTING_DELAY = timedelta(minutes=30)
_SET_COLD_STOPPED = (
    "UPDATE plans SET stopped = ? WHERE cluster_id = ? AND instance_configuration_id = ?"
)

# invoice_gate: a second org with only priced usage, and the close deadline for the H0 invoice.
GATE_OTHER_ORG = "org-other"
GATE_OTHER_CLUSTER = "cluster-other"
GATE_OTHER_IC = "aws.es.datahot.m5d"
GATE_DEADLINE = H1 + timedelta(days=3)


def _case_gap_heal(con: duckdb.DuckDBPyConnection) -> CaseResult:
    emit_hour(con, REGION, H0, indexed_at=H0)
    emit_hour(con, REGION, H1, skip=True)
    emit_hour(con, REGION, H2, indexed_at=H2)
    for h in (H0, H1, H2):
        synthesize_actuals_from_plans(con, REGION, h)
    price_pending(con)
    mid = reconcile_hour(con, REGION, H1)
    wm = get_watermark(con, REGION)
    filled = catch_up(con, REGION, H2)
    price_pending(con)
    for h in filled:
        synthesize_actuals_from_plans(con, REGION, h)
    healed = reconcile_hour(con, REGION, H1)
    ok = (
        mid.status in ("producer_down", "unattributed")
        and wm == H0
        and H1 in filled
        and healed.status == "green"
    )
    def hh(ts) -> str:
        return ts.astimezone(timezone.utc).strftime("%H:%M")

    return CaseResult(
        "gap_heal",
        ok,
        f'While the hour was missing, reconcile reported "{mid.status}". catch_up then sent '
        f"{' and '.join(hh(h) + ' UTC' for h in filled)}. Afterwards the hour reports "
        f'"{healed.status}".',
    )


def _case_unknown_sku(con: duckdb.DuckDBPyConnection) -> CaseResult:
    """Unknown SKU: priced by instance configuration id; no price → held, then re-priced."""
    seed_missing_sku_plans(con)
    emit_hour(con, REGION, H0, indexed_at=H0)
    synthesize_actuals_from_plans(con, REGION, H0)
    price_pending(con)
    billed = dict(
        con.execute(
            "SELECT cluster_id, COUNT(*) FROM ledger WHERE units_total > 0 GROUP BY cluster_id"
        ).fetchall()
    )
    tiebreaker = con.execute(
        "SELECT COUNT(*) FROM ledger l JOIN usage_records u USING (id) "
        "WHERE u.instance_configuration_id = ? AND l.pli = ? AND l.units_total > 0",
        [TIEBREAKER_IC, f"hosted.ram.{TIEBREAKER_MASTER_IC}"],
    ).fetchone()[0]
    held = con.execute(
        "SELECT COUNT(*) FROM quarantine WHERE reason = 'missing_rate' AND pli = ?",
        [f"hosted.ram.{NO_SKU_IC}"],
    ).fetchone()[0]
    zero = con.execute(
        "SELECT COUNT(*) FROM ledger WHERE units_total = 0 AND usage_count > 0"
    ).fetchone()[0]
    before = reconcile_hour(con, REGION, H0).status
    con.execute("INSERT INTO rates VALUES (?, ?, ?, 300)", [f"hosted.ram.{NO_SKU_IC}", REGION, LEVEL])
    repriced = reprice_quarantine(con)
    after = reconcile_hour(con, REGION, H0).status
    ok = (
        billed.get(CLUSTER_LEGACY) == 1
        and billed.get(CLUSTER_VERSIONED) == 1
        and tiebreaker == 1
        and held == 1
        and zero == 0
        and before == "quarantine"
        and repriced == {"billed": 1, "quarantined": 0}
        and after == "green"
    )
    return CaseResult(
        "unknown_sku",
        ok,
        f"Billed: legacy plan {billed.get(CLUSTER_LEGACY, 0)}, pinned version "
        f"{billed.get(CLUSTER_VERSIONED, 0)}, tiebreaker at master price {tiebreaker}. "
        f"Held for no price: {held}. Billed at $0: {zero}. Reconcile said \"{before}\" until the "
        f"price was added, then \"{after}\" ({repriced['billed']} line re-priced).",
    )


def _case_level_change(con: duckdb.DuckDBPyConnection) -> CaseResult:
    """Org moves gold → platinum at 12:30: the 12:00 hour is priced half and half."""
    set_org_level(con, ORG, "platinum", LEVEL_CHANGE_AT)
    emit_hour(con, REGION, H2, indexed_at=H2)
    synthesize_actuals_from_plans(con, REGION, H2)
    price_pending(con)
    enqueue_work_items_from_truth(con)
    sync_work_items(con)
    legacy_monetize_hour(con, REGION, H2)

    def rate(level: str) -> str:
        return (
            "(SELECT price_centicents FROM rates r WHERE r.pli = 'hosted.ram.' || p.instance_config_name "
            f"AND r.region = p.region AND r.level = '{level}')"
        )

    # Capacity of each IC still running after the change, half an hour at each level.
    expected = con.execute(
        f"""
        SELECT SUM(instance_size_gb * instance_count * availability_zones * 0.5
                   * ({rate('gold')} + {rate('platinum')}))
        FROM plans p WHERE level = 'platinum' AND started = ?
        """,
        [LEVEL_CHANGE_AT],
    ).fetchone()[0]
    all_gold = con.execute(
        f"""
        SELECT SUM(instance_size_gb * instance_count * availability_zones * 0.5
                   * ({rate('gold')} * 2))
        FROM plans p WHERE level = 'platinum' AND started = ?
        """,
        [LEVEL_CHANGE_AT],
    ).fetchone()[0]
    billed = con.execute("SELECT SUM(units_total) FROM ledger").fetchone()[0]
    legacy = con.execute("SELECT SUM(units_total) FROM legacy_ledger").fetchone()[0]
    levels = con.execute(
        "SELECT COUNT(*) FROM (SELECT cluster_id, pli FROM ledger GROUP BY 1, 2 HAVING COUNT(DISTINCT level) = 2)"
    ).fetchone()[0]
    held = con.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0]
    status = reconcile_hour(con, REGION, H2).status
    ok = (
        abs(billed - expected) < 1e-6
        and abs(legacy - expected) < 1e-6
        and expected > all_gold
        and levels >= 1
        and held == 0
        and status == "green"
    )
    return CaseResult(
        "level_change",
        ok,
        f"New meter: {billed:,.0f} units. Legacy: {legacy:,.0f}. Hand-computed: {expected:,.0f}. "
        f"Ignoring the change would have billed {all_gold:,.0f}, which is {expected - all_gold:,.0f} "
        f"too little. {levels} instance configurations were billed at both levels. "
        f"Held back: {held}. Reconcile: {status}.",
    )


def _case_legacy_underbill(con: duckdb.DuckDBPyConnection) -> CaseResult:
    enqueue_work_items_from_truth(con)
    scale = work_item_id(CLUSTER, 2, SCALE_AT, "aws.es.datahot.i3")
    sync_work_items(con, drop_ids={scale})
    legacy_monetize_hour(con, REGION, H0)
    legacy_monetize_hour(con, REGION, H1)
    emit_hour(con, REGION, H0, indexed_at=H0)
    catch_up(con, REGION, H1)
    price_pending(con)
    dual = compare_hour(con, REGION, H1)
    ok = dual["status"] == "legacy_underbill" and dual["gauge_gb_hours"] > dual[
        "legacy_gb_hours"
    ]
    return CaseResult(
        "legacy_underbill",
        ok,
        f"In the 11:00 hour the new meter billed {dual['gauge_gb_hours'] - dual['legacy_gb_hours']:.0f} "
        f"more GB-hours than the legacy path ({dual['gauge_units'] - dual['legacy_units']:,.0f} units more), because "
        f"the legacy path never saw the scale-up. Status: {dual['status']}.",
    )


def _late_at_source(con: duckdb.DuckDBPyConnection, delay: timedelta) -> dict:
    """Cold tier stops at 12:00 but the change is committed at 13:20, backdated.

    Each hour H is posted at H + 1h + delay. Until the commit, plan state still shows the
    cold tier running, so whether 12:00 bills the truth depends on which event comes first.
    """
    con.execute(_SET_COLD_STOPPED, [None, CLUSTER, LATE_COLD_IC])
    events = [(LATE_COMMIT_AT, "commit", None)] + [
        (h + timedelta(hours=1) + delay, "post", h) for h in (H0, H1, H2)
    ]
    for _, kind, hour in sorted(events, key=lambda e: e[0]):
        if kind == "commit":
            con.execute(_SET_COLD_STOPPED, [H2, CLUSTER, LATE_COLD_IC])
        else:
            emit_hour(con, REGION, hour, indexed_at=hour)
    # Machines report what really ran, independent of when the plan was committed.
    for h in (H0, H1, H2):
        synthesize_actuals_from_plans(con, REGION, h)
    price_pending(con)
    rec = reconcile_hour(con, REGION, H2)
    alarms = check_late_changes(con, REGION, [H0, H1, H2])
    return {
        "status": rec.status,
        "overbilled": rec.overbilled_gb_hours,
        "unattributed": rec.unattributed_gb_hours,
        "alarms": alarms,
    }


def _fresh_db(con: duckdb.DuckDBPyConnection) -> duckdb.DuckDBPyConnection:
    """Close con and rebuild the same DB from scratch: seed plans, same rates."""
    path = Path(con.execute("SELECT path FROM duckdb_databases() WHERE NOT internal").fetchone()[0])
    rates = con.execute("SELECT * FROM rates").fetchall()
    con.close()
    fresh = reset_db(path.parent)
    seed_plans(fresh)
    fresh.executemany("INSERT INTO rates VALUES (?, ?, ?, ?)", rates)
    return fresh


def _case_late_at_source(con: duckdb.DuckDBPyConnection) -> CaseResult:
    """Same late commit, posted on the hour and then with the posting delay (fresh DB each)."""
    on_hour = _late_at_source(con, timedelta(0))
    con = _fresh_db(con)
    try:
        delayed = _late_at_source(con, LATE_POSTING_DELAY)
    finally:
        con.close()
    alarm = on_hour["alarms"][0] if len(on_hour["alarms"]) == 1 else None
    ok = (
        abs(on_hour["overbilled"] - 15) < 1e-6
        and on_hour["status"] == "overbilled"
        and alarm is not None
        and alarm["hour"] == H2
        and abs(alarm["delta_gb_hours"] + 15) < 1e-6
        and delayed["status"] == "green"
        and delayed["overbilled"] < 1e-6
        and delayed["unattributed"] < 1e-6
        and not delayed["alarms"]
    )
    alarm_text = (
        f"the lateness alarm fired for {alarm['hour']:%H:%M} UTC "
        f"({alarm['delta_gb_hours']:+g} GB-hours now vs posted)"
        if alarm
        else f"the lateness alarm raised {len(on_hour['alarms'])} alarms"
    )
    mins = int(LATE_POSTING_DELAY.total_seconds() // 60)
    return CaseResult(
        "late_at_source",
        ok,
        f"Posted on the hour, 12:00 was billed {on_hour['overbilled']:g} GB-hours too much; it is not "
        f'silent: reconcile reports "{on_hour["status"]}" and {alarm_text}. Posted {mins} min after '
        f"each hour closes, 12:00 went out at 13:{mins:02d}, after the 13:20 commit: over-billed "
        f'{delayed["overbilled"]:g} GB-hours, reconcile "{delayed["status"]}", '
        f"{len(delayed['alarms'])} alarms.",
    )


def _case_invoice_gate(con: duckdb.DuckDBPyConnection) -> CaseResult:
    """Per-org invoice gate: held usage blocks only its org; finance release carries it forward."""
    seed_missing_sku_plans(con)
    con.execute(
        PLAN_INSERT + " VALUES (?, ?, ?, 'elasticsearch', ?, ?, 2.0, 1, 1, ?, ?, NULL, 1, false)",
        [GATE_OTHER_CLUSTER, GATE_OTHER_ORG, REGION, GATE_OTHER_IC, GATE_OTHER_IC, LEVEL, H0],
    )
    emit_hour(con, REGION, H0, indexed_at=H0)
    price_pending(con)
    period = dict(start=H0, end=H1, deadline=GATE_DEADLINE)

    def status(org: str, now) -> dict:
        return invoice_status(con, org, H0, H1, now=now, deadline=GATE_DEADLINE)

    before = status(ORG, H1)
    overdue = status(ORG, GATE_DEADLINE)
    other = status(GATE_OTHER_ORG, H1)
    try:
        release_invoice(con, ORG, **period, now=H1, next_start=H1)
        early_refused = False
    except ValueError:
        early_refused = True
    released_n = release_invoice(con, ORG, **period, now=GATE_DEADLINE, next_start=H1)
    released = status(ORG, GATE_DEADLINE)

    con.execute("INSERT INTO rates VALUES (?, ?, ?, 300)", [f"hosted.ram.{NO_SKU_IC}", REGION, LEVEL])
    reprice_quarantine(con)
    carried_units = con.execute(
        "SELECT SUM(l.units_total) FROM ledger l JOIN invoice_carry_forward c ON c.usage_id = l.id"
    ).fetchone()[0] or 0.0
    this_total = invoice_total(con, ORG, H0, H1)
    next_total = invoice_total(con, ORG, H1, H2)
    all_billed = con.execute(
        "SELECT SUM(units_total) FROM ledger WHERE organization_id = ?", [ORG]
    ).fetchone()[0]

    ok = (
        before["status"] == "held" and not before["can_finalize"]
        and overdue["status"] == "overdue" and not overdue["can_finalize"]
        and other["status"] == "ready"
        and early_refused
        and released_n == 1
        and released["status"] == "released" and released["can_finalize"]
        and abs(released["carried_forward_gb_hours"] - 4) < 1e-6
        and carried_units > 0
        and abs(next_total - carried_units) < 1e-6
        and abs(this_total + next_total - all_billed) < 1e-6
    )
    return CaseResult(
        "invoice_gate",
        ok,
        f'{ORG}: "{before["status"]}" ({before["held_events"]} event, {before["held_gb_hours"]:g} '
        f'GB-hours, {", ".join(before["held_reasons"])}), "{overdue["status"]}" at the deadline. '
        f'{GATE_OTHER_ORG}: "{other["status"]}". Release before the deadline refused: '
        f'{"yes" if early_refused else "no"}. After release: "{released["status"]}", '
        f'{released["carried_forward_gb_hours"]:g} GB-hours carried forward. Once priced, the next '
        f"invoice bills them ({next_total:,.0f} units); both invoices together = everything billed "
        f"({all_billed:,.0f} units), nothing twice.",
    )


def _case_idempotent_reemit(con: duckdb.DuckDBPyConnection) -> CaseResult:
    emit_hour(con, REGION, H0, indexed_at=H0)
    n1 = con.execute("SELECT COUNT(*) FROM usage_records").fetchone()[0]
    emit_hour(con, REGION, H0, indexed_at=H0)  # re-emit same hour
    n2 = con.execute("SELECT COUNT(*) FROM usage_records").fetchone()[0]
    ok = n1 == n2 and n1 > 0
    return CaseResult(
        "idempotent_reemit", ok, f"{n1} rows after the first send, {n2} after sending the same hour again."
    )


# Plain-English help per case: what is injected and what has to be true to pass.
CASE_INFO: dict[str, tuple[str, str]] = {
    "gap_heal": (
        "The meter skips the 11:00 UTC hour (an expired credential or an outage).",
        "The missing hour is flagged, then repaired, and ends up green.",
    ),
    "unknown_sku": (
        "Plans whose metadata has no SKU. A legacy plan, a plan pinning a version of an "
        "unversioned instance configuration, a tiebreaker with no price, and an instance configuration "
        "with no price at all.",
        "The first three are billed (the tiebreaker at its master's price). The one with no price is "
        "held back, then billed once a price is added, with nothing re-metered.",
    ),
    "level_change": (
        "The org moves from gold to platinum at 12:30, so the 12:00 hour is half gold and half platinum.",
        "The new meter and the legacy path bill the same amount, equal to the hand-computed "
        "figure and higher than billing the whole hour at gold.",
    ),
    "legacy_underbill": (
        "The legacy pipeline loses the 11:30 scale-up update.",
        "The comparison reports legacy_underbill: the new meter bills more than the legacy path.",
    ),
    "idempotent_reemit": (
        "The same hour is sent twice.",
        "No duplicate usage rows are created.",
    ),
    "late_at_source": (
        "The cold tier stops at 12:00, but the metering service commits the change at 13:20, backdated. "
        "Run twice: posting each hour on the hour, then 30 minutes after it closes.",
        "On the hour, the +15 GB-hour over-bill is not silent: reconcile reports overbilled and the "
        "lateness alarm flags 12:00. With the delay, the commit lands first: billed equals what ran, "
        "reconcile is green, no alarm.",
    ),
    "invoice_gate": (
        "org-paying has usage held for a missing price (default rate missing); org-other has none.",
        "Only org-paying's invoice is blocked, and it is overdue at the close deadline. Finance can "
        "release it only after the deadline; the held usage is then billed on the next invoice once "
        "priced, never twice.",
    ),
}


CASES = (
    ("gap_heal", _case_gap_heal),
    ("unknown_sku", _case_unknown_sku),
    ("invoice_gate", _case_invoice_gate),
    ("level_change", _case_level_change),
    ("legacy_underbill", _case_legacy_underbill),
    ("idempotent_reemit", _case_idempotent_reemit),
    ("late_at_source", _case_late_at_source),
)


def run_fault_suite(poc_dir, rates_csv) -> dict:
    """Each case gets a fresh DB so faults do not cross-contaminate."""
    results: list[CaseResult] = []
    for name, fn in CASES:
        con = bootstrap(poc_dir, rates_csv)
        try:
            results.append(fn(con))
        except Exception as exc:  # noqa: BLE001 — gate must report failures
            results.append(CaseResult(name, False, f"exception: {exc}"))
        finally:
            con.close()

    passed = sum(1 for r in results if r.ok)
    failed = [r.name for r in results if not r.ok]
    return {
        "ok": len(failed) == 0,
        "passed": passed,
        "total": len(results),
        "failed": failed,
        "cases": [
            {
                "name": r.name,
                "ok": r.ok,
                "detail": r.detail,
                **dict(zip(("fault", "passes"), CASE_INFO.get(r.name, ("", "")))),
            }
            for r in results
        ],
    }
