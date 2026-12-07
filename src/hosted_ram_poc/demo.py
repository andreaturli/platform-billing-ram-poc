from __future__ import annotations

import argparse
import json
import shutil
import sys
import textwrap
from datetime import timedelta, timezone
from pathlib import Path

from hosted_ram_poc.actuals import synthesize_actuals_from_plans
from hosted_ram_poc.conservation import close_hours
from hosted_ram_poc.cutover import run_cutover_rehearsal
from hosted_ram_poc.dual_run import summarize_dual_run
from hosted_ram_poc.faults import run_fault_suite
from hosted_ram_poc.invoice_gate import invoice_status
from hosted_ram_poc.meter import catch_up, emit_hour, get_watermark
from hosted_ram_poc.pipeline import pipeline_summary, run_pipeline
from hosted_ram_poc.pli_experiment import export_experiment_csv, run_pli_experiment
from hosted_ram_poc.pricing import price_pending, reprice_quarantine
from hosted_ram_poc.reconcile import reconcile_hour
from hosted_ram_poc.store import PLAN_INSERT
from hosted_ram_poc.seed import (
    CLUSTER_LEGACY,
    CLUSTER_NO_SKU,
    CLUSTER_TIEBREAKER,
    CLUSTER_VERSIONED,
    MISSING_SKU_CLUSTERS,
    NO_SKU_IC,
    TIEBREAKER_IC,
    TIEBREAKER_MASTER_IC,
    H0,
    H1,
    H2,
    LEVEL,
    ORG,
    REGION,
    bootstrap,
    seed_missing_sku_plans,
)

ROOT = Path(__file__).resolve().parents[2]
POC_DIR = ROOT / ".poc"
RATES = ROOT / "data" / "rates.csv"
# Close deadline for the H0 invoice; finance may release a still-blocked invoice after it.
INVOICE_DEADLINE = H1 + timedelta(days=3)


def _show(con, sql: str, params: list | None = None) -> None:
    # A fresh cursor: an unfinished execute() on con would block con.sql().
    cur = con.cursor()
    cur.sql("SET TimeZone = 'UTC'")
    print(cur.sql(sql, params=params))


def _print_table(con, sql: str, title: str) -> None:
    print(f"\n=== {title} ===")
    _show(con, sql)


def _step(n: int, total: int, title: str, *why: str) -> None:
    print(f"\n━━ Step {n}/{total} · {title} ━━")
    for line in why:
        print(f"  {line}")


def _utc(ts) -> str:
    return "none" if ts is None else f"{ts.astimezone(timezone.utc):%H:%M} UTC"


def _hour_label(hour) -> str:
    labels = {H0: "H0", H1: "H1", H2: "H2"}
    end = hour.astimezone(timezone.utc) + timedelta(hours=1)
    return f"{labels.get(hour, '??')} {_utc(hour)[:5]}–{end:%H:%M} UTC"


def _plans_table(con) -> None:
    _show(con,
        """
        SELECT cluster_id, coalesce(instance_config_name, '(no SKU on plan)') AS ic,
               plan_attempt_id AS attempt,
               instance_size_gb * instance_count * availability_zones AS capacity_gb,
               strftime(started, '%H:%M') AS started,
               coalesce(strftime(stopped, '%H:%M'), 'open') AS stopped
        FROM plans ORDER BY cluster_id, ic, attempt
        """
    )


def _manifests_table(con) -> None:
    _show(con,
        """
        SELECT strftime(hour, '%H:%M') AS hour, record_count AS usage_events,
               total_gb_hours AS gb_hours, left(content_hash, 12) AS content_hash
        FROM manifests ORDER BY manifests.hour
        """
    )


def _actuals_table(con) -> None:
    _show(con,
        """
        SELECT strftime(hour, '%H:%M') AS hour,
               round(sum(memory_limit_gb * seconds_alive / 3600.0), 2) AS gb_hours_running
        FROM actuals WHERE region = ? GROUP BY actuals.hour ORDER BY actuals.hour
        """,
        [REGION],
    )


def _ledger_table(con) -> None:
    _print_table(
        con,
        """
        SELECT cluster_id, pli, strftime(usage_timestamp, '%H:%M') AS usage_hour,
               strftime(indexed_at, '%H:%M') AS arrival, usage_count AS gb_hours,
               rate_centicents, units_total
        FROM ledger ORDER BY usage_timestamp, cluster_id, pli
        """,
        "Ledger",
    )


def _heartbeat_table(con) -> None:
    _print_table(
        con,
        """
        SELECT region, strftime(hour, '%H:%M') AS hour, status, unattributed_gb_hours,
               coverage_deployments
        FROM reconcile_results ORDER BY reconcile_results.hour
        """,
        "Reconcile heartbeats",
    )


def _reconcile_lines(con, hours) -> None:
    for hour in hours:
        result = reconcile_hour(con, REGION, hour)
        print(
            f"  {_hour_label(hour)}: status={result.status} "
            f"billed={result.billed_gb_hours:.2f} fleet={result.fleet_gb_hours:.2f} "
            f"unattributed={result.unattributed_gb_hours:.2f} — {result.detail}"
        )


def run_demo() -> int:
    print("Hosted RAM-hours metering POC: happy path.")
    print("  We simulate one org with two clusters for three hours (10:00–13:00 UTC).")
    print("  The meter turns plan state into usage events, pricing turns usage into")
    print("  bills, and reconcile checks that every running GB-hour was billed.")
    print("  Each step below explains itself before it prints its tables.")
    con = bootstrap(POC_DIR, RATES)

    _step(
        1, 5, "Seed",
        f"One org ({ORG}, {LEVEL}) with two deployments in {REGION}. Each row is one plan attempt for one",
        "instance configuration (IC: a node role on a cloud instance type, e.g. aws.es.datahot.i3).",
        "capacity_gb = instance_size_gb × instance_count × availability_zones.",
        "Watch cluster-acme: datahot.i3 scales 16 → 32 GB at 11:30, datacold.i3en.2 stops at 12:00.",
    )
    _plans_table(con)
    n_rates = con.execute("SELECT count(*) FROM rates").fetchone()[0]
    print(f"  Loaded {n_rates} hosted.ram.* rate rows (pli × region × level) from data/rates.csv.")

    _step(
        2, 5, "Meter (option A: capacity meter reads plan state)",
        "For each hour, the meter reads plan state and sends one usage event per (cluster, IC).",
        "",
        "  watermark = last hour sent",
        "  emit_hour = send one hour, move the watermark",
        "  catch_up  = emit_hour for every hour after the watermark",
        "",
        "A new meter has no watermark, so we send H0 first, then catch_up does the rest.",
    )
    emit_hour(con, REGION, H0, indexed_at=H0)
    caught_up = catch_up(con, REGION, H2)
    print()
    print(f"  {_hour_label(H0)}  ← emit_hour")
    for h in caught_up:
        print(f"  {_hour_label(h)}  ← catch_up")
    print(f"  Watermark: none → {_utc(H0)} → {_utc(get_watermark(con, REGION))}")
    _manifests_table(con)
    print(
        "  11:00: acme's hot tier grew from 16 to 32 GB at 11:30, so it bills 8 + 16 = 24 GB-hours\n"
        "  in one usage event. 12:00: no cold tier, it stopped at 12:00."
    )

    _step(
        3, 5, "Actuals (what really ran)",
        "Step 2 metered what the plans say ran. This step asks the machines instead.",
        "",
        "  actuals = per instance: memory × time alive, reported by the host (Metricbeat in prod)",
        "",
        "Step 5 compares the two. RAM that ran but was never billed shows up there.",
        "Here the actuals are generated from the same plans, so they match.",
    )
    for hour in (H0, H1, H2):
        synthesize_actuals_from_plans(con, REGION, hour)
    _actuals_table(con)

    _step(
        4, 5, "Price",
        "Each usage event joins a rate on (pli, region, level). units_total = GB-h × rate (centicents / GB-h).",
        "No rate → quarantine and page; billable capacity is never priced at $0.",
    )
    stats = price_pending(con)
    print(f"  Priced {stats['billed']} usage events into the ledger; quarantined {stats['quarantined']}.")

    _step(
        5, 5, "Reconcile (match bill to actuals)",
        "For each hour, compare what we billed (ledger) to what the machines report (actuals).",
        "",
        "  billed    = sum(usage_events × rate) for all ICs",
        "  fleet     = sum(memory × time alive) from hosts",
        "  status    = green (match), quarantine (rate missing), or unattributed (fleet > billed)",
        "",
        "If fleet > billed, that RAM ran but was never metered. That's the alarm.",
    )
    _reconcile_lines(con, (H0, H1, H2))
    _ledger_table(con)
    print(
        "  usage_hour = the hour the RAM existed; it picks the price.\n"
        "  arrival    = when the pipeline accepted the usage event (H0 is pinned to 10:00; catch-up hours\n"
        "               arrive at run time). Ids are deterministic, so re-emitting an hour adds no rows."
    )
    _heartbeat_table(con)
    print(
        "  Heartbeat = one row per region per hour, written even when everything is green.\n"
        "    status                 = the verdict from Step 5 (green = nothing wrong found)\n"
        "    unattributed_gb_hours  = running RAM with no usage event (should be 0)\n"
        "    coverage_deployments   = how many clusters the check looked at\n"
        "  Coverage shows the check ran: 'green, 2 clusters' differs from 'green, 0 clusters'."
    )
    print("\nHappy path done: every hour billed = fleet, nothing quarantined. DB:", POC_DIR / "poc.duckdb")
    return 0


def _invoice_table(con, title: str) -> None:
    """ORG's invoice for H0: rate card lines, plus usage held for a missing price."""
    print(f"\n=== {title} ===")
    cur = con.cursor()
    cur.sql("SET TimeZone = 'UTC'")
    cur.sql(
        """
        WITH lines AS (
            SELECT l.organization_id AS org, l.pli AS line_item,
                   string_agg(DISTINCT u.instance_configuration_id, ', '
                              ORDER BY u.instance_configuration_id) AS metered_as,
                   sum(l.usage_count) AS gb_hours,
                   CAST(any_value(l.rate_centicents) AS VARCHAR) AS price,
                   sum(l.units_total) AS units
            FROM ledger l JOIN usage_records u USING (id)
            WHERE l.usage_timestamp = $hour
            GROUP BY ALL
            UNION ALL
            SELECT u.organization_id, q.pli, string_agg(DISTINCT u.instance_configuration_id, ', '),
                   sum(q.usage_count), 'held: no price', NULL
            FROM quarantine q JOIN usage_records u USING (id)
            WHERE q.usage_timestamp = $hour
            GROUP BY ALL
        )
        SELECT line_item, metered_as, gb_hours, price, ecu FROM (
            SELECT *, 0 AS ord FROM lines WHERE org = $org
            UNION ALL
            SELECT org, 'TOTAL', NULL, sum(gb_hours), NULL, sum(ecu), 1
            FROM lines WHERE org = $org GROUP BY org
        )
        ORDER BY ord, line_item
        """,
        params={"hour": H0, "org": ORG},
    ).show(max_width=140)


def _print_invoice_gate(con) -> dict:
    """Invoice gate for ORG's H0 invoice, checked at the end of the period."""
    gate = invoice_status(con, ORG, H0, H1, now=H1, deadline=INVOICE_DEADLINE)
    held = (
        f"{gate['held_events']} usage event with {gate['held_gb_hours']:.2f} GB-hours held "
        f"for {', '.join(gate['held_reasons'])}"
        if gate["held_events"]
        else "nothing held"
    )
    verdict = "can be sent" if gate["can_finalize"] else "blocked"
    print(f"  Invoice gate {ORG} · H0: status={gate['status']}, {held}; invoice {verdict}.")
    return gate


BILLING_STAGES = (
    "Raw usage events", "Billable metrics", "Rate card", "Customer contracts", "Itemized invoice",
)


# Per step of fault-unknown-sku: (today in production, what the demo proposes, what it mocks).
STAGE_CONTEXT = {
    "setup": (
        ("Plans live in ZooKeeper, written by the plan writer. Nothing independent",
         "reports the RAM that actually ran."),
        ("Actuals from the hosts as ground truth, shared with billing only by",
         "cluster_id and hour."),
        ("Plans are DuckDB rows; actuals are synthesized from the same plans.",),
    ),
    1: (
        ("The plan writer records metering work items with metadata.sku ('unknown' if",
         "missing); the legacy path syncs them into billing Postgres as plans/topologies."),
        ("A capacity meter emits one hourly usage event per section to usage-api: facts",
         "only, no SKU, plus a manifest and a contiguous watermark. Replaces the legacy path."),
        ("The meter is the real Scala code; plans come from a JSONL file instead of",
         "ZooKeeper, and events go to files instead of usage-api."),
    ),
    2: (
        ("Hosted capacity is never a usage metric: billing prices plan time slices.",
         "Glue only dedupes and validates usage-api events; sums happen at query time."),
        ("A billable metric (GB-hours per org × instance configuration × hour), computed",
         "once and checked against actuals before any price is applied."),
        ("A SQL SUM over usage events in DuckDB stands in for Glue + the metric layer.",),
    ),
    3: (
        ("~1M capacity-encoded SKUs ({level_}{sku}_{region}_{capacity}_{azs}); any",
         "mismatch maps to the 'unknown' product, priced at $0."),
        ("One price per instance configuration id × region × level (~191 × 4 rows),",
         "plus one rule: a tiebreaker is priced as its cluster's master."),
        ("data/rates.csv: real Hosted prices (four levels) from the public pricing table.",),
    ),
    4: (
        ("Billing applies the org's level plus commits, credits and discounts.",),
        ("No change: contracts read the rate card, never the meter.",),
        ("Only the level, read from the plans.",),
    ),
    5: (
        ("Billing prices plan slices by SKU; 'unknown' bills $0 with no alarm.",
         "The gap went unnoticed for six months."),
        ("Usage with no price is held (quarantine), never $0, and reconcile flags the hour",
         "against actuals at once."),
        ("A DuckDB ledger stands in for the cost service and the invoice; units, not dollars.",),
    ),
    "fix": (
        ("Fix the plan writer, force no-op plan changes to resync, then run a script to",
         "estimate the underbilling and send it to finance."),
        ("Add the rate card row and re-price the held usage. Nothing is re-metered.",),
        ("A row inserted into the rates table; 300 is an illustrative price.",),
    ),
}


def _context(key) -> None:
    today, proposed, mocked = STAGE_CONTEXT[key]
    for label, lines in (("Today:", today), ("Proposed:", proposed), ("Mocked:", mocked)):
        for i, line in enumerate(lines):
            print(f"  {label if i == 0 else '':<10}{line}")


def _stage(n: int, look_for: str, *why: str) -> None:
    """Step header for fault-unknown-sku: where we are, today vs proposed vs mocked, what to check."""
    trail = " › ".join(f"[{s}]" if i == n else s for i, s in enumerate(BILLING_STAGES, 1))
    print(f"\n━━ Step {n}/{len(BILLING_STAGES)} · {BILLING_STAGES[n - 1]} ━━")
    print(f"  {trail}")
    for line in why:
        print(f"  {line}")
    _context(n)
    print(f"  Look for: {look_for}")


def run_fault_unknown_sku() -> int:
    con = bootstrap(POC_DIR, RATES)
    new = "', '".join(MISSING_SKU_CLUSTERS)
    print("Fault: unknown SKU, plans the legacy path could not map to a product.")
    print("  In production the plan writer copied the SKU from plan metadata. Legacy plans have")
    print("  no SKU there, so it wrote 'unknown', which was priced at $0. The unknown-SKU monitor")
    print("  read the same tables as billing and broke with them, so it took six months to notice.")
    print()
    print("  The fix is to keep every concern in its own stage:")
    print("    " + " › ".join(BILLING_STAGES))
    print("  The meter records only what ran. It never picks a product, so it cannot write 'unknown'.")
    print("  Products and prices live in one place, the rate card. Usage with no price is held")
    print("  on the invoice as 'held: no price', never billed at $0.")
    print()
    print("  Four clusters, one per cause in the root-cause analysis:")
    print(f"    {CLUSTER_LEGACY}: legacy plan, no SKU on the plan.")
    print(f"    {CLUSTER_NO_SKU}: plan on {NO_SKU_IC}, which is not on the rate card.")
    print(f"    {CLUSTER_VERSIONED}: pins version 2 of an instance configuration that has no versions.")
    print(f"    {CLUSTER_TIEBREAKER}: a tiebreaker on an instance configuration that is not on the rate card.")

    seed_missing_sku_plans(con)
    synthesize_actuals_from_plans(con, REGION, H0)
    print("\n━━ Setup · What ran in H0 (before any stage) ━━")
    print("  The plans of the four clusters (plan_sku is what the old plan writer copied; nothing")
    print("  below reads it). The machines report their RAM as actuals, our ground truth.")
    _context("setup")
    print("  Look for: plan_sku is (none) on legacy, default, versioned and the tiebreaker;")
    print("  68 GB-hours ran in H0.")
    _print_table(
        con,
        f"""
        SELECT cluster_id, role, instance_configuration_id,
               coalesce(CAST(instance_configuration_version AS VARCHAR), '-') AS pinned_version,
               coalesce(instance_config_name, '(none)') AS plan_sku
        FROM plans
        WHERE cluster_id IN ('{new}')
        ORDER BY cluster_id, role
        """,
        "The four clusters",
    )
    print("\n=== Actuals (all clusters, H0) ===")
    _actuals_table(con)

    _stage(
        1, "every section has an event, with no SKU column and no 'unknown'.",
        "The meter turns each plan section into one usage event per hour: cluster,",
        "instance configuration id, role, GB-hours. Facts only, no product and no price.",
        "The manifest seals the hour (count + GB-hours + hash).",
    )
    emit_hour(con, REGION, H0, indexed_at=H0)
    print(f"  {_hour_label(H0)}  ← emit_hour (sent)")
    _manifests_table(con)
    _print_table(
        con,
        f"""
        SELECT strftime(usage_timestamp, '%H:%M') AS usage_hour, cluster_id, role,
               instance_configuration_id, usage_count AS gb_hours
        FROM usage_records
        WHERE cluster_id IN ('{new}')
        ORDER BY cluster_id, role
        """,
        f"Usage events for the four clusters · {_hour_label(H0)}",
    )

    _stage(
        2, "'Metered 68.00 GB-hours vs 68.00 running → complete'.",
        "One metric, hosted RAM GB-hours = SUM(gb_hours), grouped by org and instance",
        "configuration id. Checked against the actuals before any price is involved, so",
        "metering is proven complete even if a product is missing.",
    )
    print(f"\n=== Metric hosted_ram_gb_hours (four clusters) · {_hour_label(H0)} ===")
    _show(
        con,
        f"""
        SELECT organization_id, instance_configuration_id, sum(usage_count) AS ram_gb_hours
        FROM usage_records
        WHERE usage_timestamp = ? AND cluster_id IN ('{new}')
        GROUP BY ALL ORDER BY ALL
        """,
        [H0],
    )
    metered, running = con.execute(
        """
        SELECT (SELECT sum(usage_count) FROM usage_records WHERE region = $r AND usage_timestamp = $h),
               (SELECT sum(memory_limit_gb * seconds_alive / 3600.0) FROM actuals
                WHERE region = $r AND hour = $h)
        """,
        {"r": REGION, "h": H0},
    ).fetchone()
    print(f"  Metered {metered:.2f} GB-hours vs {running:.2f} running → "
          f"{'complete' if abs(metered - running) < 0.01 else 'GAP'}")

    _stage(
        3, f"aws.es.master.legacy → '(none → master price)', {NO_SKU_IC} → '(none)'.",
        "The only place that knows products and prices: one row per instance configuration id",
        "(product hosted.ram.<id>) × region × level. One rule: a tiebreaker with no price of",
        f"its own is priced as its cluster's master. {NO_SKU_IC} is not on the rate card.",
    )
    _print_table(
        con,
        f"""
        SELECT DISTINCT u.instance_configuration_id, u.pli AS product, u.region,
               coalesce(CAST(r.level AS VARCHAR), '-') AS level,
               coalesce(CAST(r.price_centicents AS VARCHAR),
                        CASE WHEN u.role = 'tiebreaker' THEN '(none → master price)'
                             ELSE '(none)' END) AS price_centicents
        FROM usage_records u
        LEFT JOIN rates r ON r.pli = u.pli AND r.region = u.region AND r.level = u.level
        WHERE u.cluster_id IN ('{new}')
        ORDER BY ALL
        """,
        "Rate card rows for the four clusters' instance configurations",
    )

    _stage(
        4, f"{ORG} pays the {LEVEL} level, so step 5 uses the {LEVEL} prices.",
        "The contract says which rate card and level an org pays. In this POC it only",
        "picks the level; production also applies commits, credits and discounts here.",
    )
    _print_table(
        con,
        """
        SELECT DISTINCT organization_id, 'hosted-ram' AS rate_card, level, region
        FROM plans ORDER BY ALL
        """,
        "Contracts",
    )

    _stage(
        5, f"{NO_SKU_IC} 'held: no price' (not $0), status=quarantine, unattributed=4.00, "
        "invoice gate status=held.",
        "Each metric line × rate card price at the contract's level. Usage with no price",
        "stays on the invoice as 'held: no price' and the hour is flagged against actuals.",
        "The invoice gate blocks the org's invoice while any of its usage is held.",
    )
    stats = price_pending(con)
    print(f"  Invoiced {stats['billed']} usage events; held {stats['quarantined']} (no price).")
    _invoice_table(con, f"Invoice {ORG} · H0 {_utc(H0)}")
    zero_units = con.execute(
        "SELECT COUNT(*) FROM ledger WHERE units_total = 0 AND usage_count > 0"
    ).fetchone()[0]
    print(f"  Invoice lines with usage > 0 and units = 0: {zero_units} (must be 0)")
    print("  Invoice vs actuals:")
    _reconcile_lines(con, (H0,))
    status_before = reconcile_hour(con, REGION, H0).status
    gate_before = _print_invoice_gate(con)

    missing_pli = f"hosted.ram.{NO_SKU_IC}"
    print("\n━━ Fix · Add the missing rate card row, then re-invoice ━━")
    print("  " + " › ".join(
        f"[{s}]" if s in ("Rate card", "Itemized invoice") else s for s in BILLING_STAGES
    ))
    print(f"  Pricing adds {missing_pli} ({REGION}, {LEVEL}; 300 is illustrative).")
    print("  Only the rate card changes: the usage events, metric and manifest stay as they are,")
    print("  so nothing is re-metered.")
    _context("fix")
    print(f"  Look for: {NO_SKU_IC} billed at 300, status=green, unattributed=0.00, invoice gate ready.")
    print("  (If the rate were still missing at the close deadline, finance could release the")
    print("  invoice and carry the held usage to the next one: see `faults`, case invoice_gate.)")
    manifest_before = con.execute(
        "SELECT content_hash FROM manifests WHERE region = ? AND hour = ?", [REGION, H0]
    ).fetchone()[0]
    usage_before = con.execute("SELECT COUNT(*) FROM usage_records").fetchone()[0]
    con.execute("INSERT INTO rates VALUES (?, ?, ?, 300)", [missing_pli, REGION, LEVEL])
    repriced = reprice_quarantine(con)
    print(f"  Re-invoiced {repriced['billed']} held usage events; still held {repriced['quarantined']}.")
    _invoice_table(con, f"Invoice {ORG} · H0 {_utc(H0)} (after the rate card fix)")
    print("  Invoice vs actuals:")
    _reconcile_lines(con, (H0,))
    gate_after = _print_invoice_gate(con)

    legacy_billed = con.execute(
        "SELECT COUNT(*) FROM ledger WHERE cluster_id = ? AND units_total > 0", [CLUSTER_LEGACY]
    ).fetchone()[0]
    versioned_billed = con.execute(
        "SELECT COUNT(*) FROM ledger WHERE cluster_id = ? AND units_total > 0", [CLUSTER_VERSIONED]
    ).fetchone()[0]
    tiebreaker_billed = con.execute(
        "SELECT COUNT(*) FROM ledger l JOIN usage_records u USING (id) "
        "WHERE u.instance_configuration_id = ? AND l.pli = ? AND l.units_total > 0",
        [TIEBREAKER_IC, f"hosted.ram.{TIEBREAKER_MASTER_IC}"],
    ).fetchone()[0]
    default_billed = con.execute(
        "SELECT COUNT(*) FROM ledger WHERE cluster_id = ? AND units_total > 0", [CLUSTER_NO_SKU]
    ).fetchone()[0]
    manifest_after = con.execute(
        "SELECT content_hash FROM manifests WHERE region = ? AND hour = ?", [REGION, H0]
    ).fetchone()[0]
    usage_after = con.execute("SELECT COUNT(*) FROM usage_records").fetchone()[0]
    status_after = reconcile_hour(con, REGION, H0).status
    checks = {
        "raw usage events name no product (no 'unknown')": con.execute(
            "SELECT COUNT(*) FROM usage_records WHERE pli LIKE '%unknown%'"
        ).fetchone()[0] == 0,
        "metric matches actuals before pricing": abs(metered - running) < 0.01,
        f"{CLUSTER_LEGACY} invoiced by instance configuration id": legacy_billed == 1,
        f"{CLUSTER_VERSIONED} invoiced (version does not affect the price)": versioned_billed == 1,
        f"{CLUSTER_TIEBREAKER} tiebreaker invoiced at the master price": tiebreaker_billed == 1,
        "no invoice line at $0": zero_units == 0,
        f"H0 flagged before the fix ({CLUSTER_NO_SKU} held)": status_before == "quarantine",
        f"after the rate card fix {CLUSTER_NO_SKU} is invoiced and H0 is green": (
            default_billed == 1 and status_after == "green"
        ),
        f"{ORG}'s invoice blocked while usage is held": (
            gate_before["status"] == "held" and not gate_before["can_finalize"]
        ),
        f"{ORG}'s invoice ready after the fix": gate_after["status"] == "ready",
        "nothing re-metered (same usage events, same manifest hash)": (
            usage_before == usage_after and manifest_before == manifest_after
        ),
    }
    print()
    for label, passed in checks.items():
        print(f"  {'✔' if passed else '✘'} {label}")
    ok = all(checks.values())
    print("OK" if ok else "FAILED")
    return 0 if ok else 1


def run_cutover() -> int:
    con = bootstrap(POC_DIR, RATES)
    print("Cutover rehearsal: legacy-path underbill + gauge path + H2 handoff.")
    result = run_cutover_rehearsal(con)
    print(json.dumps({k: v for k, v in result.items() if k != "dual"}, default=str, indent=2))
    print("\n=== Dual-run by hour ===")
    for row in summarize_dual_run(con):
        print(
            f"  {row[0]}  {row[1]:18}  gauge_gb={row[2]:.1f} legacy_gb={row[3]:.1f}  {row[7]}"
        )
    print("\nOK" if result["ok"] else "\nFAILED")
    return 0 if result["ok"] else 1


def run_pipeline_cmd() -> int:
    con = bootstrap(POC_DIR, RATES)
    print("Mini pipeline: meter → usage-api → Glue → usage-shaped → priced_costs")
    emit_hour(con, REGION, H0, indexed_at=H0)
    catch_up(con, REGION, H2)
    result = run_pipeline(con, REGION, [H0, H1, H2])
    for hop_row in pipeline_summary(con):
        print(
            f"  {hop_row[0]:10} {hop_row[1]}  n={hop_row[2]:3}  "
            f"gb={hop_row[3]:7.2f}  {hop_row[4]:14}  {hop_row[5][:12]}…"
        )
    print("\nCorrupt Glue (expect hash_mismatch):")
    bad = run_pipeline(con, REGION, [H0], corrupt_glue=True)
    print(f"  corrupt ok={bad['ok']} status={bad['hours'][0]['status']}")
    print("\nOK" if result["ok"] and not bad["ok"] else "\nFAILED")
    return 0 if result["ok"] and not bad["ok"] else 1


def run_faults_cmd() -> int:
    print("Fault suite: quality gate for the metering pipeline.")
    print("  Each case injects one fault (a missing hour, an unpriced plan, a level change, a change")
    print("  committed late at source, ...) into a fresh database and checks that billing stays correct: nothing")
    print("  is billed at $0, missing usage is healed, and re-sent usage is not duplicated.")
    print("  Exits non-zero if any case fails, so it can gate a release.")
    result = run_fault_suite(POC_DIR, RATES)
    for case in result["cases"]:
        mark = "PASS" if case["ok"] else "FAIL"
        print(f"\n  [{mark}] {case['name']}")
        for label, key in (("Fault", "fault"), ("Passes when", "passes"), ("What happened", "detail")):
            if case.get(key):
                print(
                    textwrap.fill(
                        case[key],
                        width=110,
                        initial_indent=f"      {label + ':':<15}",
                        subsequent_indent=" " * 21,
                    )
                )
    print(f"\n{result['passed']}/{result['total']} passed")
    return 0 if result["ok"] else 1


def run_conservation_cmd() -> int:
    con = bootstrap(POC_DIR, RATES)
    print("Conservation close-gate: fleet = billed + free + unattributed.")
    emit_hour(con, REGION, H0, indexed_at=H0)
    catch_up(con, REGION, H2)
    for hour in (H0, H1, H2):
        synthesize_actuals_from_plans(con, REGION, hour)
    price_pending(con)
    result = close_hours(con, REGION, [H0, H1, H2])
    for row in result["hours"]:
        print(
            f"  {row['hour'].isoformat()}  {row['status']:8}  "
            f"fleet={row['fleet_gb_hours']:.2f} residual={row['residual_gb_hours']:.4f}  "
            f"{row['detail']}"
        )
    print("\nOK" if result["ok"] else "\nFAILED")
    return 0 if result["ok"] else 1


def run_pli_cmd() -> int:
    con = bootstrap(POC_DIR, RATES)
    print("PLI cardinality: region as price dimension vs region-in-identifier.")
    result = run_pli_experiment(con)
    out = POC_DIR / "pli_experiment.csv"
    n = export_experiment_csv(con, out)
    print(json.dumps(result, indent=2))
    print(f"Wrote {n} rows → {out}")
    return 0 if result.get("ok") else 1


def run_outbox_relay_cmd() -> int:
    from hosted_ram_poc.outbox import (
        RELAY_FAULTS,
        render_billing_matrix,
        render_relay_matrix,
        run_billing_matrix,
        run_relay_matrix,
        scala_parity,
    )

    print("Plan-change outbox: ZK multi → relay (Kafka txn) → billing consumer-meter → usage-api.")
    print("\n== Relay faults: plan changes seen by a read_committed consumer ==")
    relay_rows = run_relay_matrix()
    print(render_relay_matrix(relay_rows))
    print("\n== Billing: billed − truth GB-h per posting mode / late-event strategy ==")
    billing_rows = run_billing_matrix()
    print(render_billing_matrix(billing_rows))
    ok = all(r.exactly_once for r in relay_rows if r.relay_mode == "exactly_once")
    ok &= len([r for r in relay_rows if r.relay_mode == "exactly_once"]) == len(RELAY_FAULTS)
    transport = {"late_at_source", "lost_terminate"}
    ok &= all(
        r.ok
        for r in billing_rows
        if r.mode == "hourly" and r.strategy in ("gate", "gate_delta") and r.scenario not in transport
    )
    if shutil.which("scala-cli"):
        parity = scala_parity(POC_DIR / "outbox-parity")
        print(
            f"\nScala parity (hourly consumer vs capacity-meter, happy seed): "
            f"{parity['consumer_records']}/{parity['scala_records']} records, "
            f"{len(parity['mismatched'])} mismatched"
        )
        ok &= not parity["mismatched"] and parity["scala_records"] == parity["consumer_records"]
    else:
        print("\nScala parity skipped: scala-cli not on PATH")
    print("\nOK" if ok else "\nFAILED")
    return 0 if ok else 1


def run_all() -> int:
    """Run every ambitious POC step in order; fail on first gate failure."""
    steps = [
        ("demo", run_demo),
        ("pipeline", run_pipeline_cmd),
        ("conservation", run_conservation_cmd),
        ("pli", run_pli_cmd),
        ("cutover-rehearsal", run_cutover),
        ("faults", run_faults_cmd),
        ("outbox-relay", run_outbox_relay_cmd),
    ]
    for name, fn in steps:
        print(f"\n######## {name} ########")
        code = fn()
        if code != 0:
            print(f"ABORT at {name}")
            return code
    print("\n######## all steps green ########")
    return 0


COMMANDS = {
    "demo": run_demo,
    "fault-unknown-sku": run_fault_unknown_sku,
    "cutover-rehearsal": run_cutover,
    "pipeline": run_pipeline_cmd,
    "faults": run_faults_cmd,
    "conservation": run_conservation_cmd,
    "pli": run_pli_cmd,
    "outbox-relay": run_outbox_relay_cmd,
    "all": run_all,
}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="hosted-ram-poc")
    parser.add_argument(
        "command",
        choices=tuple(COMMANDS),
        help="demo | pipeline | conservation | pli | cutover-rehearsal | faults | outbox-relay | all | …",
    )
    args = parser.parse_args(argv)
    POC_DIR.mkdir(parents=True, exist_ok=True)
    sys.exit(COMMANDS[args.command]())


if __name__ == "__main__":
    main()
