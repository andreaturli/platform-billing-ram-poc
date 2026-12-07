"""Transactional outbox → exactly-once relay → billing consumer-meter → usage-api (sim backends)."""

from __future__ import annotations

import shutil

import pytest

from hosted_ram_poc.outbox import (
    RELAY_FAULTS,
    RunResult,
    run_billing_matrix,
    run_relay_fault,
    scala_parity,
)
from hosted_ram_poc.usage_api import HttpUsageSink, UsageApiDouble

TRANSPORT_FAULTS = (
    "happy",
    "broker_outage",
    "consumer_crash_before_commit",
    "usage_api_down",
    "late_event",
    "long_lived_plan",
    "zk_commit_fails",
    "producer_dead",
)


@pytest.fixture(scope="module")
def relay_rows():
    return {(f, m): run_relay_fault(f, m) for f in RELAY_FAULTS for m in ("exactly_once", "at_least_once")}


@pytest.fixture(scope="module")
def billing() -> dict[tuple[str, str, str], RunResult]:
    return {(r.scenario, r.mode, r.strategy): r for r in run_billing_matrix()}


# --- relay -------------------------------------------------------------------
def test_exactly_once_relay_survives_every_fault(relay_rows):
    for fault in RELAY_FAULTS:
        r = relay_rows[(fault, "exactly_once")]
        assert r.exactly_once, r
        assert r.outbox_left == 0, r
        assert r.billing_ok, r


@pytest.mark.parametrize(
    "fault",
    ["relay_crash_before_commit", "relay_crash_after_commit_before_delete", "zombie_relay", "plan_writer_ambiguous_retry"],
)
def test_at_least_once_baseline_duplicates_but_idempotent_billing_absorbs_it(relay_rows, fault):
    r = relay_rows[(fault, "at_least_once")]
    assert r.dupes > 0 and r.gaps == 0
    assert r.billing_ok


def test_zombie_relay_is_fenced(relay_rows):
    assert relay_rows[("zombie_relay", "exactly_once")].fenced
    assert not relay_rows[("zombie_relay", "at_least_once")].fenced


def test_aborted_transactions_are_only_visible_to_read_uncommitted(relay_rows):
    r = relay_rows[("relay_crash_before_commit", "exactly_once")]
    assert r.dupes == 0 and r.uncommitted_dupes > 0


def test_versioned_multi_rejects_concurrent_plan_write(relay_rows):
    eos = relay_rows[("zk_commit_fails", "exactly_once")]
    alo = relay_rows[("zk_commit_fails", "at_least_once")]
    assert eos.committed_changes == alo.committed_changes - 1
    assert "BadVersion" in eos.notes and "clobbered" in alo.notes


def test_broker_outage_holds_items_in_outbox(relay_rows):
    assert "outbox held 4" in relay_rows[("broker_outage", "exactly_once")].notes


# --- billing consumer-meter ----------------------------------------------------
@pytest.mark.parametrize("mode", ["hourly", "hybrid"])
@pytest.mark.parametrize("strategy", ["gate", "gate_delta"])
def test_gate_is_exact_for_transport_faults(billing, mode, strategy):
    for scn in TRANSPORT_FAULTS:
        assert billing[(scn, mode, strategy)].ok, (scn, billing[(scn, mode, strategy)])


def test_naive_same_id_repost_drops_late_correction(billing):
    r = billing[("late_event", "hourly", "naive")]
    assert r.delta_gbh == pytest.approx(-8)
    assert r.dropped_corrections == 1


def test_delta_revisions_fix_late_increase(billing):
    assert billing[("late_event", "hourly", "delta")].ok


def test_hybrid_per_change_ids_double_bill_without_gate(billing):
    assert billing[("late_event", "hybrid", "naive")].delta_gbh == pytest.approx(16)
    assert billing[("late_event", "hybrid", "delta")].unfixable_overbill_gbh == pytest.approx(16)


def test_gate_does_not_help_when_the_event_is_late_at_source(billing):
    for (scn, mode, _), r in billing.items():
        if scn == "late_at_source" and mode == "hourly":
            assert r.delta_gbh == pytest.approx(15)
    assert billing[("late_at_source", "hourly", "delta")].unfixable_overbill_gbh == pytest.approx(15)


def test_lost_terminate_overbills_everywhere_and_raises_no_alarm(billing):
    for (scn, mode, _), r in billing.items():
        if scn == "lost_terminate" and mode != "on_change":
            assert r.delta_gbh == pytest.approx(30) and not r.alarm


def test_gate_alarms_when_relay_watermark_stalls(billing):
    assert billing[("producer_dead", "hourly", "gate")].alarm
    assert not billing[("producer_dead", "hourly", "naive")].alarm


def test_on_change_defers_open_segments(billing):
    assert billing[("happy", "on_change", "n/a")].only_deferred
    long_lived = billing[("long_lived_plan", "on_change", "n/a")]
    assert long_lived.posts == 0 and long_lived.only_deferred
    assert not billing[("lost_terminate", "on_change", "n/a")].only_deferred


def test_consumer_crash_reposts_are_deduped_by_usage_api():
    from hosted_ram_poc.outbox import billing_scenarios, run_billing

    scn = next(s for s in billing_scenarios() if s.name == "consumer_crash_before_commit")
    api = UsageApiDouble()
    sink = HttpUsageSink(api.start())
    try:
        r = run_billing(scn, "hourly", "gate", api, sink)
        assert r.ok
        assert api.stats["duplicate"] > 0
    finally:
        sink.close()
        api.stop()


def test_gate_waits_until_consumed_events_cover_relay_high_water():
    """Real-Kafka race: relay-progress committed/visible before the same txn's plan events."""
    import json

    from hosted_ram_poc.outbox import (
        HOUR,
        PLANS_TOPIC,
        PROGRESS_TOPIC,
        ConsumerMeter,
        SimBroker,
        _iso,
        events_from_truth,
        seed_segments,
    )
    from hosted_ram_poc.seed import H0, H3, REGION

    events = events_from_truth(seed_segments())
    *early, last = sorted(events, key=lambda e: e.effective_at)
    hw: dict[str, int] = {}
    for e in events:
        hw[e.cluster_id] = max(hw.get(e.cluster_id, 0), e.plan_seq)
    broker = SimBroker()
    p = broker.transactional_producer("relay-test")
    p.init_transactions()
    p.begin()
    for e in early:
        p.produce(PLANS_TOPIC, e.cluster_id, e.to_json(), {})
    progress = {"hw": hw, "watermark": _iso(H3 + 2 * HOUR)}
    p.produce(PROGRESS_TOPIC, REGION, json.dumps(progress).encode(), {})
    p.commit()

    api = UsageApiDouble()
    sink = HttpUsageSink(api.start())
    try:
        meter = ConsumerMeter(broker, sink, "hourly", "gate", H0, H3 + HOUR, REGION)
        meter.step(H3 + 2 * HOUR)
        assert meter.posts == 0 and meter.uncovered_polls == 1

        p.begin()
        p.produce(PLANS_TOPIC, last.cluster_id, last.to_json(), {})
        p.commit()
        meter.step(H3 + 2 * HOUR)
        assert meter.posts > 0
    finally:
        sink.close()
        api.stop()


# --- usage-api double ------------------------------------------------------------
@pytest.mark.parametrize(
    ("mode", "status", "result", "stored"),
    [
        ("first_write_wins", 200, "ignored_correction", 1.0),
        ("overwrite", 200, "overwritten", 2.0),
        ("reject", 409, "conflict", 1.0),
    ],
)
def test_usage_api_duplicate_id_semantics(mode, status, result, stored):
    api = UsageApiDouble(mode)
    sink = HttpUsageSink(api.start())
    try:
        assert sink.post({"id": "r1", "usage_count": 1.0}) == (201, {"result": "created"})
        assert sink.post({"id": "r1", "usage_count": 1.0})[1]["result"] == "duplicate"
        code, body = sink.post({"id": "r1", "usage_count": 2.0})
        assert (code, body["result"]) == (status, result)
        assert float(api.records()[0]["usage_count"]) == stored
        api.down = True
        assert sink.post({"id": "r2", "usage_count": 1.0})[0] == 503
    finally:
        sink.close()
        api.stop()


@pytest.mark.skipif(shutil.which("scala-cli") is None, reason="scala-cli not on PATH")
def test_hourly_consumer_posts_match_scala_capacity_meter(tmp_path):
    parity = scala_parity(tmp_path)
    assert parity["scala_records"] > 0
    assert parity["scala_records"] == parity["consumer_records"]
    assert parity["mismatched"] == []


def test_level_change_alone_emits_a_snapshot(tmp_path):
    from pathlib import Path

    from hosted_ram_poc.outbox import events_from_truth
    from hosted_ram_poc.plans import load_plans
    from hosted_ram_poc.seed import LEVEL_CHANGE_AT, ORG, bootstrap, set_org_level

    con = bootstrap(tmp_path, Path(__file__).resolve().parents[1] / "data" / "rates.csv")
    set_org_level(con, ORG, "platinum", LEVEL_CHANGE_AT)
    bravo = sorted(
        (e for e in events_from_truth(load_plans(con)) if e.cluster_id == "cluster-bravo"),
        key=lambda e: e.plan_seq,
    )
    assert [(e.effective_at, e.level) for e in bravo][-1] == (LEVEL_CHANGE_AT, "platinum")
    assert bravo[-2].level == "gold" and bravo[-2].ics == bravo[-1].ics
