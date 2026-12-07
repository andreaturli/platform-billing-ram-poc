# Hosted RAM-hours POC — narrative

A walkthrough of what the local DuckDB + Scala POC rehearses, in story order.
Run the whole arc with `uv run hosted-ram-poc all` (needs `scala-cli`).

It rehearses **two options** for getting plan state to usage-api — **A: meter from ZK** and **B: outbox** — and everything downstream that both share. See [Two options](#two-options-plan-state--usage-api).

Design: [`ram_hours_metering_v2.md`](ram_hours_metering_v2.md). Code: `../`.

---

## Cast and timeline

One org (`org-paying`) in **`us-east-1`** with **two Hosted deployments**. Each deployment has **multiple SKUs** on the same `cluster_id` (normal Hosted shape). Subscription level is **gold for the whole org** — every IC on every deployment. Capacity billed per IC is:

```text
capacity_gb = instance_size_gb × instance_count × availability_zones
```

The meter emits **one usage record per (deployment, IC, hour)**. Seed: `seed.py`.

Instance config names are SKU names modelled on the public Elastic Cloud pricing tables (see the
[deployment pricing table](https://cloud.elastic.co/deployment-pricing-table?productType=stack_hosted)
(`GET /api/v1/saas/billing/prices?region=us-east-1`). Rates in `data/rates.csv` are those USD/GB-hour
prices converted to centicents (×10000).

### `cluster-acme` (plot device)

| Role | SKU | Gold rate | Topology (initial) | Lifecycle |
|---|---|---|---|---|
| Hot data | **`aws.es.datahot.i3`** | `$0.03` → 300 | 8 GB × 1 × **2 AZ** = **16 GB** | Scales at **11:30** to 16×1×2 = **32 GB**; stays up |
| Cold data | **`aws.es.datacold.i3en.2`** | `$0.0357` → 357 | 15 GB × 1 × 1 AZ = **15 GB** | Terminates at **H2** (12:00) |
| Master | **`aws.es.master.c5d`** | `$0.0511` → 511 | 1 GB × 1 × 1 AZ = **1 GB** | Steady |

### `cluster-bravo` (steady sibling)

| Role | SKU | Gold rate | Topology | Lifecycle |
|---|---|---|---|---|
| Hot data | **`aws.es.datahot.m5d`** | `$0.0381` → 381 | 4 GB × 1 × **2 AZ** = **8 GB** | Steady whole window |
| Master | **`aws.es.master.c5d`** | `$0.0511` → 511 | 1 GB × 1 × 1 AZ = **1 GB** | Steady |

`datahot.i3` + `datacold.i3en.2` stay on acme because the unknown-SKU root cause hinged on an `i3en` vs `i3en.2` mismatch; fault demos still quarantine a fake `…i3en.X`.

```text
UTC 27 Nov 2026

cluster-acme
  aws.es.datahot.i3
    attempt 1:  [======== 8×1×2 = 16GB ========]              (10:00 → 11:30)
    attempt 2:                                 [==== 16×1×2 = 32GB ====→
                                               11:30              (open)
  aws.es.datacold.i3en.2
    attempt 1:  [=========== 15×1×1 = 15GB ===========]
                10:00                                    12:00 (stopped)
  aws.es.master.c5d
    attempt 1:  [================ 1GB =================→

cluster-bravo
  aws.es.datahot.m5d
    attempt 1:  [================ 8GB =================→
  aws.es.master.c5d
    attempt 1:  [================ 1GB =================→
```

### Metered hours (what the gauge should emit)

GB-hours = capacity × fraction of the hour. Fleet = sum across **both** deployments.

| Hour | Wall clock (UTC) | acme (hot+cold+master) | bravo (hot+master) | Fleet |
|---|---|---:|---:|---:|
| **H0** | 10:00–11:00 | 16+15+1 = **32** | 8+1 = **9** | **41** |
| **H1** | 11:00–12:00 | 24+15+1 = **40** | **9** | **49** |
| **H2** | 12:00–13:00 | 32+0+1 = **33** | **9** | **42** |

The mid-hour **acme hot** scale is the plot device: the legacy path can lose that plan attempt; bravo and the other acme SKUs still bill.

---

## Two options: plan state → usage-api

Both options replace the legacy path's delete-on-read work items, and both end in the same place: one hourly usage event per `(cluster, IC, usage hour)` with `id = hash(cluster, ic, hour)`, posted to usage-api. They differ only in **how plan state reaches the meter**.

```text
A  meter from ZK    plan writer ── /clusters/<id>/plans ◀── read every hour ── capacity meter ──▶ usage-api

B  outbox           plan writer ── ZK multi: plan + outbox item ── relay (EOS) ──▶ Kafka ──▶ consumer-meter (billing pipeline) ──▶ usage-api
```

The **relay** moves outbox items from ZooKeeper to Kafka. **EOS** (exactly-once semantics): it publishes the plan changes and its progress record in one Kafka transaction, then deletes the outbox items. A crash or a second relay instance therefore never publishes a change twice or loses one.

| | **[A — meter from ZK](#option-a-meter-from-zk-happy-path)** | **[B — outbox](#option-b-outbox--kafka--consumer-meter)** |
|---|---|---|
| How plan state is read | Meter reads current plan + attempt history each hour | Plan writer writes an outbox item in the same ZK `multi` as the plan; relay publishes each change |
| Moving parts | Capacity meter + per-region ZK watermark | Plan writer change, relay, two Kafka topics (`cluster-plans`, `relay-progress`), consumer-meter |
| Owner | Metering service | Metering service (plan writer, relay) + billing pipeline (consumer-meter) |
| Change to the plan writer | None — reads znodes it already writes | Plan `check`/`set(version)` and outbox `create` in one `multi` (not verified in today's code) |
| Completeness signal | Contiguous watermark of hours acknowledged by usage-api | Relay watermark, opened only once consumed `plan_seq ≥ hw[cluster]` for every cluster |
| What reaches usage-api | Hourly usage events | Same: hourly/gate matched the Scala meter 18/18 ids and counts |
| Transport faults (crash, broker outage, usage-api 503) | Re-read state; idempotent ids | Exact with hourly/gate, in the sim and on real ZK 3.9 + Kafka 7.5 |
| Plan change with no event | Not possible: there is no event, state is read | Over-bills (+30 GB-h `lost_terminate`), no alarm |
| Change committed late at source | Exact if each hour is posted later than the worst source lateness (30 min). Posted on the hour: +15 GB-h, flagged by the lateness alarm and conservation (both in `late_at_source`) | Over-bills +15 GB-h with hourly posting, gated or not (+48 hybrid) |
| Plan-change latency | Up to an hour (but usage is posted hourly either way) | Seconds onto the stream; usage still posted hourly |
| Extra value | — | A reusable plan-change stream with exactly-once counts for non-idempotent consumers |
| Still needs the conservation check | Yes | Yes |

### Option A — meter from ZK: pros and cons

**Pros**

- **No plan writer change.** It reads the plan znodes and attempt history the plan writer already writes.
- **Fewest moving parts.** One service and a per-region watermark: no relay, no Kafka topics, no second team in the path.
- **Nothing to lose.** It reads state rather than events, so a plan change can't go missing between the plan writer and the meter.
- **Self-healing.** Any hour can be recomputed from plan history. After an outage of any length, the meter catches up from its watermark without a queue to drain.
- **Already built.** The Scala `capacity-meter` runs in this POC and is the design in `ram_hours_metering_v2.md` §4.3.

**Cons**

- **Reads every cluster's plan each hour** in every region, whether or not anything changed.
- **Relies on plan attempt history staying readable** for as long as a catch-up may need to reach back.
- **No plan-change stream.** Other consumers (audit, analytics) get nothing beyond the hourly usage events.
- **Exposed to changes committed late at source.** Posted on the hour, the POC's 12:00 cold-tier removal committed at 13:20 over-bills +15 GB-h (`faults` case `late_at_source`). Two mitigations, both meter-only:
  - **Posting delay.** Post hour H at H + 1h + delay. With a delay above the worst source lateness (30 min here), the hour bills exactly (`late_at_source`, delayed run). The delay must be set from observed source lateness.
  - **Lateness alarm.** On each run, re-meter recently posted hours without posting and alarm on any difference (`check_late_changes`). This only detects: correcting a posted hour still needs a true-up/credit path, since the ledger does not change posted rows.

### Option B — outbox: pros and cons

**Pros**

- **A reusable plan-change stream.** Changes are on Kafka within seconds, with exactly-once counts for consumers that do not deduplicate (audit, analytics, other teams).
- **Push, not scan.** No hourly read of every cluster's plan.
- **Delivery proven exact on real infrastructure.** On ZK 3.9 + Kafka 7.5, delivery was exact under relay crashes at every step, broker outages, a zombie relay and plan writer retries.
- **Billing owns how and when usage is posted** (consumer-meter), downstream of a metering-service-owned stream.
- **A replayable log.** Kafka retention lets a consumer rebuild from an offset.

**Cons**

- **More to build and operate:** a plan writer change, the relay, two topics and the consumer-meter, split across two teams with a new contract (the topic schema) between them.
- **The plan writer must change.** The plan `check`/`set(version)` and the outbox `create` must share one ZK `multi`. This is not verified in today's code; without it, a concurrent write is silently lost.
- **A new silent failure.** A plan change committed without an outbox item over-bills (+30 GB-h) and raises no alarm; only the conservation check catches it.
- **Completeness is subtle.** On real Kafka, the transport watermark ran ahead of the events consumers could see. The gate had to check consumed `plan_seq` against `hw` per cluster instead. A long-lived librdkafka consumer also got stuck after a broker outage and had to be rebuilt. The simulation surfaced neither.
- **Only one posting strategy is safe.** Hourly posting behind the gate was the only configuration that billed exactly on every transport fault. Posting per change double-billed late events, and posting on change under-billed plans that never change.
- **Late-at-source changes still mis-bill** under every posting strategy (+15 GB-h hourly, +48 hybrid).

**Shared by both:** the sections from *Pipeline hops* to *Fault suite as gate* (pipeline hops, conservation close, PLI cardinality, legacy underbill, cutover handoff, fault gate) start at usage-api and are identical whichever option feeds it. The POC runs them on option A's output.

---

## Option A: meter from ZK (happy path)

**Command:** `demo`

The metering service's capacity meter (Scala `capacity-meter/`, driven by `meter.py` via scala-cli) does not watch plan *changes*. Every hour it asks: *how much RAM existed in this hour?*

1. Seed plan history (create → scale → terminate).
2. Emit H0, then `catch_up` through H2 (contiguous watermark).
3. Price with `hosted.ram.*` rates; bill on **arrival**, price at **metered** hour.
4. Synthesize Metricbeat-like actuals; reconcile intent vs fleet.

**Ending:** H0–H2 all `green`. Ledger rows match fleet GB-hours. Mid-hour scale is prorated into one idempotent record per `(cluster, IC, hour)`.

This is option A for replacing legacy measurement; [Option B](#option-b-outbox--kafka--consumer-meter) rehearses the outbox.

---

## Pipeline hops

**Command:** `pipeline` · *This section and the next five are shared by options A and B.*

Usage does not jump from meter to invoice. The POC walks a mini chain:

```text
meter → usage-api → Glue → usage-shaped → priced_costs
```

Each hop stores a **content hash** of `(id, pli, usage_count)`. A clean run keeps the hash identical end-to-end. Corrupt Glue (undercount / mangled PLI) flips status to `hash_mismatch` and fails the chain — a stand-in for staging gates on transform bugs before they reach `priced_costs`.

---

## Conservation close

**Command:** `conservation`

Before an hour (or month) can close, the identity must hold:

```text
fleet ≈ billed + free + unattributed
```

Producer-down and quarantine **block** close. Residual outside tolerance is a `leak`. On the happy path every hour is `closed` with residual ~0.

Finance gets a gate that does not depend on trusting the producer alone.

---

## PLI cardinality

**Command:** `pli`

Open question §8.7: put **region in the rate dimensions**, or bake region into the PLI id?

The experiment materializes both strategies from the same base `hosted.ram.*` configs. Same rate-row count in the sample, but **distinct PLIs explode** when region is in the identifier. Forecast at ~45 regions: hundreds of rate rows either way, but region-as-dimension keeps PLI count = instance configs.

**Recommendation the POC prints:** prefer region as price dimension (avoid SKU explosion).

Under that choice the rate card has one row per `pli` × `level` (about 191 × 4 in production), with `region` as a column. A tiebreaker has no row of its own and is priced at its cluster's master row. The POC's `data/rates.csv` is a smaller sample.

---

## Legacy path underbills

**Command:** `cutover-rehearsal` (first half)

Same truth plans, legacy shape:

1. Plan-writer **work items** (one per plan completion).
2. Legacy sync **delete-on-read** into `legacy_plans`.
3. Billing step closes each hour **once** from whatever state it has *now*.

In the rehearsal we **drop** the hot scale work item (never applied, gone forever — same class of failure as lost ZK items / unread queue entries). Legacy still bills H0 and H1:

| Hour | Gauge GB-hours | Legacy GB-hours | Dual status |
|---|---:|---:|---|
| H0 | 41 | 41 | `match` |
| H1 | 49 | 33 | `legacy_underbill` (−16 from the lost acme hot scale; bravo intact) |
| H2 | 42 | 0 (cutover) | gauge-only |

H0 matches. H1 is the unknown-SKU-shaped underbill: change-only sync + one-shot hour close cannot recover a dropped mid-hour scale.

The README's failure-mode table maps the same shape onto the expired-credential sync failure, the missing price at $0, and the unknown SKU fallback, and names the step that breaks in each.

---

## Cutover handoff

**Command:** `cutover-rehearsal` (second half)

At **H2** (stand-in for a month boundary):

- Legacy **stops** billing.
- Gauge alone bills H2 (arrival-dated).
- Record ids are disjoint across legacy vs gauge ledgers → **no double-bill**.
- No legacy rows for H2 → **no gap** on the new path.

Shadow dual-run (`dual_run_results`) is the staging artifact you keep until every GB-hour / units diff is explained.

---

## Fault suite as gate

**Command:** `faults`

Seven cases, each on a fresh DB (the PLI, conservation and Glue hash checks are unit tests) — the staging quality gate shape:

| Case | Story | Pass condition |
|---|---|---|
| `gap_heal` | Producer skips H1 (credential / outage) | Reconcile flags `producer_down`; watermark stays; `catch_up` re-emits; H1 goes green |
| `unknown_sku` | Unknown SKU fallback: plans with no SKU in metadata (legacy plan; `data.default` with no price; plan pinning a version of an unversioned IC; tiebreaker whose IC has no price). In production the plan writer looks for the SKU in the plan section, then in the instance configuration in ZooKeeper, and writes `unknown` if neither has one | The meter emits instance configuration ids only (no SKU, no `unknown`). Legacy and bad-pin clusters are billed by IC id; the tiebreaker at the master price; `data.default` is quarantined as `missing_rate` (hour `quarantine`), then billed by `reprice_quarantine` once its rate exists (hour `green`, nothing re-metered) |
| `invoice_gate` | Missing price at $0 (`data.default`) still unpriced at invoice time; a second org (`org-other`) fully priced; close deadline H1 + 3 days | Gate is per org and period: `org-paying` is `held` (then `overdue` at the deadline), `org-other` is `ready`. Release before the deadline is refused. After release the held 4 GB-h are carried forward; once priced they bill on the next invoice only, and the two invoices sum to everything billed |
| `level_change` | Org moves gold → platinum at 12:30, so the 12:00 hour is half and half. Production does this with `set_organization_level(org, level, effective_from)`: plans from that time take the new level and a plan spanning it is split in two | The meter emits one record per level for that hour (ids differ by level). Billed units equal legacy and the hand-computed figure (14701), above the all-gold figure (13670). Nothing held, reconcile `green` |
| `legacy_underbill` | Dropped scale work item | Dual-run status `legacy_underbill` |
| `idempotent_reemit` | Same hour twice | Usage row count unchanged |
| `late_at_source` | Cold tier stops at 12:00, change committed 13:20 (backdated). Run twice on fresh DBs: each hour posted on the hour, then 30 min after it closes | On the hour: +15 GB-h over-bill is not silent, reconcile `overbilled` and the lateness alarm flags 12:00 (−15 GB-h now vs posted). Delayed: 12:00 posted at 13:30, after the commit, billed = actuals, reconcile `green`, no alarm |

**Invoice gate rule** (`invoice_gate.py`): an org's invoice for a period cannot be finalized while any of its usage in that period is quarantined. Only that org waits; quarantine elsewhere does not block it. If the rate is still missing at the close deadline, finance may release the invoice: the held usage moves to the next invoice (`invoice_carry_forward`) and bills there once priced, never twice. Unattributed usage (fleet vs billed) is not part of this gate; it has no org and stays a conservation and close-gate signal. Not modelled: marketplace reporting deadlines (AWS/GCP/Azure must receive usage within their window, so held marketplace usage needs its own escalation) and prepaid-credit drawdown (releasing changes when credits are consumed).

`all` runs demo → pipeline → conservation → pli → cutover → faults → outbox-relay and aborts on the first red gate.

---

## Option B: outbox → Kafka → consumer-meter

**Command:** `outbox-relay` (sim) · `pytest -m integration` (real ZooKeeper + Kafka)

Option B: instead of a meter that reads ZooKeeper each hour, the metering service **publishes** every plan change and the billing pipeline consumes it.

The allocation step sits *downstream* of ZK, so "emit from the allocation step" is a dual write. The safe version is a transactional outbox:

```
plan writer ── ZK multi ─┬─ check+set /plans/<cluster> (version)   ← plan change
                         └─ create  /metering_work_items/<cluster>-<seq>   ← outbox item
relay ── Kafka txn ──────┬─ cluster-plans      (full plan snapshot per change)
   (transactional.id     └─ relay-progress     (hw per cluster + watermark = heartbeat)
    fences zombies)      then delete outbox znodes (GC by hw after a crash)
consumer-meter ── read_committed ── hourly gauge → POST usage-api (id = hash(cluster, ic, hour))
```

### Relay: exactly-once into Kafka

| Fault | at-least-once baseline | exactly-once relay |
|---|---|---|
| crash before produce / broker outage | exact | exact; outbox holds the backlog |
| crash before commit | 1 dupe | exact; aborted txn on the log, hidden by read_committed |
| crash after commit, before znode delete | 1 dupe | exact; hw in the same txn → GC, no re-publish |
| zombie relay (GC pause) | 4 dupes | exact; fenced by `transactional.id` epoch |
| plan writer ConnectionLoss + retry | 1 dupe (sequential znode) | exact; deterministic key, `NodeExists` = already committed |
| concurrent plan write | silent lost update (`set -1`) | exact; multi aborts on `BadVersion` — no change, no event |

Same results on real ZK 3.9 + Kafka 7.5 (KRaft) with `docker pause` for the outage. **Billing was correct in every row, both modes** — the hourly id is idempotent at usage-api, so EOS is not what makes the bill right. EOS buys exact counts for non-idempotent consumers (audit, analytics, other teams) and a trustworthy `hw`/watermark for the gate below.

### Consumer-meter: when to post, and what to do with late events

Hourly / hybrid (per-change ids) / on-change posting × naive (re-post same id) / gate (post hour H only when relay watermark ≥ H+1h **and** caught up) / delta (revision ids) / gate+delta. `billed − truth` GB-h (`ok` = exact; `open` = shortfall is only still-open segments that on-change posts at the next change):

| Scenario | hourly naive | hourly gate | hourly delta | hybrid naive | on-change |
|---|---|---|---|---|---|
| broker outage, late event (transport) | −8 (dropped correction) | ok | ok | +16 | open −102 |
| relay dead 3 h | −9 | ok + staleness alarm | +15 | +48 | open |
| consumer crash / usage-api 503 | ok (dupes deduped) | ok | ok | ok | open |
| late **at source** (backdated commit) | +15 | +15 | +15 unfixable | +48 | open |
| lost terminate (no outbox item) | +30 | +30 | +30 | +30 | −126 |

Hourly/gate matches the Scala `capacity-meter` record-for-record on the happy seed (18/18 ids and counts).

---

## Grilling the design against the docs

Each claim the outbox design (and `ram_hours_metering_v2.md`) leans on, and what the POC says.

1. **"Exactly-once delivery makes billing correct."** Partly false. The at-least-once baseline also billed correctly: correctness comes from the deterministic id (§4.3 `id = hash(cluster_id, instance_configuration_id, hour)`). EOS is still worth it — the gate trusts the relay's `hw`/watermark, and only a transactional relay makes that record atomic with the events it describes.
2. **"A late record is billed on arrival" (§5.4 re-emit).** False under first-write-wins with the same id: `late_event` hourly/naive drops the corrected count (−8 GB-h, `ignored_correction`). Either usage-api overwrites by id (then a stale re-emit can also overwrite a correct value), or corrections need revision ids (delta), or the producer must not post an hour until its inputs are complete (gate). The POC's usage-api double supports `first_write_wins | overwrite | reject` — **open question: which one is the real usage-api?**
3. **"Caught up + watermark ⇒ complete."** False on real Kafka, true in the sim. `commit_transaction` returns before the COMMIT markers land on every partition, and librdkafka read_committed reports EOF at the LSO; `relay-progress` showed the new watermark while `cluster-plans` still hid the same txn's events → hourly/gate dropped a correction on `broker_outage`. Fix: the gate only opens once consumed `plan_seq ≥ hw[cluster]` for every cluster in the progress record — completeness is checked on data, not transport. A second real-only failure: after the broker came back, a long-lived librdkafka consumer stayed on `_UNKNOWN_PARTITION` for good (0 GB-h billed, alarm firing); the consumer now rebuilds its client from the committed offset on any broker error. Neither showed up in the sim — the real-infra tests earn their keep.
4. **"The gate handles lateness."** Only transport lateness. A change the source system itself commits late (`late_at_source`, backdated 80 min) over-bills +15 (hourly) / +48 (hybrid) whatever the strategy; delta can add but not subtract. Needs §5.4's true-up/credit path or a posting delay ≥ max source lateness.
5. **"If it's on the stream, the stream is the truth."** A plan change committed without an outbox item (`lost_terminate`) over-bills +30 in every config and raises no alarm. The outbox does not remove §5 reconciliation — conservation / actuals are the only thing that catches it.
6. **"Post on every change for lower latency."** Per-change ids double-bill when an event is late (+16 / +48); on-change defers open segments and posts nothing for a plan that never changes across month close (`long_lived_plan`, −36). Hourly/gate is the only config green on every transport fault.
7. **"The plan writer already writes plan + work item atomically."** Unverified. The safe version needs the plan znode `check`/`set(version)` and the outbox `create` in **one** `multi`; with an unconditional set the baseline silently clobbers a concurrent write (`zk_commit_fails`).
8. **"`hash(cluster, ic, hour)` is a spec."** Under-specified: Python `isoformat()` (`+00:00`) vs Java `Instant.toString` (`Z`) gave different ids for the same hour — every id mismatched Scala until the hour encoding was pinned. The doc should fix the canonical string.

**What the findings add up to:** the outbox + EOS relay is sound for *delivery* (shown on real infra), and hourly/gate consumption is exact for every transport fault. Changes committed late at source still need the conservation check and adjustments, as in option A. A plan change committed without an outbox item is a failure only option B has, and only the conservation check catches it. The side-by-side is in [Two options](#two-options-plan-state--usage-api).

### Aside: where plan state can come from

| Source | Freshness | Completeness | Owner |
|---|---|---|---|
| ZK plan znodes (option A) | read each hour | full state every hour; gaps re-emittable | Metering service |
| Legacy work items (today) | on change, delete-on-read | lossy ([Legacy path underbills](#legacy-path-underbills)) | Metering service → billing pipeline |
| ZK outbox → Kafka (option B) | on change, seconds | exactly-once delivery; source-late/lost still need reconciliation | Metering service relay → any consumer |

---

## What this is not

- Not the production metering service or live usage-api / Glue / ZK.
- Not a replacement for Metricbeat coverage proof or finance control wording.
- Not stop-the-bleeding work on the legacy path itself.

It is a **cutover rehearsal in one repo**: show why the legacy path underbills, show the gauge + pipeline + close gates that replace it, and practice the handoff hour with no gap and no double-bill.

---

## Map to commands

| Section | Command |
|---|---|
| Option A: meter from ZK | `hosted-ram-poc demo` |
| Pipeline hops | `hosted-ram-poc pipeline` |
| Conservation close | `hosted-ram-poc conservation` |
| PLI cardinality | `hosted-ram-poc pli` |
| Legacy path underbills + cutover handoff | `hosted-ram-poc cutover-rehearsal` |
| Fault suite as gate | `hosted-ram-poc faults` |
| Option B: outbox → Kafka → consumer-meter | `hosted-ram-poc outbox-relay`, `pytest -m integration` |
| Full story | `hosted-ram-poc all` |
