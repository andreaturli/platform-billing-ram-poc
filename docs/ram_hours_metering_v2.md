# RAM-hours metering v2: replace the legacy path

**Status:** Proposed  
**Owners:** Billing (Usage), with the metering service for the capacity meter  
**Supersedes (for RAM hours):** The legacy change-sync path (plan-completion work items, delete-on-read sync), which is documented as Phase 6 unfinished  
**Related:** unknown SKU fallback, expired-credential sync failure, missing price at $0 (see §1)  

## Goal

Retire the legacy metering deployment-plans path (`legacy path`) completely and replace it with a metering path whose correctness is a set of **testable guarantees**, each built from a well-known industry pattern rather than bespoke logic.

It runs on the **existing** pipeline (`usage-api` → Kafka / S3 → Glue → `usage-shaped-*` → cost service → billing step), shared with serverless. The legacy path receives only stop-the-bleeding fixes until cutover, then is deleted.

## Companion POC

A local DuckDB + Scala POC exercises the hosted path end-to-end (no production deps).

**Narrative:** [`poc_narrative.md`](poc_narrative.md) — story order from happy path through legacy underbill, cutover, and the fault gate.

```bash
uv sync --extra dev
uv run hosted-ram-poc all           # full narrative arc (needs scala-cli)
uv run hosted-ram-poc demo          # happy path — all hours green
uv run hosted-ram-poc faults        # quality gate: missing hour, bad PLI, unknown SKU shapes, level change
uv run hosted-ram-poc fault-unknown-sku # unknown SKU fallback: raw events › metrics › rate card › contracts › invoice
uv run pytest
```

| POC behaviour | Design section / guarantee |
|---|---|
| Checkpointed hourly gauge samples, deterministic record ids | §4.3 / G1, G2, G5 |
| `hosted.ram.*` rates; missing rate → quarantine | §4.2 / G3 |
| Ledger dated on arrival, priced at metered hour | §4.4 / G4 |
| Manifest dead man's switch + intent vs actuals reconcile | §5 / G6 |

### What replaces the POC in production

The POC’s Scala **`capacity-meter/`** (driven from DuckDB via a thin `meter.py` bridge) is the metering service's capacity meter — not the legacy path. It runs hourly per region with a checkpoint, reads plan state, computes GB-hours, and submits usage-shaped records (file backends locally; mTLS `usage-api` in prod).

| POC | Production |
|---|---|
| `capacity-meter/` (+ `meter.py` bridge) | Same meter in the production monorepo (§4.3) |
| DuckDB `usage_records` | `usage-api` → Glue → ES `usage-shaped-*` |
| `pricing.py` / ledger | cost service + billing step |
| `actuals.py` + `reconcile.py` | Metricbeat actuals + billing reconciler (§5) |

The legacy path's job today (poll admin API work items → write `plans` / `topologies`) goes away. Measurement moves to the metering service; billing keeps delivery, pricing, and the independent check.

Runnable meter (leader latch, catch-up, sampler, usage-api client, watermark):

[`../capacity-meter/`](../capacity-meter/)

---

## 1. Problem analysis: why the legacy path keeps underbilling

These failure modes are a design property, not bad luck.

| Failure mode | Root cause |
|---|---|
| Expired-credential sync failure | API key expired; 401s treated as transient; plans froze for an extended period |
| Missing price at $0 | Price list had `i3en` while platform sent `i3en.2`; mapped to `unknown` (price 0) |
| Unknown SKU fallback | Plan writer sent `sku: "unknown"` for legacy plans; the legacy path had no fallback that priced by instance configuration |

**Unknown SKU fallback in the POC.** Metering ≠ rating. The meter emits facts only (cluster, instance configuration id, role, GB-hours) and never resolves a SKU, so it cannot write `unknown`. Rating prices by instance configuration id: legacy plans and bad pinned versions are billed directly, since neither the plan SKU nor the version is needed; a tiebreaker with no price of its own is billed at its cluster's master price. An instance configuration with no price (e.g. `data.default`) is quarantined as `missing_rate`, flags the hour in reconcile, and is billed by re-pricing once the rate exists, without re-metering. `fault-unknown-sku` walks this as raw usage events › billable metrics › rate card › contracts › itemized invoice; `faults` gates it. Open risk: the production price list is keyed by `instance_config_name`; where a legacy instance configuration id differs from its priced name, rating needs an alias row. Until then it shows up as `missing_rate` plus a reconcile flag, never as $0 (not yet checked against production data).

### Root-cause pattern

1. **Change-only sync with delete-on-read.** The plan writer writes a ZooKeeper work item only when a plan completes. The legacy sync deletes it from ZooKeeper after reading. Nothing can replay or reconcile a lost item.

2. **Late data is lost.** The billing step bills `[now-3h, now-2h)` once and never revisits an hour. Selecting plans by `started` is effectively backdating into an already-closed hour. Any late, dropped, or dead-lettered plan is permanently unbilled unless someone runs the manual `recalculate` API (current month only).

3. **Pricing fails open to $0.** The price list holds over a million products of the form `{level_}{sku}_{region}_{capacity}_{azs}`. Any mismatch falls back to the `unknown` product, priced at 0. Zero-capacity instances are skipped from logging to avoid noise; every other missing product is logged as an error and then priced at 0.

4. **Health is not correctness.** A 401 counts as a transient per-region error in the legacy sync, so the legacy path stayed "healthy" through a prolonged period of authentication failures.

5. **Implicit interface.** `plans` / `topologies` are a contract shared with the billing service but never written down. The missing-SKU monitor read JSON fields that only the earlier accounting path wrote (`topologies.data->>'instance_capacity'` etc.). The legacy path writes `{"metadata": {"sku": ...}}`, so the monitor always reported zero findings.

### Silent drop paths still in today's legacy code

| Path | Effect |
|---|---|
| Item marked processed after `ResourceAlreadyLockedException` (logged as "will be retried") | Lost work item |
| Empty feature-flag value for the migration switch | Every item marked processed without applying |
| Session-level advisory lock on pooled connections | Lock leaks / stuck retries |
| Failed terminations reuse last `history_id`; `UniqueViolationError` swallowed | Terminate never applied; prior plan stays open (overbill risk) |
| `started` = pending-plan submission time (the earlier accounting path used completion time) | Underbill on downscale/terminate; overbill on upscale |

### Why monitors failed

- Inactivity alert threshold raised to 60h for a compliance environment and snoozed as noisy.
- Missing-SKU monitor returned valid SQL with zero rows after the legacy cutover (schema mismatch).
- No legacy-path metric for unknown SKUs until after the failures.


---

## 2. What "bullet-proof" means: guarantees

Each guarantee is a property we can test in CI, verify with fault injection (§5.5), and monitor in production. **The design is accepted only if every one holds.**

| # | Guarantee | How it is achieved | Which past failure it prevents |
|---|---|---|---|
| G1 | **No loss.** Every metered hour reaches `usage-shaped`. | Checkpointed, recomputable producer; at-least-once delivery; durable replayable log | Deleted work items, dropped items, the 401 outage |
| G2 | **No double billing.** | Deterministic idempotency key per deployment, instance configuration, and hour; deduplication at ingest | Duplicate inserts, replay side effects |
| G3 | **No silent $0.** | Unknown PLI or missing rate → quarantine + page; never a $0 fallback | `i3en` vs `i3en.2` SKU mismatch; unknown SKU fallback |
| G4 | **Late is not lost.** | Billed on arrival (`@timestamp`), priced at the metered hour (`usage_timestamp`) | The billing step's one-shot hour |
| G5 | **Self-healing.** | State-based records; any hour recomputable from plan-writer plan history | No replay path in the legacy path |
| G6 | **Failures detected within an hour, by an independent check.** | Hourly manifests (dead man's switch) + independent reconciliation | Months-long undetected failure; broken monitor |
| G7 | **Explicit, versioned contract.** | Schema registry + CI compatibility / contract tests; no shared tables | Implicit `plans` / `topologies` interface |
| G8 | **No expiring secrets.** | mTLS workload identity instead of API keys | Expired-credential sync failure |
| G9 | **Auditable.** | Immutable raw archive in S3; lineage from every ledger line back to its records | Manual forensics |

---

## 3. Industry-standard building blocks

No new technology. Each component is a named, widely used pattern; most are already in our stack:

| Pattern | Role here | Industry analogs |
|---|---|---|
| **Gauge metering by periodic sampling of state** | Hourly "how much RAM existed" samples | Cloud provider instance-hours; OpenMeter / Stripe gauge meters; OpenCost |
| **Checkpointed, recomputable producer** | Per-region watermark of last fully acknowledged hour; catch-up from plan-writer plan history (outbox) | Flink / Kafka Connect high-water marks; transactional outbox |
| **CloudEvents 1.0–aligned envelope** | `id`, `source`, `type`, `time`, `subject` map onto usage-shaped fields; payload schema versioned | CNCF CloudEvents |
| **At-least-once delivery + idempotent consumers** | Kafka (≥35-day retention) + immutable S3 archive; commit after write; deterministic IDs | Standard event-driven billing pipelines |
| **DLQ with replay, never deletion** | Quarantined records keep payload; age SLO; auto-replay when fixed | Payment / telco revenue systems |
| **Control totals + independent reconciliation** | Manifests per hop; capacity conservation ledger vs actuals | Financial batch controls; telco / fintech reconciliation |
| **Workload identity (mTLS)** | Every producer authenticates without calendar-bound secrets | SPIFFE / cloud workload identity |
| **Consumer-driven contract tests** | Metering producer ↔ billing consumer, both CI pipelines | Pact-style contracts |

---

## 4. Target design

**Principle: meter state, not changes.** Every hour, for every deployment, emit "this much RAM existed during this hour". A missing hour shows up as a gap that can be re-emitted safely. Late data is billed when it arrives (priced at the hour it was metered) instead of being lost.

```mermaid
flowchart LR
  subgraph today [Today]
    PlanWriter --> ZKWorkItems[ZK work items]
    ZKWorkItems --> PlanApi[Plan API]
    PlanApi --> LegacySync
    LegacySync --> PlansTables[Postgres plans and topologies]
    PlansTables --> LegacyBilling[Billing one-shot hour]
  end
  subgraph target [Target]
    CapacityMeter[Capacity meter hourly] --> UsageApi[usage-api mTLS]
    UsageApi --> Glue[Glue hosted capacity transform]
    Glue --> UsageShaped[usage-shaped]
    UsageShaped --> PricedCosts[priced-costs billed on arrival]
    PricedCosts --> Billing
    Glue -->|"unknown PLI"| Quarantine[Quarantine plus page]
  end
```

### 4.1 Record contract

The record is a usage-shaped record (no ES mapping change; extras go in `source.metadata`). Schema is registered and versioned; producer and Glue transform run compatibility and contract tests in CI (G7).

| Field | Value |
|---|---|
| Grain | One record per deployment × resource kind × instance configuration × hour |
| `id` | `hash(cluster_id, instance_configuration_id, hour)` — idempotent re-emit via ES `_id` |
| `usage.count` | GB-hours = `instance_size_gb × instance_count × azs × fraction_of_hour`, prorated on mid-hour plan changes using plan **completion** time |
| `usage.pli` | `hosted.ram.{instance_configuration_id}` e.g. `hosted.ram.aws.es.datacold.i3en.2`; the meter never resolves a SKU |
| Price dimensions | Region, provider, support level — **not** part of the PLI string |
| Metadata | `cluster_id`, `plan_attempt_id`, `role`, `instance_configuration_version`, `level`, `is_hidden` |
| Special cases | Tiebreakers, dormant, and hidden deployments are explicit contract cases, not SKU side effects |
| Level changes | `level` is the org's level at the metered hour, not a SKU prefix. If the org changes level mid-hour, the meter emits one record per level for that hour (id includes the level), so each part is priced at its own level. Today's equivalent is an organization-level change that re-prices plans from its effective time and splits the plan that spans it |

CloudEvents alignment: `id` → CloudEvents `id`; `usage_timestamp` → `time`; `source.instance_group_id` / `cluster_id` → `subject`; `usage.type` → `type`.

### 4.2 Pricing: per GB-hour, refuses to bill at $0

**Verified (2026-11-27):** `regional_pricing.csv` already holds one rate per `(region, instance_config_name, level)`. The price loader explodes that into capacity×AZ SKUs with:

```text
price = rate × capacity_gb × zones
```

(rate-card generator, line 162). Prices are linear in capacity and AZ count by construction. Production bundle: **2,571** regional rows, **191** instance configs, **59** regions.

**Target PLI set:** ~`191 × 59 × 4 levels` ≈ **45k** `hosted.ram.*` rate rows worst case — or, preferred, **~191 × 4** base rates with region as a price dimension (order of hundreds), generated from the same CSV. Either way this retires the million-product capacity-encoded SKU set.

Generation sketch (emit one rate row per regional pricing cell; billing multiplies by `usage.count` GB-hours):

```python
# Pseudocode — to land in the pricing repository
for row in regional_pricing.csv:
    for level in ("standard", "gold", "platinum", "enterprise"):
        yield Product(
            identifier=f"hosted.ram.{row.instance_config_name}",
            # region + level are price dimensions, not part of identifier
            region=row.region,
            level=level,
            unit="gb_hour",
            price_centicents=row[level],  # already per GB-hour per AZ
        )
```

Rules:

- Unknown PLI or missing rate → **quarantine + page**. Never write price 0 for billable capacity (G3).
- Once the rate is fixed and records are released, they are billed in the hour they are released, priced at their metered hour (no-backdating principle).
- CI check: every instance configuration in every deployment template has a rate in every region and level (covers price-list reconciliation).

### 4.3 Producer: capacity meter

- **Owner:** the metering service (measurement).
- **Schedule:** hourly per region under a leader lock.
- **Input:** `/clusters/*/plans/current` plus attempt history (the plan writer already writes these atomically with plan completion).
- **Output:** NDJSON capacity records to `usage-api` over mTLS (Kafka + S3 failover).
- **Checkpoint (G1, G5):** persist per-region watermark = last hour fully acknowledged by usage-api (manifest included). Each run emits every hour from `watermark+1` through the last complete hour, then advances. After an outage of any length, catch-up is automatic — no human, no queue, no deletion. Idempotent IDs make re-send safe.
- **Retries:** bounded exponential backoff. Non-transient errors (401/403, schema rejection) → unhealthy + page. Watermark lag > 2 hours → page.
- **Backfill:** `re-emit(region, hour_range)` reuses the same path (also used by reconciliation corrections).
- **Credentials (G8):** mTLS workload identity only — no API keys.
- **POC / sketch:** [`../capacity-meter/`](../capacity-meter/) (Scala; Python `meter.py` is only the DuckDB bridge).

### 4.4 Billing: dated on arrival, priced at the metered hour

Follows the **no backdating** principle. Hosted RAM uses the same model serverless already uses:

| Timestamp | Role |
|---|---|
| `@timestamp` | When the record was **indexed** → decides **billing hour and month** |
| `usage_timestamp` | When it was **metered** → decides **price** and usage charts |
| `creation_timestamp` | When the meter produced the record → audit / lateness only |

Why this fixes "late data is lost" without restating past hours: today the billing step selects plans by `started` (backdating into a closed hour). Selecting by arrival time puts late records into the current window; the ledger stays forward-only. Reports never change after the fact.

Consequences to manage:

- Cross-period shifts (metered 31st, arrives 1st) are billed in the new month — accepted by the principle. Keep lateness small; alert on `@timestamp − end(metered hour)` per region/producer.
- `@timestamp` must be assigned by the pipeline at indexing time, never by the producer. Producer timestamps >60 minutes in the future are rejected (Glue already does this).
- `recalculate` remains the exception tool for incidents, with existing guards against changing externally reported data.

Other changes:

- The priced-costs step reads hosted RAM from `usage-shaped` alongside serverless and hosted add-ons.
- After cutover, retire the hard-coded per-org capacity price map in the legacy billing module.
- The reconciler (§5) compares by **metered** hour (`usage_timestamp`) because it measures accuracy, not billing periods.

### 4.5 Serverless alignment

Serverless is already state-based (VCU metrics → usage-api → Glue → usage-shaped). Align the contract:

- Unknown PLIs quarantined, never priced at 0.
- Manifests and control totals from VCU producers.
- Same conservation ledger using serverless cost-exporter actuals (node capacity = project pods + platform pods + idle; billed VCU GiB-hours vs pod memory GiB-hours).
- Shared dashboards.

Serverless **billing semantics do not change** (already arrival-dated, metered-hour priced).

**Result: one path for both offerings** — hourly capacity sample → usage-api → usage-shaped → priced-costs.

---

## 5. Independent reconciliation: the bill has to prove itself every hour

**Do not treat this as an optional alert on top of billing.** Today we often add a monitor after the fact: if something looks wrong, someone gets paged, then a human investigates and maybe fixes the bill. That is too late and too easy to ignore (as the missing-SKU monitor showed).

In this design, checking the bill is a required part of metering, not an afterthought. Every hour the system:

1. takes the bill as a claim ("org X used Y GB-hours worth Z units");
2. compares it to what is actually running on the machines (the evidence);
3. explains every difference;
4. fixes the bill when it is wrong (re-emit or true-up), instead of only alerting.

### What "runs beside" means

Reconciliation is **not** a step in the billing path. Billing never waits for it. If it breaks, billing keeps working. It only affects billing in three deliberate ways:

1. sends correction records back into `usage-shaped`;
2. can block a region's month-end close;
3. pages someone.

### What "shares nothing" means

If the bill and the check depend on the same thing, one failure breaks both — and the check reports "all fine" while money leaks. The missing-SKU monitor read the same Postgres tables the legacy path wrote; when the legacy path changed its JSON shape, both broke together.

| | Billing path (intent) | Independent reconciliation (actual) |
|---|---|---|
| Source of truth | Deployment plans (plan-writer state) | What hosts / Kubernetes nodes are running |
| Code and owner | Capacity meter, Glue, priced-costs | Actuals pipeline + separate reconciler |
| Transport | usage-api | Telemetry (OpenTelemetry / Metricbeat) |
| Credentials | usage-api mTLS | Telemetry identity |
| Lookups | PLI and rate card | **None** — raw GB-hours only |

**Only shared fields: `cluster_id` and the hour.** Every extra shared field (SKU, PLI, product ID, plan ID) is a common point of failure.

**Worked example (missing-intent failure):** intent records stop; hosts keep reporting containers. Within an hour the reconciler sees running GB-hours with no matching billed GB-hours and pages — instead of two months of silence.

```mermaid
flowchart LR
  subgraph intent [Intent meter: what we bill]
    CapacityMeter2[Capacity meter] --> Manifest[Hourly manifest per region]
    CapacityMeter2 --> UsageShapedB[usage-shaped and ledger]
  end
  subgraph actual [Actual meter: what runs, pushed]
    Metricbeat[Host Metricbeat docker.memory]
    CostExporter[Serverless cost exporter OTel push]
  end
  Manifest --> Reconciler[Hourly reconciler]
  UsageShapedB --> Reconciler
  Metricbeat --> Reconciler
  CostExporter --> Reconciler
  Reconciler --> Ledger[Capacity conservation ledger]
  Reconciler -->|"gap with evidence"| Corrections[Re-emit or true-up records]
  Corrections --> UsageShapedB
  Reconciler --> CloseGate[Month-end close gate]
  Reconciler --> Heartbeat[Result plus coverage heartbeat]
```

### 5.1 Two independent meters, both push-based (no CTS, no polling)

- **Intent meter:** capacity meter (§4.3).
- **Actual meter, hosted (verified 2026-11-27):** **Reuse existing host Metricbeat.** Host Metricbeat already emits Docker memory metrics with both:
  - identity: the allocator's cluster-id label, mapped to a **`cluster.id`** field (plus instance, kind, and zone labels);
  - capacity: **`docker.memory.limit`** (plus usage/rss);
  - index pattern: a dedicated Metricbeat index pattern.
  - Evidence: the existing Metricbeat index template; consumers already join `cluster.id` + `docker.memory.limit`.
  - **No new host inventory push and no polling required** for the identity + memory-limit signal.
  - Open detail: confirm seconds-alive / hour rollup and coverage of all instance kinds; fall back to a thin host push only if Metricbeat coverage has gaps.
- **Actual meter, serverless:** the serverless cost exporter already pushes per-pod memory request/usage and node capacity every 60s over OTel, including an unpriced-node count (same failure mode as unknown SKU).
- **Independence rule:** no single fault may break both the bill and the check.

### 5.2 Capacity conservation ledger (double-entry for GB-hours)

For every region and hour, every GB-hour of host capacity must land in exactly one named, owned bucket:

```text
fleet capacity = customer instances + internal organizations + platform overhead + idle
customer instances = billed at a rate
                   + explicitly free (trial, free tier, internal orgs)
                   + plan-transition overlap
                   + unattributed
```

Invariants:

- **Unattributed** must stay near 0.
- Every billed GB-hour priced at 0 must fall in an **explicitly free** bucket.

| Failure mode | What the ledger shows within the first hour |
|---|---|
| Expired-credential sync failure | Running capacity, no intent → unattributed grows |
| `i3en` vs `i3en.2` SKU mismatch | Intent present, rate 0, not free → zero-value violation |
| Unknown SKU fallback | Same zero-value violation |

Overbilling shows symmetrically (billed GB-hours > actual GB-hours).

### 5.3 Four layers of checks (coarse → fine)

1. **Control totals at every hop.** Producer ends each region-hour with a manifest: record count, total GB-hours, content hash. usage-api, Glue, pricing, and the ledger each recompute; mismatch = hop lost data. Missing manifest = producer down (dead man's switch: expired credential caught within an hour, not two months).
2. **Value check.** Per region × instance configuration: units / GB-hours within rate-card band. Zero-rated GB-hour not explicitly free = violation.
3. **Per-deployment intent vs actual.** Classify known differences (plan-transition overlap, startup, hidden-but-running). Unexplained residual ≈ 0.
4. **Business backstop.** Hourly per region: billed units per allocated GB-hour; billed GB-hours as share of fleet; step-change detection; per paying org, any running deployment implies non-zero RAM units that hour.

### 5.4 Close the loop: correct the bill, not just alert

- **Preferred:** ask the metering service to `re-emit(deployment, hour)`. Idempotent record arrives late → billed on arrival, priced at original metered hour (forward-only correction preferred by the Backdating principle).
- **Fallback:** true-up record with `cause=reconciliation` and link to evidence (actuals + ledger row).
- **Policy (Finance sets thresholds):**
  - Overbilling credits: automatic.
  - Underbilling charges: automatic below per-org bound; human approval above.
- **Month-end close gate:** a region's month cannot close (invoices, marketplace submissions, ledger export) until every hour is reconciled green, or waived with a ticket. Keeps corrections in the same month as usage.
- **Phase 2 (Finance approval):** if a running deployment has no intent after N hours, generate the record from actuals at last-known instance-configuration rate — a second source to bill from, instead of $0.

### 5.5 Verify the verifier

- **Heartbeat with coverage:** every run publishes deployments examined, GB-hours examined, fleet share. Missing result or coverage drop pages. "Zero findings" is only valid next to its coverage.
- **Canaries in every region, including the compliance environment:** known expected bill; one deliberately unpriced instance configuration that **must** raise a violation every hour (O5). If it stops firing, the checker is broken.
- **Fault injection on every staging release (quality gate):** drop a record, corrupt a PLI, stop the producer, revoke a credential. Each check must fire within its SLO.

### 5.6 SLOs (proposed — Finance to agree)

| SLO | Target |
|---|---|
| Detection | Leakage > 0.1% of a region-hour's value detected within **3 hours** |
| Correction | Within **24 hours**, and always before month close |
| Leakage budget | Unattributed GB-hours < **0.05%** per region per month |

One expired-credential failure went undetected for more than 2 months.

### 5.7 Ownership and placement

- Hourly batch job owned by Billing (Usage). Does **not** reuse priced-costs SQL or producer code.
- Reads only data already landed: manifests, usage-shaped, ledger, actuals telemetry. Polls no source system.
- Implementation candidates: DuckDB over S3 or ES|QL — choose during implementation spike.
- Documented as completeness and accuracy controls, replacing threshold / anomaly alerts that cannot catch gradual issues.
- Producer health is separate: non-transient 4xx → unhealthy.

---

## 6. Stabilize the legacy path until cutover

Minimal, time-boxed. No refactors, features, or new legacy infrastructure. The legacy path is deleted at cutover. Broader protection comes from the reconciler running against today's tables (migration step 2).

| # | Fix | Issue |
|---|---|---|
| A1 | Fix silent drops: mark processed only after success; remove feature-flag migration gates; `pg_advisory_xact_lock` only; distinct `history_id` for failed terminations | Draft — track when ready |
| A2 | Stop $0 fallback: resolve by instance config + region + level; never write `unknown` for capacity > 0; page only when instance config itself is unknown | Draft — track when ready |
| A3 | Honest health: 401/403 from the admin API → unhealthy + page | Draft — track when ready (complements the observability work) |
| A4 | Value check on today's tables: hourly sum of open-plan GB-hours on `unknown` / unpriced products (excl. free orgs); page if > 0 | Draft — track when ready |
| A5 | Dead man's switch: page when no work item applied in a region for N hours, scaled to that region's normal plan-change rate (replace snoozable 60h threshold) | Draft — track when ready |

---

## 7. Migration

Build reconciliation **first**. The actual meter, conservation ledger, and value check do not depend on where intent comes from — they protect today's legacy path and later verify the new path.

1. Agree the contract, PLI model, and actuals rollup format with the metering service and Pricing; record the decision in an ADR.
2. Ship the reconciler against **today's** `plans` / `topologies` using Metricbeat actuals. Quantify current legacy leakage — that number is the business case for cutover.
3. Load `hosted.ram.*` rates. The metering service ships the capacity meter in **shadow mode** (separate non-billed index). Before production: pass fault-injection suite (§5.5) as proof of G1–G9 (kill mid-hour, block usage-api for a day, replay Kafka, corrupt PLI, revoke credential).
4. Point reconciler at both intent sources; daily per-deployment comparison in GB-hours and units; explain every difference.
5. Cut over per region at month boundaries, gated on reconciler green: QA → staging → small commercial region → all commercial → the compliance environment last. At the boundary hour, old path stops and new path starts by `@timestamp` so no hour is billed twice or skipped.
6. Decommission:
   - the legacy tables and `metering_work_items`;
   - plan-writer work-item emission;
   - writes to `plans` / `topologies` (keep read-only for historical months);
   - the million-product capacity-encoded SKU set.

---

## 7.1 Next steps (beyond the Scala capacity meter)

The capacity meter only replaces **measurement** (plan state → usage-api). The legacy path today also feeds Postgres `plans`/`topologies` → the legacy billing step. Everything below is still required to retire that path.

**Local DuckDB POC** (`hosted-ram-poc/`, `uv run hosted-ram-poc all`) rehearses the cutover shape without cloud/Glue. Items marked **POC** have a local command; production landing remains unchecked.

### Metering service

- [ ] Land capacity meter in the production monorepo (`capacity-meter/`): live plan API, leader election, Pekko HTTP client, Typesafe config namespace `capacity-meter`.
- [ ] Per-region deploy with mTLS to usage-api and ZK watermarks under `/services/capacity-meter/...`.
- [ ] Shadow mode (non-billed index) + fault-injection suite as a staging gate. **POC:** `faults`, `cutover-rehearsal`
- [ ] Stop plan-writer ZK metering work-item emission at cutover.

### Billing / pipeline

- [ ] Glue transform for `hosted.ram` → billable usage-shaped (`usage.count`, `usage.pli`; quarantine unknown PLI, never $0). **POC:** `pipeline`
- [ ] Manifest / control totals at hops (dead man's switch when a region-hour has no manifest). **POC:** hop content hashes in `pipeline`
- [ ] priced-costs reads hosted RAM from usage-shaped (arrival-dated, metered-hour priced) alongside serverless. **POC:** `pipeline` → `priced_costs`
- [ ] Retire legacy capacity billing: hard-coded per-org capacity prices and capacity SKUs in the legacy billing module; stop the billing step selecting by plan `started`. **POC:** `legacy_metering` vs gauge underbill

### Pricing

- [ ] Load `hosted.ram.{instance_config_name}` rates (region + level as price dimensions). **POC:** `data/rates.csv` + `pli`
- [ ] Retire capacity×AZ-encoded SKU explosion.
- [ ] Map UI / invoice / marketplace display names to the new PLIs.

### Reconciliation (before cutover)

- [ ] Confirm Metricbeat actuals (`cluster.id` + `docker.memory.limit`) cover billable instance kinds; hour rollup.
- [ ] Ship independent billing reconciler (intent vs actuals, unattributed bucket) — not shared with producer code. **POC:** `reconcile` + `conservation`
- [ ] Run reconciler on **today's legacy** tables first; quantify leakage. **POC:** legacy simulator underbill
- [ ] Dual-run reconciler against legacy + shadow meter; explain every GB-hour / units diff. **POC:** `dual_run` / `cutover-rehearsal`

### Cutover / decommission

- [ ] Month-boundary, reconciler-green cutover: QA → staging → small commercial → all commercial → compliance environment. **POC:** `cutover-rehearsal` (H2 handoff, no id overlap)
- [ ] Delete legacy tables + `metering_work_items`; stop writes to `plans`/`topologies` (historical read-only).
- [ ] Update completeness and accuracy controls to name manifests + reconciler.

### Until cutover

- [ ] Stabilize the legacy path only (§6) — no new legacy features.

**Order:** contract/ADR → reconciler on legacy → rates + shadow meter → dual compare → region cutover → delete legacy.

---

## 8. Open questions

1. **Billing semantics:** completion vs submission time, tiebreakers, interrupted plans, prorating — agree with Finance before shadow comparison.
2. **UI / invoice / marketplace line items** today derive from SKU identifiers; map to `hosted.ram.*` display names.
3. **Historical gaps:** re-emit via new path vs existing `recalculate`.
4. **Metricbeat coverage:** confirm `docker.memory.limit` + `cluster.id` covers all billable instance kinds and supports hour rollup; if gaps, specify a thin host push owned by the metering service.
5. **Where usage-shaped `@timestamp` is set today** — confirm pipeline-assigned at indexing time.
6. **Finance policy:** tolerances per ledger bucket, automatic-charge threshold, close-gate waivers, Phase 2 bill-from-actuals approval.
7. **PLI cardinality:** region as price dimension (hundreds of rates) vs region-in-identifier (~45k rates) — Pricing prefers which?
8. **Backdated level changes:** `effective_from` can be in the past. Re-pricing closed hours needs the same correction path as other late changes (`recalculate` today, `rev` records in the new design). Confirm with Finance which side wins when an invoice is already issued.

---

## 9. Acceptance

The design is done when:

- [ ] G1–G9 each have a named test and a production signal.
- [ ] Fault-injection suite is a staging quality gate.
- [ ] Reconciler runs green against the production legacy tables for ≥1 full month with measured leakage below the budget, or with every violation ticketed.
- [ ] At least one commercial region cut over with reconciler green through month close.
- [ ] Legacy tables deleted from those environments; work-item emission disabled.
- [ ] Completeness and accuracy control documentation updated to name manifests + reconciler.

## References

- Companion POC: this repository (`src/`, `capacity-meter/`, `tests/`)
- Pricing linearity: rate-card generator (`rate × capacity_gb × zones`)
- Host Metricbeat docker memory metrics (`cluster.id` + `docker.memory.limit`)
