# Hosted RAM-hours metering POC

Proposal + local DuckDB POC to **replace the legacy metering path** with gauge-sampled hosted RAM-hours metering.

| | Path |
|---|---|
| Design doc | [`docs/ram_hours_metering_v2.md`](docs/ram_hours_metering_v2.md) |
| POC narrative | [`docs/poc_narrative.md`](docs/poc_narrative.md) |
| Capacity meter (Scala) | [`capacity-meter/`](capacity-meter/) |
| Rates (real Hosted SKUs) | [`data/rates.csv`](data/rates.csv) — from [pricing table](https://cloud.elastic.co/deployment-pricing-table?productType=stack_hosted) |

Does not talk to production. Requires **`scala-cli`** on PATH (`brew install --cask scala-cli`).

Story order (happy path → pipeline → close → PLI → legacy underbill → cutover → fault gate): [`docs/poc_narrative.md`](docs/poc_narrative.md).

## What it shows

| Step | What runs |
|---|---|
| 1. Seed | Two deployments under one org; each multi-SKU; acme hot scales / cold terminates; bravo steady |
| 2. Meter | Scala `capacity-meter` (via scala-cli) emits one record per deployment × IC × hour: instance configuration id, role, GB-hours. No SKU: metering ≠ rating |
| 3. Price | Join rates by instance configuration id; a tiebreaker with no price uses its cluster's master price; no rate → quarantine `missing_rate` (not $0), re-priced by `reprice_quarantine` once the rate exists |
| 4. Bill | Ledger by **arrival** hour; price from **metered** hour |
| 5. Actuals | Synthetic Metricbeat-like inventory (`cluster_id` + memory limit) |
| 6. Reconcile | Intent vs actual; unattributed bucket; catch_up re-emit |

### Ambitious cutover rehearsal (all local)

| Command | What it rehearses |
|---|---|
| `pipeline` | Mini Glue hops: meter → usage-api → Glue → usage-shaped → cost service; content-hash gate |
| `conservation` | Close-gate identity: fleet = billed + free + unattributed |
| `pli` | Region-as-dimension vs region-in-id cardinality (open Q §8.7) |
| `cutover-rehearsal` | Legacy-path delete-on-read underbill + shadow dual-run + H2 handoff |
| `faults` | Quality gate, 7 cases: gap heal, unknown SKU fallback, per-org invoice gate, org level change, legacy underbill, idempotent re-emit, late-at-source (alarm vs posting delay) |
| `outbox-relay` | Plan-change outbox: ZK multi → exactly-once Kafka relay → billing consumer-meter → usage-api double; relay-fault and billing matrices + Scala parity |
| `all` | Runs the full suite in order; exits non-zero on first failure |

## Run

```bash
uv sync --extra dev
uv run hosted-ram-poc demo               # happy path (Scala meter): one hour, end to end
uv run hosted-ram-poc fault-unknown-sku  # unknown SKU fallback: raw usage events › billable metrics › rate card › customer contracts › itemized invoice
uv run hosted-ram-poc pipeline           # mini Glue hops: meter → usage-api → Glue → usage-shaped → cost service
uv run hosted-ram-poc conservation       # close-gate check: fleet = billed + free + unattributed
uv run hosted-ram-poc pli                # region as a dimension vs region in the id (cardinality)
uv run hosted-ram-poc cutover-rehearsal  # legacy-path underbill, shadow dual-run, H2 handoff
uv run hosted-ram-poc faults             # quality gate: every fault check (missing hour, unknown SKU shapes, invoice gate, org level change, late-at-source, …)
uv run hosted-ram-poc outbox-relay       # plan-change outbox: exactly-once relay into billing
uv run hosted-ram-poc all                # full suite in order; stops at the first failure
uv run pytest                            # unit tests
uv sync --extra integration && uv run pytest -m integration  # real ZooKeeper/Kafka (Docker)
```

`scala-cli` installed by Homebrew lives in `/opt/homebrew/bin`; put it on `PATH`, or the Scala-parity test is skipped.

Reading `outbox-relay` output: the relay table's `EO` column is `yes` when a read_committed consumer saw every plan change exactly once. Billing-table cells are `billed − truth` GB-h: `ok` = exact, a signed number = billed wrong by that much, `open-N` = shortfall is only still-open segments (on-change posts them at the next change), `+alarm` = staleness alarm raised.

### `fault-unknown-sku`: unknown SKU fallback without the $0 bills

Replays the unknown SKU fallback (legacy plans mapped to a $0 `unknown` product) and shows that its four causes cannot cause $0 bills when metering and pricing are kept apart. Each step header prints the billing stages with the current one in brackets, and ends with a `Look for:` line:

```text
━━ Step 2/5 · Billable metrics ━━
  Raw usage events › [Billable metrics] › Rate card › Customer contracts › Itemized invoice
```

Step 1 replaces the legacy path as the record of what ran. The product mapping the legacy path got wrong moves to Step 3, the rate card.

The four clusters, one per cause in the root-cause analysis:

| Cluster | Cause |
|---|---|
| `cluster-legacy` | Legacy plan, no SKU on the plan |
| `cluster-default` | Runs on `data.default`, which has no price |
| `cluster-versioned` | Pins v2 of an instance configuration that has no versions |
| `cluster-tiebreaker` | Tiebreaker on an instance configuration with no price |

The output, heading by heading:

| Heading in the output | Tables it prints | Look for |
|---|---|---|
| `Setup · What ran in H0` | `The four clusters`, `Actuals (all clusters, H0)` | `plan_sku` is `(none)` for the four causes; 68 GB-hours ran |
| `Step 1/5 · Raw usage events` | manifest, `Usage events for the four clusters · H0 10:00–11:00 UTC` | One event per section, keyed by instance configuration id; no SKU, no `unknown` |
| `Step 2/5 · Billable metrics` | `Metric hosted_ram_gb_hours (four clusters) · H0 10:00–11:00 UTC` | `Metered 68.00 GB-hours vs 68.00 running → complete`, before any price |
| `Step 3/5 · Rate card` | `Rate card rows for the four clusters' instance configurations` | `aws.es.master.legacy` → `(none → master price)`; `data.default` → `(none)` |
| `Step 4/5 · Customer contracts` | `Contracts` | `org-paying` pays `gold`, so step 5 uses gold prices |
| `Step 5/5 · Itemized invoice` | `Invoice org-paying · H0 10:00 UTC` | `data.default` is `held: no price` (not $0); `status=quarantine … unattributed=4.00`; `Invoice gate … status=held`, invoice blocked |
| `Fix · Add the missing rate card row, then re-invoice` | the invoice again | `data.default` billed at 300; `status=green … unattributed=0.00`; `Invoice gate … status=ready`, invoice can be sent; usage events and manifest unchanged |

It ends with 11 ✔ checks and `OK`, or `FAILED` with a non-zero exit code.

**Today.** One path records what ran and picks the product at the same time. A missing SKU becomes `unknown` at $0, and the monitor reads the same tables as billing, so it breaks with them. Three past failures came from steps that cannot replay or correct themselves:

| Failure mode | Pipeline step that broke | Why it does not recover on its own |
|---|---|---|
| Expired-credential sync failure | Legacy sync: an expired API key (401) is treated as a small, temporary error | The sync read each plan change and then deleted it. The API key had expired, so the reads failed. The failed changes were deleted anyway, so no one can ask for them again. The health checks still passed, because the 401 errors were treated as temporary. Nothing raised an alarm for a long period. |
| Missing price at $0 | Pricing: the `i3en.2` product is not in the price list, so it gets `unknown` | The price was missing, so the system used a $0 product. The bill looked normal. No error was raised, so nothing retried. |
| Legacy plan without SKU | The plan writer copies the SKU from plan metadata. Legacy plans have no SKU there, so it saves `sku: "unknown"`. Billing never looks at an hour again after it is billed | The wrong product was saved for old plans. Each hour was billed once and never checked again. The only fix is the manual `recalculate` API, and it only covers the current month. The monitor that should have found the problem looks for fields that only the old system wrote, so it found nothing. |

Each step either drops the data it was given, or turns a missing price into a valid $0 line, and nothing downstream checks for that. In the POC, metering and rating are separated, and every hour that cannot be priced is held rather than billed at $0.

```mermaid
flowchart LR
    plans[("ZooKeeper plans")] --> ctor["Plan writer<br/>looks up the SKU in ZooKeeper<br/>or writes 'unknown'"]
    ctor --> legacy["Legacy sync<br/>syncs plans + SKU"]
    legacy --> pg[("Billing Postgres<br/>plans / topologies")]
    pg --> mon["Billing step<br/>slices plans by time,<br/>looks up SKU in ~1M products"]
    mon -->|"unknown SKU → $0"| inv["Costs / invoice"]
    pg -. "same tables" .-> monitor["Unknown-SKU monitor"]
    classDef bad fill:#fde2e1,stroke:#c0392b,color:#1a1a1a
    class ctor,mon,monitor bad
```

**Proposed.** Each stage has one job. The meter records facts, the rate card owns products and prices, usage with no price is held rather than billed at $0, and reconcile checks every hour against host actuals. Reconcile shares only `cluster_id` and the hour with billing. Green boxes are new.

```mermaid
flowchart LR
    plans[("ZooKeeper plans")] --> meter["1 · Capacity meter<br/>(option A; outbox = option B)<br/>facts only, no SKU"]
    meter -->|"hourly events + manifest"| api["usage-api"]
    api --> glue["Glue<br/>dedupe + validate"]
    glue --> metric["2 · Billable metric<br/>GB-hours per org × IC × hour"]
    rate[("3 · Rate card<br/>price per IC id × region × level")] --> price["Pricing"]
    contract[("4 · Contract<br/>level, commits, credits")] --> price
    metric --> price
    price -->|"priced"| inv["5 · Itemized invoice"]
    price -->|"no price"| q["Held: quarantine<br/>never $0"]
    q -. "rate card fixed → re-price" .-> price
    alloc[("Host actuals")] --> rec{"Reconcile<br/>per hour"}
    metric --> rec
    inv --> rec
    q --> rec
    classDef new fill:#e3f4e1,stroke:#2e7d32,color:#1a1a1a
    class meter,metric,rate,q,rec new
```

Each step also prints what happens in production today, what the demo proposes, and what it mocks to run on a laptop:

| Step | Today | Proposed | Mocked |
|---|---|---|---|
| Setup | Plans in ZooKeeper, written by the plan writer; nothing independent reports the RAM that ran | Host actuals as ground truth, shared with billing only by `cluster_id` and hour | Plans are DuckDB rows; actuals are synthesized from the same plans |
| 1. Raw usage events | Plan writer writes metering work items with `metadata.sku` (`unknown` if missing); the legacy sync copies them into billing Postgres | Capacity meter emits hourly usage events to usage-api: facts only, no SKU, plus manifest and watermark. Replaces the legacy sync | Real Scala meter; plans from a JSONL file instead of ZooKeeper, events to files instead of usage-api |
| 2. Billable metrics | Hosted capacity is never a usage metric; the billing step prices plan time slices. Glue only dedupes and validates; sums happen at query time | GB-hours per org × instance configuration × hour, computed once and checked against actuals before pricing | SQL `SUM` over usage events in DuckDB stands in for Glue + the metric layer |
| 3. Rate card | ~1M capacity-encoded SKUs; any mismatch maps to `unknown` at $0 | One price per instance configuration id × region × level (~191 × 4); tiebreaker priced as master | `data/rates.csv`, real Hosted prices from the public pricing table |
| 4. Customer contracts | Level plus commits, credits and discounts | No change: contracts read the rate card, never the meter | Only the level, read from the plans |
| 5. Itemized invoice | The billing step prices plan slices by SKU; `unknown` bills $0 with no alarm (months, for the unknown SKU case) | No price → held in quarantine, never $0; reconcile flags the hour at once | DuckDB ledger stands in for the cost service and the invoice; amounts in units |
| Fix | Fix the plan writer, force no-op plan resyncs, script the underbilling estimate for finance | Add the rate card row and re-price held usage; nothing is re-metered | A row inserted into `rates`; 300 is illustrative |

#### Rate card example

One row per instance configuration id, region and level, priced in centicents. The POC's `data/rates.csv` has 27 ids × 4 levels in `us-east-1`; production has about 191 ids × 4 levels. Rows below are copied from `data/rates.csv`:

| pli | region | level | price_centicents |
|---|---|---|---|
| `hosted.ram.aws.es.master.c5d` | us-east-1 | standard | 467 |
| `hosted.ram.aws.es.master.c5d` | us-east-1 | gold | 511 |
| `hosted.ram.aws.es.master.c5d` | us-east-1 | platinum | 582 |
| `hosted.ram.aws.es.master.c5d` | us-east-1 | enterprise | 747 |
| `hosted.ram.aws.es.datacold.i3en.2` | us-east-1 | gold | 357 |

Same product, today vs proposed:

| | Today: capacity-encoded SKU | Proposed: rate card row |
|---|---|---|
| Key | `{level}{sku}_{region}_{capacity}_{azs}`, one of ~1M | One row per `pli` × `level`: about 191 `pli` ids × 4 levels (standard, gold, platinum, enterprise), with `region` as a column on each row |
| Lookup for a master `c5d` at gold | A matching SKU string for each capacity and AZ count | `hosted.ram.aws.es.master.c5d`, us-east-1, gold → 511 |
| No match | `unknown` product, priced at $0, no alarm | Held in quarantine, never $0 |
| Org moves gold → platinum mid-month | The level is baked into each topology's SKU when the plan syncs. Production re-writes it from the change time and splits the plan there | `level` is a column on each usage record. An hour that holds both levels gets one record per level, priced at its own level |

A tiebreaker has no row of its own. It is priced with its cluster's master row, so `aws.es.master.legacy` uses the master price. A `pli` with no row gets no price, and its usage is held rather than billed at $0.

### Real ZooKeeper + Kafka (outbox experiment)

The same `PlanWriter` / `Relay` / `ConsumerMeter` code runs against Docker ZooKeeper 3.9 and Kafka 7.5 (KRaft) via testcontainers (`outbox_real.py`: kazoo + confluent-kafka). Needs Docker.

```bash
uv sync --extra dev --extra integration
uv run pytest -m integration      # ~3–4 min: 8 relay faults, ALO baseline, 3 billing runs incl. docker-pause outage
```

Integration tests are excluded from the default `pytest` run.

State lives in `.poc/` (gitignored). Reset with `rm -rf .poc`.

## Design mapping

| POC module | Design section |
|---|---|
| `capacity-meter/` (+ `meter.py` bridge) | §4.3 checkpointed capacity meter (G1, G5) |
| `pricing.py` | §4.2 hosted.ram.* rates, no silent $0 (G3) |
| usage → `ledger` in DuckDB | §4.4 bill on arrival, price at metered hour (G4) |
| `actuals.py` + `reconcile.py` | §5 actuals reconciliation (G6) |
| `legacy_metering.py` + `dual_run.py` | §7.1 dual-run vs the legacy path; legacy underbill |
| `pipeline.py` | §7.1 Glue / usage-shaped / cost service + manifest hashes |
| `conservation.py` | §5 / finance close-gate |
| `pli_experiment.py` | §8.7 PLI cardinality |
| `cutover.py` | §7 month-boundary cutover |
| `faults.py` | §9 fault-injection staging gate |
| `outbox.py` + `outbox_real.py` + `usage_api.py` | Alternative plan-state source: ZK outbox → Kafka (EOS) → consumer-meter → usage-api (narrative option B) |

## Capacity meter

The gauge lives in **[`capacity-meter/`](capacity-meter/)** (Scala). `meter.py` only exports plans, runs `scala-cli`, and imports usage + manifests into DuckDB.

| Scala | Role |
|---|---|
| `PlanCapacitySampler` | Plan timeline → GB-hours |
| `CapacityMeterService` | Catch-up / emitHour / tick |
| `UsageApiClient` | usage-api submit (file backend in POC) |
| `WatermarkStore` | Contiguous per-region watermark |

| POC | Production |
|---|---|
| `capacity-meter/` + `meter.py` bridge | Same service in the production monorepo with live plans, mTLS usage-api, ZK watermarks |
| DuckDB `usage_records` | `usage-api` → Glue → usage-shaped indices |
| `pricing.py` / ledger | cost service + billing step |
| `actuals.py` + `reconcile.py` | Metricbeat actuals + billing reconciler (design §5) |
| `legacy_metering.py` | Today's legacy change-sync + one-shot hour bill (to retire) |

## Next steps (replace the legacy path)

Full checklist: [`docs/ram_hours_metering_v2.md`](docs/ram_hours_metering_v2.md) §7.1.

This POC locally rehearses the bolded items; production landing is still required.

| Owner | Still needed |
|---|---|
| Metering service | Land meter in production monorepo; live plans; **shadow + fault suite**; stop plan-writer work items |
| Billing / pipeline | **Glue `hosted.ram` transform; manifests; cost service**; retire capacity SKUs |
| Pricing | Load `hosted.ram.*` rates; **PLI region policy**; UI/invoice/marketplace names |
| Actuals reconciliation | Metricbeat actuals; **dual-run**; **conservation close** |
| Cutover | **Month-boundary, reconciler-green**; delete the legacy path; finance close docs |
| Until then | Track A stop-the-bleeding only (§6) |

**Order:** ADR → reconciler on the legacy path → rates + shadow meter → dual compare → region cutover → delete the legacy path.
