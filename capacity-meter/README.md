# `capacity-meter` (Scala)

Runnable capacity meter for [RAM-hours metering v2](../docs/ram_hours_metering_v2.md) §4.3.
This **is** the POC meter — Python `meter.py` is a thin scala-cli bridge into DuckDB.

Not yet wired into a production service. When built, it would live alongside the other production Scala services.

```bash
# Used automatically by the DuckDB POC:
uv run hosted-ram-poc all          # requires scala-cli on PATH

# Direct CLI (file backends):
scala-cli run . -- --plans plans.jsonl --out out/ --watermarks wm.jsonl \
  --region us-east-1 --hour 2026-11-27T10:00:00Z
```

## Metering only, no SKUs (unknown SKU fallback)

The meter records facts: cluster, instance configuration id, role (`data` / `master` / `tiebreaker`), pinned instance configuration version, GB-hours. `pli` is `hosted.ram.{instance_configuration_id}`. It never resolves a SKU or a product, so it cannot write `unknown`.

Rating (Python `pricing.py` here, the price list in production) prices by instance configuration id and owns the fallbacks: a tiebreaker with no price of its own is billed at its cluster's master price (else first data section); anything else with no price is quarantined as `missing_rate` and re-priced once the price list has the row.

## Loop

```text
per region:
  LeaderLatch(zkPath = /services/capacity-meter/leaders/{region})
    → every ~1 minute:
         if not leader: idle
         if leader:     tick(region, now)
                          └─ catchUp(watermark+1 … lastCompleteHour)
                               for each hour H in order:
                                 sample → submit records → submit manifest → advance watermark
```

POC file backends (`FilePlanRepository`, `FileUsageApiClient`, `FileWatermarkStore`) stand in for live plans / usage-api mTLS / ZK. Pass `--config config.json` for the HttpUsageApiClient + ZkWatermarkStore path (see `config.example.json`).

## Files

| File | Role |
|---|---|
| `PlanCapacitySampler.scala` | Plan timeline → GB-hours per instance configuration id |
| `CapacityMeterService.scala` | Catch-up / emitHour / tick |
| `RegionCapacityMeter.scala` | LeaderLatch + schedule (production-shaped) |
| `UsageApiClient.scala` / `HttpUsageApiClient.scala` | usage-api submit |
| `WatermarkStore.scala` / `ZkWatermarkStore.scala` | Contiguous watermark |
| `FileBackends.scala` | POC JSONL I/O |
| `Main.scala` | CLI entry |
| `project.scala` | scala-cli deps |
