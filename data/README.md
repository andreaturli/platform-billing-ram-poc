# Rates

`rates.csv` is loaded from public list prices for **`us-east-1`**.

| | |
|---|---|
| UI | https://cloud.elastic.co/deployment-pricing-table?productType=stack_hosted |
| API | `GET https://cloud.elastic.co/api/v1/saas/billing/prices?region=us-east-1` |

Rows are `hosted.ram.{instance_type}` for AWS Hosted stack SKUs used in a typical ESS deployment:
data tiers (`datahot` / `datawarm` / `datacold` / `datafrozen`), **masters**, and **Kibana** — all four subscription levels.

`price_centicents` = USD/GB-hour × 10000 (e.g. `$0.0253` → `253`).

Refresh:

```bash
uv run python scripts/refresh_rates.py
```
