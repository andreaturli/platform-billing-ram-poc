#!/usr/bin/env python3
"""Refresh data/rates.csv from public list prices (us-east-1)."""

from __future__ import annotations

import csv
import json
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "data" / "rates.csv"
URL = "https://cloud.elastic.co/api/v1/saas/billing/prices?region=us-east-1"
# Hosted stack billable instance configs (data tiers + masters + Kibana).
KEEP_PREFIXES = (
    "aws.es.datahot.",
    "aws.es.datawarm.",
    "aws.es.datacold.",
    "aws.es.datafrozen.",
    "aws.es.master.",
    "aws.kibana.",
)
LEVELS = ("standard", "gold", "platinum", "enterprise")


def dollars_to_centicents(s: str) -> int:
    return int(round(float(s.replace("$", "")) * 10_000))


def main() -> None:
    with urllib.request.urlopen(URL) as resp:
        data = json.load(resp)

    rows: list[dict[str, str | int]] = []
    for v in data["values"]:
        it = v["instance_type"]
        if not it.startswith(KEEP_PREFIXES):
            continue
        for level in LEVELS:
            rows.append(
                {
                    "pli": f"hosted.ram.{it}",
                    "region": "us-east-1",
                    "level": level,
                    "price_centicents": dollars_to_centicents(v[level]),
                }
            )
    rows.sort(key=lambda r: (str(r["pli"]), LEVELS.index(str(r["level"]))))

    with OUT.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["pli", "region", "level", "price_centicents"])
        w.writeheader()
        w.writerows(rows)
    print(f"Wrote {len(rows)} rows → {OUT}")
    print(f"Source: {URL}")


if __name__ == "__main__":
    main()
