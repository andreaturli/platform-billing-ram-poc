from __future__ import annotations

from pathlib import Path

import duckdb

# The original 14 plan columns; inserts list them so role/version can default.
PLAN_INSERT = """
INSERT INTO plans (
    cluster_id, organization_id, region, kind, instance_configuration_id,
    instance_config_name, instance_size_gb, instance_count, availability_zones,
    level, started, stopped, plan_attempt_id, is_hidden
)"""

PLAN_INSERT_FULL = """
INSERT INTO plans (
    cluster_id, organization_id, region, kind, instance_configuration_id,
    instance_config_name, instance_size_gb, instance_count, availability_zones,
    level, started, stopped, plan_attempt_id, is_hidden,
    instance_configuration_version, role
)"""

SCHEMA = """
CREATE TABLE IF NOT EXISTS plans (
    cluster_id VARCHAR,
    organization_id VARCHAR,
    region VARCHAR,
    kind VARCHAR,
    instance_configuration_id VARCHAR,
    instance_config_name VARCHAR,
    instance_size_gb DOUBLE,
    instance_count INTEGER,
    availability_zones INTEGER,
    level VARCHAR,
    started TIMESTAMPTZ,
    stopped TIMESTAMPTZ,
    plan_attempt_id INTEGER,
    is_hidden BOOLEAN,
    instance_configuration_version INTEGER,   -- version the plan pins; NULL = unversioned
    role VARCHAR DEFAULT 'data'               -- data | master | tiebreaker
);

CREATE TABLE IF NOT EXISTS meter_watermark (
    region VARCHAR PRIMARY KEY,
    last_acked_hour TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS usage_records (
    id VARCHAR PRIMARY KEY,
    cluster_id VARCHAR,
    organization_id VARCHAR,
    region VARCHAR,
    kind VARCHAR,
    instance_configuration_id VARCHAR,
    instance_config_name VARCHAR,
    level VARCHAR,
    usage_timestamp TIMESTAMPTZ,
    creation_timestamp TIMESTAMPTZ,
    indexed_at TIMESTAMPTZ,          -- @timestamp / arrival
    usage_count DOUBLE,
    pli VARCHAR,                     -- hosted.ram.{instance_configuration_id}
    plan_attempt_id INTEGER,
    is_hidden BOOLEAN,
    role VARCHAR DEFAULT 'data',     -- data | master | tiebreaker (rating uses it)
    instance_configuration_version INTEGER
);

CREATE TABLE IF NOT EXISTS manifests (
    region VARCHAR,
    hour TIMESTAMPTZ,
    record_count INTEGER,
    total_gb_hours DOUBLE,
    content_hash VARCHAR,
    PRIMARY KEY (region, hour)
);

CREATE TABLE IF NOT EXISTS rates (
    pli VARCHAR,
    region VARCHAR,
    level VARCHAR,
    price_centicents INTEGER,
    PRIMARY KEY (pli, region, level)
);

CREATE TABLE IF NOT EXISTS quarantine (
    id VARCHAR PRIMARY KEY,
    reason VARCHAR,
    pli VARCHAR,
    region VARCHAR,
    level VARCHAR,
    usage_count DOUBLE,
    usage_timestamp TIMESTAMPTZ,
    indexed_at TIMESTAMPTZ,
    payload JSON
);

CREATE TABLE IF NOT EXISTS ledger (
    id VARCHAR PRIMARY KEY,           -- same as usage record id (idempotent)
    organization_id VARCHAR,
    cluster_id VARCHAR,
    pli VARCHAR,
    region VARCHAR,
    level VARCHAR,
    usage_timestamp TIMESTAMPTZ,      -- metered hour (for price + charts)
    indexed_at TIMESTAMPTZ,           -- billing hour (arrival)
    usage_count DOUBLE,
    rate_centicents INTEGER,
    units_total DOUBLE,
    cause VARCHAR DEFAULT 'usage'
);

CREATE TABLE IF NOT EXISTS actuals (
    cluster_id VARCHAR,
    instance_id VARCHAR,
    region VARCHAR,
    hour TIMESTAMPTZ,
    memory_limit_gb DOUBLE,
    seconds_alive INTEGER,
    PRIMARY KEY (cluster_id, instance_id, hour)
);

CREATE TABLE IF NOT EXISTS reconcile_results (
    region VARCHAR,
    hour TIMESTAMPTZ,
    fleet_gb_hours DOUBLE,
    billed_gb_hours DOUBLE,
    free_gb_hours DOUBLE,
    unattributed_gb_hours DOUBLE,
    overbilled_gb_hours DOUBLE,
    quarantined_count INTEGER,
    status VARCHAR,
    detail VARCHAR,
    coverage_deployments INTEGER,
    PRIMARY KEY (region, hour)
);

-- Legacy metering path simulator (change-sync + one-shot hour billing)
CREATE TABLE IF NOT EXISTS legacy_work_items (
    id VARCHAR PRIMARY KEY,
    cluster_id VARCHAR,
    organization_id VARCHAR,
    region VARCHAR,
    kind VARCHAR,
    instance_configuration_id VARCHAR,
    instance_config_name VARCHAR,
    instance_size_gb DOUBLE,
    instance_count INTEGER,
    availability_zones INTEGER,
    level VARCHAR,
    started TIMESTAMPTZ,
    stopped TIMESTAMPTZ,
    plan_attempt_id INTEGER,
    is_hidden BOOLEAN,
    created_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS legacy_plans (
    cluster_id VARCHAR,
    organization_id VARCHAR,
    region VARCHAR,
    kind VARCHAR,
    instance_configuration_id VARCHAR,
    instance_config_name VARCHAR,
    instance_size_gb DOUBLE,
    instance_count INTEGER,
    availability_zones INTEGER,
    level VARCHAR,
    started TIMESTAMPTZ,
    stopped TIMESTAMPTZ,
    plan_attempt_id INTEGER,
    is_hidden BOOLEAN
);

CREATE TABLE IF NOT EXISTS legacy_closed_hours (
    region VARCHAR,
    hour TIMESTAMPTZ,
    closed_at TIMESTAMPTZ,
    PRIMARY KEY (region, hour)
);

CREATE TABLE IF NOT EXISTS legacy_ledger (
    id VARCHAR PRIMARY KEY,
    organization_id VARCHAR,
    cluster_id VARCHAR,
    pli VARCHAR,
    region VARCHAR,
    level VARCHAR,
    usage_timestamp TIMESTAMPTZ,
    indexed_at TIMESTAMPTZ,
    usage_count DOUBLE,
    rate_centicents INTEGER,
    units_total DOUBLE,
    cause VARCHAR DEFAULT 'legacy'
);

CREATE TABLE IF NOT EXISTS dual_run_results (
    region VARCHAR,
    hour TIMESTAMPTZ,
    gauge_gb_hours DOUBLE,
    legacy_gb_hours DOUBLE,
    gauge_units DOUBLE,
    legacy_units DOUBLE,
    missing_on_legacy INTEGER,
    status VARCHAR,
    detail VARCHAR,
    PRIMARY KEY (region, hour)
);

-- Mini pipeline hops (usage API → Glue → usage_shaped → priced_costs)
CREATE TABLE IF NOT EXISTS pipeline_hops (
    hop VARCHAR,
    region VARCHAR,
    hour TIMESTAMPTZ,
    record_count INTEGER,
    total_gb_hours DOUBLE,
    content_hash VARCHAR,
    status VARCHAR,
    detail VARCHAR,
    PRIMARY KEY (hop, region, hour)
);

CREATE TABLE IF NOT EXISTS usage_shaped (
    id VARCHAR PRIMARY KEY,
    organization_id VARCHAR,
    cluster_id VARCHAR,
    pli VARCHAR,
    region VARCHAR,
    level VARCHAR,
    usage_timestamp TIMESTAMPTZ,
    indexed_at TIMESTAMPTZ,
    usage_count DOUBLE,
    payload JSON
);

CREATE TABLE IF NOT EXISTS priced_costs (
    id VARCHAR PRIMARY KEY,
    organization_id VARCHAR,
    cluster_id VARCHAR,
    pli VARCHAR,
    region VARCHAR,
    level VARCHAR,
    usage_timestamp TIMESTAMPTZ,
    indexed_at TIMESTAMPTZ,
    usage_count DOUBLE,
    rate_centicents INTEGER,
    units_total DOUBLE
);

-- Conservation ledger (fleet vs billed + free + unattributed)
CREATE TABLE IF NOT EXISTS conservation_closes (
    region VARCHAR,
    hour TIMESTAMPTZ,
    fleet_gb_hours DOUBLE,
    billed_gb_hours DOUBLE,
    free_gb_hours DOUBLE,
    unattributed_gb_hours DOUBLE,
    residual_gb_hours DOUBLE,
    status VARCHAR,
    detail VARCHAR,
    PRIMARY KEY (region, hour)
);

-- PLI cardinality experiment
CREATE TABLE IF NOT EXISTS pli_experiment (
    strategy VARCHAR,
    pli VARCHAR,
    region VARCHAR,
    level VARCHAR,
    rate_centicents INTEGER,
    PRIMARY KEY (strategy, pli, region, level)
);

-- Invoice gate: held usage released by finance, billed on a later invoice once priced
CREATE TABLE IF NOT EXISTS invoice_carry_forward (
    usage_id VARCHAR PRIMARY KEY,
    organization_id VARCHAR,
    from_period_start TIMESTAMPTZ,
    to_period_start TIMESTAMPTZ,
    released_at TIMESTAMPTZ
);
"""


def connect(path: Path) -> duckdb.DuckDBPyConnection:
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    con.execute(SCHEMA)
    return con
