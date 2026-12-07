from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from hashlib import sha256


def hour_floor(ts: datetime) -> datetime:
    ts = ts.astimezone(timezone.utc)
    return ts.replace(minute=0, second=0, microsecond=0)


def record_id(
    cluster_id: str, instance_configuration_id: str, hour: datetime, level: str | None = None
) -> str:
    """Deterministic idempotency key. ``level`` is set only when an hour holds two levels."""
    # Same format as java.time.Instant.toString so ids match capacity-meter/model.scala RecordIds.
    instant = hour.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    raw = f"{cluster_id}|{instance_configuration_id}|{instant}"
    if level is not None:
        raw += f"|{level}"
    return sha256(raw.encode()).hexdigest()[:32]


@dataclass(frozen=True)
class PlanSegment:
    """One plan that was current from started (inclusive) until stopped (exclusive).

    stopped=None means still current.
    """

    cluster_id: str
    organization_id: str
    region: str
    kind: str
    instance_configuration_id: str
    instance_config_name: str | None  # SKU from plan metadata; None on legacy plans
    instance_size_gb: float
    instance_count: int
    availability_zones: int
    level: str  # standard | gold | platinum | enterprise
    started: datetime
    stopped: datetime | None
    plan_attempt_id: int
    is_hidden: bool = False
    instance_configuration_version: int | None = None  # version the plan pins
    role: str = "data"  # data | master | tiebreaker

    @property
    def capacity_gb(self) -> float:
        return self.instance_size_gb * self.instance_count * self.availability_zones


@dataclass(frozen=True)
class UsageRecord:
    """Usage-shaped capacity sample for one IC in one hour."""

    id: str
    cluster_id: str
    organization_id: str
    region: str
    kind: str
    instance_configuration_id: str
    instance_config_name: str
    level: str
    usage_timestamp: datetime  # metered hour start
    creation_timestamp: datetime  # when meter produced it
    usage_count: float  # GB-hours
    pli: str
    plan_attempt_id: int
    is_hidden: bool
    role: str = "data"
    instance_configuration_version: int | None = None


@dataclass(frozen=True)
class ActualSample:
    """Host-level Metricbeat-style inventory for one container-hour."""

    cluster_id: str
    instance_id: str
    region: str
    hour: datetime
    memory_limit_gb: float
    seconds_alive: int


@dataclass(frozen=True)
class Manifest:
    region: str
    hour: datetime
    record_count: int
    total_gb_hours: float
    content_hash: str
