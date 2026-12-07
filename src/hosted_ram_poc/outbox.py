"""Experiment: ZK transactional outbox → relay → Kafka → consumer-meter → usage-api.

Exactly-once here means exactly-once *effect* per plan change. Each hop has its own guard:

1. **Plan writer → outbox.** One ZK ``multi`` writes the plan znode (with its version
   checked) and the outbox znode, whose path is fixed as ``<cluster>-<plan_seq>``. A retry
   after an ambiguous ConnectionLoss therefore fails with NodeExists/BadVersion instead of
   adding a second item.
2. **Relay → Kafka.** One Kafka transaction carries both the plan events and a
   ``relay-progress`` record holding the high-water ``plan_seq`` per cluster. The fixed
   ``transactional.id`` lets a new relay fence a zombie. Znodes are deleted only after the
   commit, and deleting is just garbage collection: a restarted relay skips anything at or
   below the high-water mark.
3. **Consumer → usage-api.** The consumer reads with read_committed, stores events
   idempotently, and posts records with deterministic ids. usage-api dedupes on ``_id``,
   and the offset is committed only after the posts succeed.

The baseline is a naive outbox for comparison: znodes are sequential, the plan ``set`` is
unconditional, and the relay uses an idempotent producer that deletes the znode after the
ack (at-least-once).

Every component talks to small backend protocols. Sim backends live here and real ones
(kazoo, confluent-kafka) live in ``outbox_real``, so the same Relay and ConsumerMeter code
runs against both.
"""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from typing import Any, Callable, Iterable, Protocol

from hosted_ram_poc.models import PlanSegment, hour_floor, record_id
from hosted_ram_poc.plans import overlap_fraction

OUTBOX_PATH = "/services/plan_writer/metering_work_items"
PLANS_PATH = "/plans"
PLANS_TOPIC = "cluster-plans"
PROGRESS_TOPIC = "relay-progress"
EPS = 1e-9
HOUR = timedelta(hours=1)
TICK = timedelta(minutes=10)


# ---------------------------------------------------------------------------
# Errors shared by sim and real backends
# ---------------------------------------------------------------------------
class NodeExists(Exception):
    pass


class BadVersion(Exception):
    pass


class NoNode(Exception):
    pass


class ConnectionLoss(Exception):
    pass


class BrokerUnavailable(Exception):
    pass


class ProducerFenced(Exception):
    pass


class RelayCrash(Exception):
    """Injected process death."""


# ---------------------------------------------------------------------------
# Plan events
# ---------------------------------------------------------------------------
def _iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc)


@dataclass(frozen=True)
class IcPlan:
    instance_configuration_id: str
    instance_config_name: str
    instance_size_gb: float
    instance_count: int
    availability_zones: int
    kind: str
    plan_attempt_id: int
    is_hidden: bool

    @property
    def capacity_gb(self) -> float:
        return self.instance_size_gb * self.instance_count * self.availability_zones


@dataclass(frozen=True)
class PlanEvent:
    """Full plan snapshot for one cluster, effective from ``effective_at``. No ICs = terminated."""

    cluster_id: str
    plan_seq: int
    effective_at: datetime
    organization_id: str
    region: str
    level: str
    ics: tuple[IcPlan, ...]

    @property
    def outbox_key(self) -> str:
        return f"{self.cluster_id}-{self.plan_seq:010d}"

    def to_json(self) -> bytes:
        return json.dumps(
            {
                "cluster_id": self.cluster_id,
                "plan_seq": self.plan_seq,
                "effective_at": _iso(self.effective_at),
                "organization_id": self.organization_id,
                "region": self.region,
                "level": self.level,
                "ics": [ic.__dict__ for ic in self.ics],
            },
            sort_keys=True,
        ).encode()

    @staticmethod
    def from_json(raw: bytes) -> PlanEvent:
        o = json.loads(raw)
        return PlanEvent(
            cluster_id=o["cluster_id"],
            plan_seq=int(o["plan_seq"]),
            effective_at=_parse(o["effective_at"]),
            organization_id=o["organization_id"],
            region=o["region"],
            level=o["level"],
            ics=tuple(IcPlan(**ic) for ic in o["ics"]),
        )


def events_from_truth(segments: Iterable[PlanSegment]) -> list[PlanEvent]:
    """Turn plan segments into per-cluster full-plan snapshots, one per change time."""
    by_cluster: dict[str, list[PlanSegment]] = defaultdict(list)
    for s in segments:
        by_cluster[s.cluster_id].append(s)
    events: list[PlanEvent] = []
    for cluster_id in sorted(by_cluster):
        segs = by_cluster[cluster_id]
        times = sorted({s.started for s in segs} | {s.stopped for s in segs if s.stopped})
        seq = 0
        last: tuple[str, tuple[IcPlan, ...]] | None = None
        level = segs[0].level
        for t in times:
            active = [s for s in segs if s.started <= t and (s.stopped is None or t < s.stopped)]
            if active:
                level = active[0].level
            ics = tuple(
                sorted(
                    (
                        IcPlan(
                            s.instance_configuration_id,
                            s.instance_config_name,
                            float(s.instance_size_gb),
                            int(s.instance_count),
                            int(s.availability_zones),
                            s.kind,
                            int(s.plan_attempt_id),
                            bool(s.is_hidden),
                        )
                        for s in active
                    ),
                    key=lambda ic: ic.instance_configuration_id,
                )
            )
            if (level, ics) == last:
                continue
            last = (level, ics)
            seq += 1
            head = segs[0]
            events.append(
                PlanEvent(
                    cluster_id=cluster_id,
                    plan_seq=seq,
                    effective_at=t.astimezone(timezone.utc),
                    organization_id=head.organization_id,
                    region=head.region,
                    level=level,
                    ics=ics,
                )
            )
    return events


def seed_segments() -> list[PlanSegment]:
    """The POC seed plans (seed.py is the single source of truth), via in-memory DuckDB."""
    import duckdb

    from hosted_ram_poc.plans import load_plans
    from hosted_ram_poc.seed import seed_plans
    from hosted_ram_poc.store import SCHEMA

    con = duckdb.connect(":memory:")
    con.execute(SCHEMA)
    seed_plans(con)
    return load_plans(con)


def _intervals(events: Iterable[PlanEvent]) -> dict[str, list[tuple[PlanEvent, datetime | None]]]:
    """Per cluster: (event, end) where end is the next event's effective_at or None (open)."""
    by_cluster: dict[str, list[PlanEvent]] = defaultdict(list)
    for e in events:
        by_cluster[e.cluster_id].append(e)
    out: dict[str, list[tuple[PlanEvent, datetime | None]]] = {}
    for cluster_id, evs in by_cluster.items():
        evs.sort(key=lambda e: e.plan_seq)
        out[cluster_id] = [
            (e, evs[i + 1].effective_at if i + 1 < len(evs) else None) for i, e in enumerate(evs)
        ]
    return out


def hours_between(start: datetime, end: datetime) -> list[datetime]:
    out, h = [], hour_floor(start)
    while h < end:
        out.append(h)
        h += HOUR
    return out


def hourly_truth(events: Iterable[PlanEvent], start: datetime, end: datetime) -> dict[datetime, float]:
    truth = {h: 0.0 for h in hours_between(start, end)}
    for ivs in _intervals(events).values():
        for ev, stop in ivs:
            for h in truth:
                frac = overlap_fraction(ev.effective_at, stop, h)
                truth[h] += sum(ic.capacity_gb for ic in ev.ics) * frac
    return truth


# ---------------------------------------------------------------------------
# ZooKeeper: protocol + sim
# ---------------------------------------------------------------------------
class ZkStore(Protocol):
    def ensure_path(self, path: str) -> None: ...
    def get(self, path: str) -> tuple[bytes, int] | None: ...
    def multi(self, ops: list[tuple]) -> None: ...
    def children(self, path: str) -> list[str]: ...
    def delete(self, path: str) -> None: ...


class SimZk:
    """Atomic multi over a dict. Ops: ("check", p, v) | ("create", p, data, sequential) | ("set", p, data, v).

    ``set`` with version -1 is unconditional, as in ZooKeeper.
    """

    def __init__(self) -> None:
        self.nodes: dict[str, tuple[bytes, int]] = {}
        self._seq = 0

    def ensure_path(self, path: str) -> None:
        parts = path.strip("/").split("/")
        for i in range(1, len(parts) + 1):
            self.nodes.setdefault("/" + "/".join(parts[:i]), (b"", 0))

    def get(self, path: str) -> tuple[bytes, int] | None:
        return self.nodes.get(path)

    def multi(self, ops: list[tuple]) -> None:
        staged = dict(self.nodes)
        seq = self._seq
        for op in ops:
            kind, path = op[0], op[1]
            if kind == "check":
                cur = staged.get(path)
                if cur is None:
                    raise NoNode(path)
                if cur[1] != op[2]:
                    raise BadVersion(path)
            elif kind == "create":
                if op[3]:
                    path = f"{path}{seq:010d}"
                    seq += 1
                if path in staged:
                    raise NodeExists(path)
                staged[path] = (op[2], 0)
            elif kind == "set":
                cur = staged.get(path)
                if cur is None:
                    raise NoNode(path)
                if op[3] != -1 and cur[1] != op[3]:
                    raise BadVersion(path)
                staged[path] = (op[2], cur[1] + 1)
            else:
                raise ValueError(kind)
        self.nodes = staged
        self._seq = seq

    def children(self, path: str) -> list[str]:
        prefix = path.rstrip("/") + "/"
        return sorted(
            p[len(prefix) :] for p in self.nodes if p.startswith(prefix) and "/" not in p[len(prefix) :]
        )

    def delete(self, path: str) -> None:
        self.nodes.pop(path, None)


# ---------------------------------------------------------------------------
# Kafka: protocol + sim
# ---------------------------------------------------------------------------
@dataclass
class Msg:
    key: str
    value: bytes
    headers: dict[str, str]


class TxProducer(Protocol):
    def init_transactions(self) -> None: ...
    def begin(self) -> None: ...
    def produce(self, topic: str, key: str, value: bytes, headers: dict[str, str]) -> None: ...
    def flush(self) -> None: ...
    def commit(self) -> None: ...
    def abort(self) -> None: ...


class Producer(Protocol):
    def produce(self, topic: str, key: str, value: bytes, headers: dict[str, str]) -> None: ...


class Consumer(Protocol):
    def poll_all(self) -> tuple[list[Msg], bool]: ...
    def commit(self) -> None: ...
    def close(self) -> None: ...


class Broker(Protocol):
    def transactional_producer(self, transactional_id: str) -> TxProducer: ...
    def idempotent_producer(self) -> Producer: ...
    def read_latest(self, topic: str, key: str) -> bytes | None: ...
    def consumer(self, group: str, topic: str, read_committed: bool = True) -> Consumer: ...


@dataclass
class _Entry:
    msg: Msg
    state: str  # committed | pending | aborted
    tid: str | None = None


class SimBroker:
    """Single-partition topics with Kafka transaction semantics.

    - ``init_transactions`` bumps the epoch for a transactional.id and aborts its open txn
      (fencing).
    - A stale epoch raises ProducerFenced.
    - read_committed stops at the first pending entry (the LSO) and skips aborted ones.
    - read_uncommitted sees everything, including aborted entries.
    """

    def __init__(self, topics: Iterable[str] = (PLANS_TOPIC, PROGRESS_TOPIC)) -> None:
        self.logs: dict[str, list[_Entry]] = {t: [] for t in topics}
        self.epochs: Counter[str] = Counter()
        self.open_txn: dict[str, list[_Entry]] = {}
        self.group_offsets: dict[tuple[str, str], int] = {}
        self.down = False

    def check(self) -> None:
        if self.down:
            raise BrokerUnavailable("broker down")

    def transactional_producer(self, transactional_id: str) -> SimTxProducer:
        return SimTxProducer(self, transactional_id)

    def idempotent_producer(self) -> SimProducer:
        return SimProducer(self)

    def read_latest(self, topic: str, key: str) -> bytes | None:
        self.check()
        latest = None
        for e in self.logs[topic]:
            if e.state == "pending":
                break
            if e.state == "committed" and e.msg.key == key:
                latest = e.msg.value
        return latest

    def consumer(self, group: str, topic: str, read_committed: bool = True) -> SimConsumer:
        return SimConsumer(self, group, topic, read_committed)


class SimTxProducer:
    def __init__(self, broker: SimBroker, tid: str) -> None:
        self.b = broker
        self.tid = tid
        self.epoch = -1

    def _fence_check(self) -> None:
        self.b.check()
        if self.b.epochs[self.tid] != self.epoch:
            raise ProducerFenced(f"{self.tid} epoch {self.epoch} < {self.b.epochs[self.tid]}")

    def init_transactions(self) -> None:
        self.b.check()
        self.b.epochs[self.tid] += 1
        self.epoch = self.b.epochs[self.tid]
        for e in self.b.open_txn.pop(self.tid, []):
            e.state = "aborted"

    def begin(self) -> None:
        self._fence_check()
        self.b.open_txn[self.tid] = []

    def produce(self, topic: str, key: str, value: bytes, headers: dict[str, str]) -> None:
        self._fence_check()
        e = _Entry(Msg(key, value, dict(headers)), "pending", self.tid)
        self.b.logs[topic].append(e)
        self.b.open_txn[self.tid].append(e)

    def flush(self) -> None:
        """Sim produce is synchronous; real Kafka sends asynchronously until flush/commit."""

    def commit(self) -> None:
        self._fence_check()
        for e in self.b.open_txn.pop(self.tid, []):
            e.state = "committed"

    def abort(self) -> None:
        self._fence_check()
        for e in self.b.open_txn.pop(self.tid, []):
            e.state = "aborted"


class SimProducer:
    def __init__(self, broker: SimBroker) -> None:
        self.b = broker

    def produce(self, topic: str, key: str, value: bytes, headers: dict[str, str]) -> None:
        self.b.check()
        self.b.logs[topic].append(_Entry(Msg(key, value, dict(headers)), "committed"))


class SimConsumer:
    def __init__(self, broker: SimBroker, group: str, topic: str, read_committed: bool) -> None:
        self.b = broker
        self.group = group
        self.topic = topic
        self.read_committed = read_committed
        self.position = broker.group_offsets.get((group, topic), 0)

    def poll_all(self) -> tuple[list[Msg], bool]:
        self.b.check()
        log = self.b.logs[self.topic]
        out: list[Msg] = []
        while self.position < len(log):
            e = log[self.position]
            if self.read_committed and e.state == "pending":
                break
            if not self.read_committed or e.state == "committed":
                out.append(e.msg)
            self.position += 1
        return out, True

    def commit(self) -> None:
        self.b.check()
        self.b.group_offsets[(self.group, self.topic)] = self.position

    def close(self) -> None:
        return


# ---------------------------------------------------------------------------
# Plan writer: plan znode + outbox znode in one multi
# ---------------------------------------------------------------------------
@dataclass
class PlanWriter:
    zk: ZkStore
    style: str = "deterministic"  # deterministic | sequential (baseline)
    before_multi: Callable[[PlanEvent], None] | None = None
    after_commit: Callable[[PlanEvent], None] | None = None
    committed: list[PlanEvent] = field(default_factory=list)
    failed: list[PlanEvent] = field(default_factory=list)
    retries: int = 0

    def __post_init__(self) -> None:
        self.zk.ensure_path(OUTBOX_PATH)
        self.zk.ensure_path(PLANS_PATH)

    def outbox_path(self, ev: PlanEvent) -> str:
        if self.style == "deterministic":
            return f"{OUTBOX_PATH}/{ev.outbox_key}"
        return f"{OUTBOX_PATH}/item-"

    def _ops(self, ev: PlanEvent, now: datetime, *, write_outbox: bool) -> list[tuple]:
        plan_path = f"{PLANS_PATH}/{ev.cluster_id}"
        plan_data = ev.to_json()
        current = self.zk.get(plan_path)
        ops: list[tuple] = []
        if current is None:
            ops.append(("create", plan_path, plan_data, False))
        elif self.style == "deterministic":
            ops.append(("set", plan_path, plan_data, current[1]))
        else:
            ops.append(("set", plan_path, plan_data, -1))
        if write_outbox:
            item = json.dumps(
                {"event": json.loads(plan_data), "written_at": _iso(now)}, sort_keys=True
            ).encode()
            ops.append(("create", self.outbox_path(ev), item, self.style == "sequential"))
        return ops

    def _already_committed(self, ev: PlanEvent) -> bool:
        cur = self.zk.get(f"{PLANS_PATH}/{ev.cluster_id}")
        return cur is not None and json.loads(cur[0])["plan_seq"] >= ev.plan_seq

    def apply(self, ev: PlanEvent, now: datetime, *, write_outbox: bool = True) -> bool:
        """Commit plan + outbox atomically. Returns True if committed (exactly once)."""
        ops = self._ops(ev, now, write_outbox=write_outbox)
        if self.before_multi:
            self.before_multi(ev)
        try:
            self.zk.multi(ops)
            if self.after_commit:
                self.after_commit(ev)
        except ConnectionLoss:
            # Ambiguous: did the multi land? Retry the *same* ops.
            self.retries += 1
            try:
                self.zk.multi(ops)
            except (NodeExists, BadVersion):
                if not self._already_committed(ev):
                    self.failed.append(ev)
                    return False
        except (NodeExists, BadVersion, NoNode):
            self.failed.append(ev)
            return False
        self.committed.append(ev)
        return True


# ---------------------------------------------------------------------------
# Relay (CP): outbox → Kafka
# ---------------------------------------------------------------------------
@dataclass
class Relay:
    zk: ZkStore
    broker: Broker
    region: str
    mode: str = "exactly_once"  # exactly_once | at_least_once
    hooks: dict[str, Callable[[], None]] = field(default_factory=dict)
    plans_topic: str = PLANS_TOPIC
    progress_topic: str = PROGRESS_TOPIC
    transactional_id_prefix: str = "relay"
    fenced: bool = False
    published: int = 0
    _producer: Any = None
    _hw: dict[str, int] = field(default_factory=dict)

    @property
    def transactional_id(self) -> str:
        return f"{self.transactional_id_prefix}-{self.region}"

    def _hook(self, name: str) -> None:
        fn = self.hooks.get(name)
        if fn:
            fn()

    def _ensure_started(self) -> None:
        if self._producer is not None:
            return
        if self.mode == "exactly_once":
            p = self.broker.transactional_producer(self.transactional_id)
            p.init_transactions()  # fences zombies, aborts their open txn
            raw = self.broker.read_latest(self.progress_topic, self.region)
            self._hw = dict(json.loads(raw)["hw"]) if raw else {}
            self._producer = p
        else:
            self._producer = self.broker.idempotent_producer()

    def _pending(self) -> list[tuple[str, PlanEvent, datetime]]:
        items = []
        for name in self.zk.children(OUTBOX_PATH):
            got = self.zk.get(f"{OUTBOX_PATH}/{name}")
            if got is None:
                continue
            obj = json.loads(got[0])
            ev = PlanEvent.from_json(json.dumps(obj["event"]).encode())
            items.append((name, ev, _parse(obj["written_at"])))
        items.sort(key=lambda it: (it[1].cluster_id, it[1].plan_seq, it[0]))
        return items

    def run_once(self, now: datetime) -> str:
        if self.fenced:
            return "fenced"
        try:
            self._ensure_started()
            if self.mode == "exactly_once":
                return self._run_eos(now)
            return self._run_alo(now)
        except BrokerUnavailable:
            self._producer = None  # re-init (and re-fence) on next run
            return "broker_down"
        except ProducerFenced:
            self.fenced = True
            self._producer = None
            return "fenced"

    def _run_eos(self, now: datetime) -> str:
        items = self._pending()
        done = [n for n, ev, _ in items if ev.plan_seq <= self._hw.get(ev.cluster_id, 0)]
        todo = [(n, ev) for n, ev, _ in items if ev.plan_seq > self._hw.get(ev.cluster_id, 0)]
        for name in done:  # crashed after commit, before delete: GC only
            self.zk.delete(f"{OUTBOX_PATH}/{name}")
        self._hook("before_produce")
        p = self._producer
        p.begin()
        new_hw = dict(self._hw)
        for _, ev in todo:
            p.produce(self.plans_topic, ev.cluster_id, ev.to_json(), {"outbox_key": ev.outbox_key})
            new_hw[ev.cluster_id] = max(new_hw.get(ev.cluster_id, 0), ev.plan_seq)
        # Watermark = now: once this txn commits, every outbox item written so far is relayed.
        # It doubles as the relay heartbeat that the consumer's freshness gate reads.
        progress = json.dumps({"hw": new_hw, "watermark": _iso(now)}, sort_keys=True).encode()
        p.produce(self.progress_topic, self.region, progress, {})
        p.flush()  # records are on the log (uncommitted) before the crash point below
        self._hook("before_commit")
        p.commit()
        self._hw = new_hw
        self.published += len(todo)
        self._hook("after_commit")
        for name, _ in todo:
            self.zk.delete(f"{OUTBOX_PATH}/{name}")
        return f"relayed {len(todo)}"

    def _run_alo(self, now: datetime) -> str:
        items = self._pending()
        self._hook("before_produce")
        for name, ev, _ in items:
            self._producer.produce(
                self.plans_topic, ev.cluster_id, ev.to_json(), {"outbox_key": ev.outbox_key}
            )
            self.published += 1
            self._hook("before_commit")  # acked == committed for a non-txn producer
            self._hook("after_commit")
            self.zk.delete(f"{OUTBOX_PATH}/{name}")
        self._producer.produce(
            self.progress_topic,
            self.region,
            json.dumps({"hw": {}, "watermark": _iso(now)}).encode(),
            {},
        )
        return f"relayed {len(items)}"


# ---------------------------------------------------------------------------
# Consumer-meter (PB): Kafka → usage-api
# ---------------------------------------------------------------------------
MODES = ("hourly", "hybrid", "on_change")
STRATEGIES = ("naive", "gate", "delta", "gate_delta")


class UsageSink(Protocol):
    def post(self, record: dict[str, Any]) -> tuple[int, dict[str, Any]]: ...


@dataclass
class Piece:
    cluster_id: str
    ic: IcPlan
    event: PlanEvent
    usage_ts: datetime
    period_seconds: int
    count: float


@dataclass
class _State:
    events: dict[tuple[str, int], PlanEvent] = field(default_factory=dict)
    sent: dict[tuple, float] = field(default_factory=dict)
    revs: Counter = field(default_factory=Counter)
    relay_wm: datetime | None = None

    def copy(self) -> _State:
        return _State(dict(self.events), dict(self.sent), Counter(self.revs), self.relay_wm)


@dataclass
class ConsumerMeter:
    broker: Broker
    sink: UsageSink
    mode: str
    strategy: str
    window_start: datetime
    window_end: datetime
    region: str
    group: str = "billing-consumer-meter"
    plans_topic: str = PLANS_TOPIC
    progress_topic: str = PROGRESS_TOPIC
    clock: Callable[[], datetime] | None = None

    def __post_init__(self) -> None:
        if self.mode not in MODES or self.strategy not in STRATEGIES:
            raise ValueError((self.mode, self.strategy))
        self._state = _State()
        self._checkpoint = _State()
        self._consumer: Consumer | None = None
        self.seen_keys: Counter[str] = Counter()
        self.dropped_corrections = 0
        self.dropped_gbh = 0.0
        self.unfixable_overbill_gbh = 0.0
        self.alarm_at: datetime | None = None
        self.posts = 0
        self.post_log: list[tuple[datetime, dict[str, Any], str]] = []
        self.uncovered_polls = 0

    @property
    def gated(self) -> bool:
        return self.strategy in ("gate", "gate_delta")

    @property
    def deltas(self) -> bool:
        return self.strategy in ("delta", "gate_delta")

    # -- consume -------------------------------------------------------------
    def _poll(self) -> bool:
        if self._consumer is None:
            self._consumer = self.broker.consumer(self.group, self.plans_topic, True)
        msgs, caught_up = self._consumer.poll_all()
        for m in msgs:
            ev = PlanEvent.from_json(m.value)
            self.seen_keys[m.headers.get("outbox_key", ev.outbox_key)] += 1
            self._state.events.setdefault((ev.cluster_id, ev.plan_seq), ev)
        raw = self.broker.read_latest(self.progress_topic, self.region)
        if raw:
            progress = json.loads(raw)
            if not self._covers(progress["hw"]):
                # Real Kafka writes commit markers per partition asynchronously, and
                # read_committed reports EOF at the LSO: relay-progress can already show the
                # new watermark while plans still hides that txn's events. Only trust the
                # watermark once every event the relay says it published has been consumed.
                self.uncovered_polls += 1
                return False
            self._state.relay_wm = _parse(progress["watermark"])
        return caught_up

    def _covers(self, hw: dict[str, int]) -> bool:
        seen: dict[str, int] = {}
        for cluster_id, seq in self._state.events:
            seen[cluster_id] = max(seen.get(cluster_id, 0), seq)
        return all(seen.get(c, 0) >= s for c, s in hw.items())

    def step(self, now: datetime, *, crash_before_commit: bool = False) -> None:
        try:
            caught_up = self._poll()
        except BrokerUnavailable:
            caught_up = False
            # Rebuild the client from the committed offset: a real librdkafka consumer can stay
            # stuck on stale partition metadata after an outage. Re-read events are keyed by
            # (cluster, seq), so replay is harmless.
            self._drop_consumer()
        self._post_due(now, caught_up)
        if crash_before_commit:
            self.crash()
            return
        try:
            if self._consumer is not None:
                self._consumer.commit()
                self._checkpoint = self._state.copy()
        except BrokerUnavailable:
            pass

    def _drop_consumer(self) -> None:
        if self._consumer is not None:
            try:
                self._consumer.close()
            except Exception:  # noqa: BLE001 - best effort while the broker is unreachable
                pass
        self._consumer = None

    def crash(self) -> None:
        """Process death: local state rolls back to the last checkpoint, Kafka to the last commit."""
        self._drop_consumer()
        self._state = self._checkpoint.copy()

    # -- pieces --------------------------------------------------------------
    def _post_limit(self, now: datetime, caught_up: bool) -> datetime | None:
        """Last hour start that may be posted from open (not yet closed) state."""
        limit = hour_floor(now) - HOUR
        if self.gated:
            wm = self._state.relay_wm
            if wm is None or now - wm > HOUR:
                self.alarm_at = self.alarm_at or now
            if wm is None or not caught_up:
                return None
            limit = min(limit, hour_floor(wm) - HOUR)
        return limit

    def _window_hours(self, start: datetime, end: datetime | None) -> list[datetime]:
        lo = max(hour_floor(start), self.window_start)
        hi = self.window_end if end is None else min(end, self.window_end)
        return hours_between(lo, hi) if lo < hi else []

    def due_pieces(self, now: datetime, caught_up: bool) -> dict[tuple, Piece]:
        limit = self._post_limit(now, caught_up)
        ivs = _intervals(self._state.events.values())
        due: dict[tuple, Piece] = {}
        if self.mode == "hourly":
            if limit is None:
                return due
            for cluster_id, items in ivs.items():
                ics = {ic.instance_configuration_id: (ic, ev) for ev, _ in items for ic in ev.ics}
                for h in self._window_hours(self.window_start, None):
                    if h > limit:
                        break
                    for ic_id, (ic0, ev0) in ics.items():
                        by_level: dict[str, list] = {}
                        for ev, stop in items:
                            frac = overlap_fraction(ev.effective_at, stop, h)
                            for ic in ev.ics:
                                if ic.instance_configuration_id == ic_id and frac > 0:
                                    acc = by_level.setdefault(ev.level, [0.0, ic, ev])
                                    acc[0] += ic.capacity_gb * frac
                                    acc[1], acc[2] = ic, ev
                        if not by_level:
                            by_level[ev0.level] = [0.0, ic0, ev0]
                        # An org level change mid-hour gives one piece per level.
                        split = len(by_level) > 1
                        for level, (total, ic_h, ev_h) in by_level.items():
                            key = ("h", cluster_id, ic_id, h, level) if split else ("h", cluster_id, ic_id, h)
                            due[key] = Piece(cluster_id, ic_h, ev_h, h, 3600, total)
            return due
        for cluster_id, items in ivs.items():
            for ev, stop in items:
                if self.mode == "on_change":
                    if stop is None:
                        continue
                    lo = max(ev.effective_at, self.window_start)
                    hi = min(stop, self.window_end)
                    if hi <= lo:
                        continue
                    secs = int((hi - lo).total_seconds())
                    for ic in ev.ics:
                        due[("c", cluster_id, ic.instance_configuration_id, ev.plan_seq)] = Piece(
                            cluster_id, ic, ev, lo, secs, ic.capacity_gb * secs / 3600
                        )
                    continue
                # hybrid: closed segments now; open segments per complete hour ≤ limit
                for h in self._window_hours(ev.effective_at, None):
                    if stop is None and (limit is None or h > limit):
                        break
                    frac = overlap_fraction(ev.effective_at, stop, h)
                    for ic in ev.ics:
                        due[("y", cluster_id, ic.instance_configuration_id, ev.plan_seq, h)] = Piece(
                            cluster_id, ic, ev, h, 3600, ic.capacity_gb * frac
                        )
        return due

    # -- post ----------------------------------------------------------------
    def _record(self, key: tuple, piece: Piece, count: float, now: datetime, rev: int) -> dict[str, Any]:
        if self.mode == "hourly":
            level = piece.event.level if len(key) == 5 else None
            rid = record_id(piece.cluster_id, piece.ic.instance_configuration_id, piece.usage_ts, level)
        else:
            rid = sha256("|".join(map(str, key)).encode()).hexdigest()[:32]
        if rev:
            rid = sha256(f"{rid}|rev{rev}".encode()).hexdigest()[:32]
        ev = piece.event
        return {
            "id": rid,
            "cluster_id": piece.cluster_id,
            "organization_id": ev.organization_id,
            "region": ev.region,
            "kind": piece.ic.kind,
            "instance_configuration_id": piece.ic.instance_configuration_id,
            "instance_config_name": piece.ic.instance_config_name,
            "level": ev.level,
            "usage_timestamp": _iso(piece.usage_ts),
            "period_seconds": piece.period_seconds,
            "usage_count": round(count, 9),
            "pli": f"hosted.ram.{piece.ic.instance_config_name}",
            "plan_attempt_id": piece.ic.plan_attempt_id,
            "plan_seq": ev.plan_seq,
            "is_hidden": piece.ic.is_hidden,
            "rev": rev,
            "creation_timestamp": _iso(now),
        }

    def _send(self, record: dict[str, Any], now: datetime) -> dict[str, Any] | None:
        from hosted_ram_poc.usage_api import UsageApiUnavailable

        try:
            status, body = self.sink.post(record)
        except UsageApiUnavailable:
            return None
        if status in (200, 201, 409):
            self.posts += 1
            self.post_log.append((now, record, body.get("result", "")))
            return body
        return None

    def _post_due(self, now: datetime, caught_up: bool) -> None:
        st = self._state
        for key, piece in sorted(self.due_pieces(now, caught_up).items(), key=lambda kv: str(kv[0])):
            prev = st.sent.get(key)
            if prev is None:
                if piece.count <= EPS:
                    continue
                if self._send(self._record(key, piece, piece.count, now, 0), now) is None:
                    return
                st.sent[key] = piece.count
                continue
            diff = piece.count - prev
            if abs(diff) <= EPS:
                continue
            if self.deltas:
                if diff < 0:
                    self.unfixable_overbill_gbh += -diff
                    st.sent[key] = piece.count
                    continue
                st.revs[key] += 1
                if self._send(self._record(key, piece, diff, now, st.revs[key]), now) is None:
                    st.revs[key] -= 1
                    return
                st.sent[key] = piece.count
                continue
            body = self._send(self._record(key, piece, piece.count, now, 0), now)
            if body is None:
                return
            if body.get("result") in ("ignored_correction", "conflict"):
                self.dropped_corrections += 1
                self.dropped_gbh += abs(diff)
            st.sent[key] = piece.count


# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------
Window = tuple[datetime, datetime]


@dataclass
class Scenario:
    name: str
    description: str
    segments: list[PlanSegment]
    window_start: datetime
    window_end: datetime
    run_until: datetime
    broker_down: list[Window] = field(default_factory=list)
    relay_down: list[Window] = field(default_factory=list)
    usage_api_down: list[Window] = field(default_factory=list)
    consumer_crash_at: list[datetime] = field(default_factory=list)
    write_at: dict[tuple[str, int], datetime] = field(default_factory=dict)
    skip_outbox: set[tuple[str, int]] = field(default_factory=set)
    fail_commit: set[tuple[str, int]] = field(default_factory=set)


def _in(t: datetime, windows: list[Window]) -> bool:
    return any(a <= t < b for a, b in windows)


def billing_scenarios(segments: list[PlanSegment] | None = None) -> list[Scenario]:
    from hosted_ram_poc.seed import CLUSTER_ACME, CLUSTER_BRAVO, H0, H1, H2, H3

    segs = segments if segments is not None else seed_segments()
    end = H3 + HOUR
    run_until = end + 2 * HOUR
    acme_cold_off = (CLUSTER_ACME, 3)
    m = timedelta(minutes=1)

    def mk(name: str, desc: str, **kw: Any) -> Scenario:
        return Scenario(name, desc, segs, H0, end, run_until, **kw)

    month_base = datetime(2026, 11, 30, 22, 0, tzinfo=timezone.utc)
    bravo = [
        replace(s, started=month_base, stopped=None) for s in segs if s.cluster_id == CLUSTER_BRAVO
    ]
    return [
        mk("happy", "no faults"),
        mk("broker_outage", "Kafka down 11:00–12:30; outbox backlog", broker_down=[(H1, H2 + 30 * m)]),
        mk(
            "consumer_crash_before_commit",
            "consumer dies after posting H1, before offset commit",
            consumer_crash_at=[H2],
        ),
        mk("usage_api_down", "usage-api 503 for 12:00–13:00", usage_api_down=[(H2, H3)]),
        mk(
            "late_event",
            "11:30 scale reaches consumer at 12:20 (relay stalled)",
            relay_down=[(H1 + 20 * m, H2 + 20 * m)],
        ),
        mk(
            "late_at_source",
            "12:00 cold-tier removal committed at 13:20, backdated",
            write_at={acme_cold_off: H3 + 20 * m},
        ),
        mk(
            "lost_terminate",
            "12:00 cold-tier removal committed without an outbox item",
            skip_outbox={acme_cold_off},
        ),
        Scenario(
            "long_lived_plan",
            "bravo unchanged across 30 Nov → 1 Dec",
            bravo,
            month_base,
            month_base + 4 * HOUR,
            month_base + 6 * HOUR,
        ),
        mk("zk_commit_fails", "12:00 cold-tier removal multi aborts", fail_commit={acme_cold_off}),
        mk("producer_dead", "relay stopped 11:00–14:00", relay_down=[(H1, end)]),
    ]


@dataclass
class RunResult:
    scenario: str
    mode: str
    strategy: str
    truth_gbh: float
    billed_gbh: float
    month_ok: bool
    max_latency_h: float
    dropped_corrections: int
    dropped_gbh: float
    unfixable_overbill_gbh: float
    alarm: bool
    posts: int
    deferred_gbh: float = 0.0

    @property
    def delta_gbh(self) -> float:
        return self.billed_gbh - self.truth_gbh

    @property
    def ok(self) -> bool:
        return abs(self.delta_gbh) < 1e-6 and self.month_ok

    @property
    def only_deferred(self) -> bool:
        """On-change: the shortfall is exactly the still-open segments (late, not lost)."""
        return self.deferred_gbh > 0 and abs(self.delta_gbh + self.deferred_gbh) < 1e-6


def _month(ts: datetime) -> str:
    return ts.strftime("%Y-%m")


@dataclass
class Backends:
    """Where the outbox lives and what the relay publishes to. Defaults: fresh sims."""

    zk: Any = None
    broker: Any = None
    set_broker_down: Callable[[bool], None] | None = None
    plans_topic: str = PLANS_TOPIC
    progress_topic: str = PROGRESS_TOPIC
    transactional_id_prefix: str = "relay"
    group: str = "billing-consumer-meter"

    def __post_init__(self) -> None:
        self.zk = self.zk or SimZk()
        if self.broker is None:
            sim = SimBroker((self.plans_topic, self.progress_topic))
            self.broker = sim

            def down(flag: bool) -> None:
                sim.down = flag

            self.set_broker_down = down

    def relay(self, region: str, mode: str, **kw: Any) -> Relay:
        return Relay(
            self.zk,
            self.broker,
            region,
            mode,
            plans_topic=self.plans_topic,
            progress_topic=self.progress_topic,
            transactional_id_prefix=self.transactional_id_prefix,
            **kw,
        )


def run_billing(
    scn: Scenario,
    mode: str,
    strategy: str,
    api: Any,
    sink: UsageSink,
    backends: Backends | None = None,
) -> RunResult:
    """Drive one scenario on the sim clock: plan writer → relay → consumer, every TICK."""
    from hosted_ram_poc.seed import REGION

    api.reset()
    be = backends or Backends()
    zk = be.zk
    plan_writer = PlanWriter(zk, "deterministic")
    consumer = ConsumerMeter(
        be.broker, sink, mode, strategy, scn.window_start, scn.window_end, REGION,
        group=be.group, plans_topic=be.plans_topic, progress_topic=be.progress_topic,
    )
    pending = list(events_from_truth(scn.segments))
    relay: Relay | None = None
    broker_down = False
    t = scn.window_start
    while t <= scn.run_until:
        if _in(t, scn.broker_down) != broker_down:
            broker_down = not broker_down
            assert be.set_broker_down is not None
            be.set_broker_down(broker_down)
        api.down = _in(t, scn.usage_api_down)
        for ev in list(pending):
            key = (ev.cluster_id, ev.plan_seq)
            if scn.write_at.get(key, ev.effective_at) > t:
                continue
            pending.remove(ev)
            if key in scn.fail_commit:
                plan_writer.before_multi = lambda e: zk.multi(
                    [("set", f"{PLANS_PATH}/{e.cluster_id}", zk.get(f"{PLANS_PATH}/{e.cluster_id}")[0], -1)]
                )
            plan_writer.apply(ev, t, write_outbox=key not in scn.skip_outbox)
            plan_writer.before_multi = None
        if _in(t, scn.relay_down):
            relay = None
        else:
            relay = relay or be.relay(REGION, "exactly_once")
            relay.run_once(t)
        consumer.step(t, crash_before_commit=t in scn.consumer_crash_at)
        t += TICK

    truth = hourly_truth(plan_writer.committed, scn.window_start, scn.window_end)
    stored = api.records()
    billed = sum(float(r["usage_count"]) for r in stored)
    truth_month: Counter[str] = Counter()
    for h, v in truth.items():
        truth_month[_month(h)] += v
    billed_month: Counter[str] = Counter()
    for r in stored:
        billed_month[_month(_parse(r["usage_timestamp"]))] += float(r["usage_count"])
    month_ok = all(
        abs(truth_month[k] - billed_month[k]) < 1e-6 for k in set(truth_month) | set(billed_month)
    )
    deferred = 0.0
    if mode == "on_change":
        for ivs in _intervals(consumer._state.events.values()).values():
            ev, stop = ivs[-1]
            if stop is None:
                lo = max(ev.effective_at, scn.window_start)
                if lo < scn.window_end:
                    hours_open = (scn.window_end - lo).total_seconds() / 3600
                    deferred += sum(ic.capacity_gb for ic in ev.ics) * hours_open
    latency = 0.0
    for posted_at, rec, result in consumer.post_log:
        if result != "created":
            continue
        end = _parse(rec["usage_timestamp"]) + timedelta(seconds=rec["period_seconds"])
        latency = max(latency, (posted_at - end).total_seconds() / 3600)
    return RunResult(
        scn.name,
        mode,
        strategy,
        round(sum(truth.values()), 6),
        round(billed, 6),
        month_ok,
        round(latency, 2),
        consumer.dropped_corrections,
        round(consumer.dropped_gbh, 6),
        round(consumer.unfixable_overbill_gbh, 6),
        consumer.alarm_at is not None,
        consumer.posts,
        round(deferred, 6),
    )


CONFIGS: list[tuple[str, str]] = [
    (m, s) for m in ("hourly", "hybrid") for s in STRATEGIES
] + [("on_change", "n/a")]


def run_billing_matrix(
    scenarios: list[Scenario] | None = None, configs: list[tuple[str, str]] | None = None
) -> list[RunResult]:
    from hosted_ram_poc.usage_api import HttpUsageSink, UsageApiDouble

    api = UsageApiDouble("first_write_wins")
    base = api.start()
    sink = HttpUsageSink(base)
    try:
        out = []
        for scn in scenarios or billing_scenarios():
            for mode, strategy in configs or CONFIGS:
                out.append(run_billing(scn, mode, "naive" if strategy == "n/a" else strategy, api, sink))
                out[-1].strategy = strategy
        return out
    finally:
        sink.close()
        api.stop()


# ---------------------------------------------------------------------------
# Exactly-once relay faults
# ---------------------------------------------------------------------------
RELAY_FAULTS = (
    "happy",
    "relay_crash_before_produce",
    "relay_crash_before_commit",
    "relay_crash_after_commit_before_delete",
    "zombie_relay",
    "plan_writer_ambiguous_retry",
    "broker_outage",
    "zk_commit_fails",
)


@dataclass
class RelayResult:
    fault: str
    relay_mode: str
    committed_changes: int
    delivered: int
    dupes: int
    gaps: int
    uncommitted_dupes: int
    fenced: bool
    outbox_left: int
    billing_ok: bool
    notes: str = ""

    @property
    def exactly_once(self) -> bool:
        return self.dupes == 0 and self.gaps == 0


def _crash() -> None:
    raise RelayCrash()


def run_relay_fault(
    fault: str,
    relay_mode: str,
    *,
    backends: Backends | None = None,
    sink: UsageSink | None = None,
    api: Any = None,
) -> RelayResult:
    """Inject one relay/plan-writer fault, then count plan changes seen by read_committed.

    Backends default to the sims; ``outbox_real`` passes kazoo/confluent-kafka ones.
    """
    from hosted_ram_poc.seed import CLUSTER_ACME, H0, H3, REGION

    if fault not in RELAY_FAULTS:
        raise ValueError(fault)
    be = backends or Backends()
    zk, broker, group = be.zk, be.broker, be.group
    plans_topic, progress_topic = be.plans_topic, be.progress_topic
    eos = relay_mode == "exactly_once"
    plan_writer = PlanWriter(zk, "deterministic" if eos else "sequential")
    events = events_from_truth(seed_segments())
    window_end = H3 + HOUR

    def relay(**kw: Any) -> Relay:
        return be.relay(REGION, relay_mode, **kw)

    for ev in events:
        if fault == "plan_writer_ambiguous_retry" and (ev.cluster_id, ev.plan_seq) == (CLUSTER_ACME, 2):
            def lose(_: PlanEvent) -> None:
                raise ConnectionLoss("after commit")

            plan_writer.after_commit = lose
        if fault == "zk_commit_fails" and (ev.cluster_id, ev.plan_seq) == (CLUSTER_ACME, 3):
            path = f"{PLANS_PATH}/{ev.cluster_id}"
            plan_writer.before_multi = lambda _e, p=path: zk.multi([("set", p, zk.get(p)[0], -1)])
        plan_writer.apply(ev, ev.effective_at)
        plan_writer.after_commit = None
        plan_writer.before_multi = None

    now = window_end
    fenced = False
    notes = ""
    if fault == "zk_commit_fails":
        notes = (
            "multi aborted (BadVersion): no plan change, no outbox item"
            if plan_writer.failed
            else "no version check: concurrent plan write silently clobbered"
        )
    if fault == "plan_writer_ambiguous_retry":
        notes = f"retries={plan_writer.retries}"
    if fault in ("relay_crash_before_produce", "relay_crash_before_commit", "relay_crash_after_commit_before_delete"):
        hook = {
            "relay_crash_before_produce": "before_produce",
            "relay_crash_before_commit": "before_commit",
            "relay_crash_after_commit_before_delete": "after_commit",
        }[fault]
        try:
            relay(hooks={hook: _crash}).run_once(now)
        except RelayCrash:
            pass
        relay().run_once(now)
    elif fault == "zombie_relay":
        successor: list[Relay] = []

        def new_relay_takes_over() -> None:
            r = relay()
            r.run_once(now)
            successor.append(r)

        zombie = relay()

        def pause_then_resume() -> None:
            zombie.hooks.clear()  # the zombie stalls once (GC pause), then carries on
            new_relay_takes_over()

        zombie.hooks["before_commit"] = pause_then_resume
        zombie.run_once(now)
        fenced = zombie.fenced
        successor[0].run_once(now)
    elif fault == "broker_outage":
        assert be.set_broker_down is not None
        be.set_broker_down(True)
        r = relay()
        outage_status = r.run_once(now)
        held = len(zk.children(OUTBOX_PATH))
        be.set_broker_down(False)
        r.run_once(now)
        notes = f"during outage: {outage_status}, outbox held {held}"
    else:
        relay().run_once(now)

    def count(read_committed: bool) -> Counter[str]:
        c = broker.consumer(group + ("-rc" if read_committed else "-ru"), plans_topic, read_committed)
        try:
            msgs = c.poll_all()[0]
        finally:
            c.close()
        return Counter(
            f"{e.cluster_id}-{e.plan_seq}" for e in (PlanEvent.from_json(m.value) for m in msgs)
        )

    seen, unc = count(True), count(False)
    expected = {f"{e.cluster_id}-{e.plan_seq}" for e in plan_writer.committed}

    own_api = api is None
    if own_api:
        from hosted_ram_poc.usage_api import HttpUsageSink, UsageApiDouble

        api = UsageApiDouble()
        sink = HttpUsageSink(api.start())
    try:
        api.reset()
        relay().run_once(now + HOUR)  # heartbeat so the gate opens
        meter = ConsumerMeter(
            broker, sink, "hourly", "gate", H0, window_end, REGION,
            group=group + "-meter", plans_topic=plans_topic, progress_topic=progress_topic,
        )
        meter.step(now + HOUR)
        truth = sum(hourly_truth(plan_writer.committed, H0, window_end).values())
        billed = sum(float(r["usage_count"]) for r in api.records())
    finally:
        if own_api:
            sink.close()  # type: ignore[union-attr]
            api.stop()

    return RelayResult(
        fault=fault,
        relay_mode=relay_mode,
        committed_changes=len(expected),
        delivered=sum(seen.values()),
        dupes=sum(c - 1 for c in seen.values() if c > 1),
        gaps=len(expected - set(seen)),
        uncommitted_dupes=sum(c - 1 for c in unc.values() if c > 1),
        fenced=fenced,
        outbox_left=len(zk.children(OUTBOX_PATH)),
        billing_ok=abs(billed - truth) < 1e-6,
        notes=notes,
    )


def run_relay_matrix() -> list[RelayResult]:
    return [run_relay_fault(f, m) for f in RELAY_FAULTS for m in ("exactly_once", "at_least_once")]


# ---------------------------------------------------------------------------
# Rendering + Scala parity
# ---------------------------------------------------------------------------
def render_relay_matrix(rows: list[RelayResult]) -> str:
    lines = [
        f"{'fault':40} {'relay':14} {'changes':>7} {'seen':>5} {'dupes':>5} {'gaps':>4} "
        f"{'uncommitted-dupes':>17} {'fenced':>6} {'outbox':>6} {'billing':>7}  EO",
    ]
    for r in rows:
        lines.append(
            f"{r.fault:40} {r.relay_mode:14} {r.committed_changes:>7} {r.delivered:>5} "
            f"{r.dupes:>5} {r.gaps:>4} {r.uncommitted_dupes:>17} {str(r.fenced):>6} "
            f"{r.outbox_left:>6} {'ok' if r.billing_ok else 'WRONG':>7}  {'yes' if r.exactly_once else 'no':>3}"
            + (f"  {r.notes}" if r.notes else "")
        )
    return "\n".join(lines)


def render_billing_matrix(rows: list[RunResult]) -> str:
    configs = list(dict.fromkeys((r.mode, r.strategy) for r in rows))
    scenarios = list(dict.fromkeys(r.scenario for r in rows))
    cell = {(r.scenario, r.mode, r.strategy): r for r in rows}
    w = 14
    short = {"hourly": "hourly", "hybrid": "hybrid", "on_change": "on_chg"}
    head = f"{'scenario':30}" + "".join(
        f"{(short.get(m, m) + '/' + s.replace('gate_delta', 'gate+d'))[: w - 1]:>{w}}" for m, s in configs
    )
    lines = [head]
    for sc in scenarios:
        parts = []
        for m, s in configs:
            r = cell[(sc, m, s)]
            if r.ok:
                txt = "ok"
            elif r.only_deferred:
                txt = f"open{r.delta_gbh:+.1f}"
            else:
                txt = f"{r.delta_gbh:+.1f}"
                if not r.month_ok and abs(r.delta_gbh) < 1e-6:
                    txt = "month"
            if sc == "producer_dead" and r.alarm:
                txt += "+alarm"
            parts.append(f"{txt:>{w}}")
        lines.append(f"{sc:30}" + "".join(parts))
    lines.append("")
    lines.append(
        "cell = billed − truth GB-h at end of run; ok = exact; a signed number = wrong by that much; "
        "open = shortfall is only still-open segments (on-change posts them at the next change); "
        "month = month total wrong; +alarm = staleness alarm raised"
    )
    return "\n".join(lines)


def scala_parity(work_dir: Any) -> dict[str, Any]:
    """Hourly consumer-meter posts vs Scala capacity-meter on the happy seed: same ids + counts."""
    from pathlib import Path

    from hosted_ram_poc.meter import catch_up
    from hosted_ram_poc.seed import H0, H3, REGION, reset_db, seed_plans
    from hosted_ram_poc.usage_api import HttpUsageSink, UsageApiDouble

    con = reset_db(Path(work_dir))
    seed_plans(con)
    catch_up(con, REGION, H3, start_hour=H0)
    scala = {
        rid: float(c)
        for rid, c in con.execute("SELECT id, usage_count FROM usage_records").fetchall()
    }
    happy = next(s for s in billing_scenarios() if s.name == "happy")
    api = UsageApiDouble()
    sink = HttpUsageSink(api.start())
    try:
        run_billing(happy, "hourly", "gate", api, sink)
        mine = {r["id"]: float(r["usage_count"]) for r in api.records()}
    finally:
        sink.close()
        api.stop()
    mismatched = sorted(
        k for k in set(scala) | set(mine) if abs(scala.get(k, -1) - mine.get(k, -2)) > 1e-6
    )
    return {"scala_records": len(scala), "consumer_records": len(mine), "mismatched": mismatched}
