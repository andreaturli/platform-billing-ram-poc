"""Real backends for the outbox experiment: kazoo (ZooKeeper) and confluent-kafka.

They implement the same small protocols as ``outbox.SimZk`` and ``outbox.SimBroker``, so
the ``PlanWriter``, ``Relay`` and ``ConsumerMeter`` code runs unchanged against Docker
ZK + Kafka. Install with ``uv sync --extra integration``.
"""

from __future__ import annotations

import time
import uuid
from typing import Any

from hosted_ram_poc.outbox import (
    BadVersion,
    BrokerUnavailable,
    ConnectionLoss,
    Msg,
    NodeExists,
    NoNode,
    ProducerFenced,
)

OP_TIMEOUT_S = 3.0
# init_transactions may wait for the coordinator to abort a fenced predecessor's open txn.
INIT_TIMEOUT_S = 10.0


# ---------------------------------------------------------------------------
# ZooKeeper
# ---------------------------------------------------------------------------
class KazooZk:
    def __init__(self, hosts: str, *, chroot: str | None = None) -> None:
        from kazoo.client import KazooClient

        if chroot:
            boot = KazooClient(hosts=hosts, timeout=10)
            boot.start(timeout=30)
            boot.ensure_path(chroot)
            boot.stop()
            boot.close()
            hosts = hosts + chroot
        self.client = KazooClient(hosts=hosts, timeout=10)
        self.client.start(timeout=30)

    def close(self) -> None:
        self.client.stop()
        self.client.close()

    def ensure_path(self, path: str) -> None:
        self.client.ensure_path(path)

    def get(self, path: str) -> tuple[bytes, int] | None:
        from kazoo.exceptions import NoNodeError

        try:
            data, stat = self.client.get(path)
        except NoNodeError:
            return None
        return data, stat.version

    def multi(self, ops: list[tuple]) -> None:
        from kazoo import exceptions as kz

        t = self.client.transaction()
        for op in ops:
            if op[0] == "check":
                t.check(op[1], op[2])
            elif op[0] == "create":
                t.create(op[1], op[2], sequence=bool(op[3]))
            elif op[0] == "set":
                t.set_data(op[1], op[2], op[3])
            else:
                raise ValueError(op[0])
        try:
            results = t.commit()
        except kz.ConnectionLoss as exc:
            raise ConnectionLoss(str(exc)) from exc
        for r in results:
            if isinstance(r, kz.RolledBackError) or not isinstance(r, Exception):
                continue
            if isinstance(r, kz.NodeExistsError):
                raise NodeExists(str(r))
            if isinstance(r, kz.BadVersionError):
                raise BadVersion(str(r))
            if isinstance(r, kz.NoNodeError):
                raise NoNode(str(r))
            raise r

    def children(self, path: str) -> list[str]:
        from kazoo.exceptions import NoNodeError

        try:
            return sorted(self.client.get_children(path))
        except NoNodeError:
            return []

    def delete(self, path: str) -> None:
        from kazoo.exceptions import NoNodeError

        try:
            self.client.delete(path)
        except NoNodeError:
            pass


# ---------------------------------------------------------------------------
# Kafka
# ---------------------------------------------------------------------------
def _map_kafka_error(exc: Exception) -> Exception:
    from confluent_kafka import KafkaError

    err = exc.args[0] if exc.args and isinstance(exc.args[0], KafkaError) else None
    fenced_codes = {
        getattr(KafkaError, name)
        for name in ("_FENCED", "PRODUCER_FENCED", "INVALID_PRODUCER_EPOCH")
        if hasattr(KafkaError, name)
    }
    if err is not None and (err.code() in fenced_codes or "fenced" in err.str().lower()):
        return ProducerFenced(err.str())
    return BrokerUnavailable(str(exc))


class KafkaTxProducer:
    def __init__(self, conf: dict[str, Any], transactional_id: str) -> None:
        from confluent_kafka import Producer

        self._p = Producer(
            {
                **conf,
                "transactional.id": transactional_id,
                "enable.idempotence": True,
                "transaction.timeout.ms": 60000,
                "message.timeout.ms": 10000,
            }
        )

    def _call(self, fn: Any, *args: Any) -> Any:
        from confluent_kafka import KafkaException

        try:
            return fn(*args)
        except KafkaException as exc:
            raise _map_kafka_error(exc) from exc

    def init_transactions(self) -> None:
        self._call(self._p.init_transactions, INIT_TIMEOUT_S)

    def begin(self) -> None:
        self._call(self._p.begin_transaction)

    def produce(self, topic: str, key: str, value: bytes, headers: dict[str, str]) -> None:
        self._call(lambda: self._p.produce(topic, key=key, value=value, headers=list(headers.items())))
        self._p.poll(0)

    def flush(self) -> None:
        if self._p.flush(OP_TIMEOUT_S) > 0:
            raise BrokerUnavailable("transactional records not acked")

    def commit(self) -> None:
        self._call(self._p.commit_transaction, OP_TIMEOUT_S)

    def abort(self) -> None:
        self._call(self._p.abort_transaction, OP_TIMEOUT_S)


class KafkaIdempotentProducer:
    def __init__(self, conf: dict[str, Any]) -> None:
        from confluent_kafka import Producer

        self._p = Producer({**conf, "enable.idempotence": True, "message.timeout.ms": 10000})

    def produce(self, topic: str, key: str, value: bytes, headers: dict[str, str]) -> None:
        errors: list[Any] = []
        self._p.produce(
            topic,
            key=key,
            value=value,
            headers=list(headers.items()),
            on_delivery=lambda err, _msg: errors.append(err) if err else None,
        )
        if self._p.flush(OP_TIMEOUT_S) > 0 or errors:
            self._p.purge()
            raise BrokerUnavailable(f"not acked: {errors}")


class _Reader:
    """Single-partition reader that drains to the committed end (LSO for read_committed)."""

    def __init__(
        self,
        conf: dict[str, Any],
        topic: str,
        *,
        group: str | None,
        read_committed: bool,
    ) -> None:
        from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition

        self.topic = topic
        self._group = group is not None
        self._c = Consumer(
            {
                **conf,
                "group.id": group or f"reader-{uuid.uuid4()}",
                "enable.auto.commit": False,
                "enable.partition.eof": True,
                "auto.offset.reset": "earliest",
                "isolation.level": "read_committed" if read_committed else "read_uncommitted",
            }
        )
        self._tp = TopicPartition(topic, 0)
        start = OFFSET_BEGINNING
        if self._group:
            try:
                committed = self._c.committed([self._tp], timeout=OP_TIMEOUT_S)[0].offset
            except Exception as exc:  # noqa: BLE001
                self._c.close()
                raise BrokerUnavailable(str(exc)) from exc
            if committed >= 0:
                start = committed
        self._start = max(start, 0)
        self._c.assign([TopicPartition(topic, 0, start)])
        self._unavailable = False

    def drain(self, max_wait_s: float = 2.0) -> tuple[list[Msg], bool]:
        from confluent_kafka import KafkaError, KafkaException

        try:
            _lo, hi = self._c.get_watermark_offsets(self._tp, timeout=OP_TIMEOUT_S, cached=False)
        except KafkaException as exc:
            self._unavailable = True
            raise BrokerUnavailable(str(exc)) from exc
        self._unavailable = False
        out: list[Msg] = []
        deadline = time.monotonic() + max_wait_s
        while True:
            pos = self._c.position([self._tp])[0].offset
            if (pos if pos >= 0 else self._start) >= hi:
                return out, True
            m = self._c.poll(0.2)
            if m is not None:
                if m.error():
                    if m.error().code() == KafkaError._PARTITION_EOF:
                        return out, True
                    raise BrokerUnavailable(m.error().str())
                headers = {k: (v.decode() if isinstance(v, bytes) else v) for k, v in (m.headers() or [])}
                out.append(Msg(m.key().decode() if m.key() else "", m.value(), headers))
            if time.monotonic() > deadline:
                return out, False

    def commit(self) -> None:
        from confluent_kafka import KafkaError, KafkaException

        if self._unavailable:
            raise BrokerUnavailable("last poll failed")
        try:
            self._c.commit(asynchronous=False)
        except KafkaException as exc:
            if exc.args and exc.args[0].code() == KafkaError._NO_OFFSET:
                return
            raise BrokerUnavailable(str(exc)) from exc

    def close(self) -> None:
        self._c.close()


class KafkaGroupConsumer:
    def __init__(self, conf: dict[str, Any], group: str, topic: str, read_committed: bool) -> None:
        self._r = _Reader(conf, topic, group=group, read_committed=read_committed)

    def poll_all(self) -> tuple[list[Msg], bool]:
        return self._r.drain()

    def commit(self) -> None:
        self._r.commit()

    def close(self) -> None:
        self._r.close()


class KafkaBroker:
    def __init__(self, bootstrap: str) -> None:
        self.conf: dict[str, Any] = {
            "bootstrap.servers": bootstrap,
            "socket.timeout.ms": 3000,
            "socket.connection.setup.timeout.ms": 3000,
            "reconnect.backoff.max.ms": 500,
        }
        self._latest: dict[str, tuple[_Reader, dict[str, bytes]]] = {}

    def create_topics(self, plans_topic: str, progress_topic: str) -> None:
        from confluent_kafka.admin import AdminClient, NewTopic

        admin = AdminClient({"bootstrap.servers": self.conf["bootstrap.servers"]})
        futures = admin.create_topics(
            [
                NewTopic(plans_topic, num_partitions=1, replication_factor=1),
                NewTopic(
                    progress_topic,
                    num_partitions=1,
                    replication_factor=1,
                    config={"cleanup.policy": "compact"},
                ),
            ]
        )
        for f in futures.values():
            f.result(timeout=30)

    def wait_until_available(self, timeout_s: float = 60.0) -> None:
        from confluent_kafka.admin import AdminClient

        admin = AdminClient({"bootstrap.servers": self.conf["bootstrap.servers"]})
        deadline = time.monotonic() + timeout_s
        while True:
            try:
                admin.list_topics(timeout=2)
                return
            except Exception:  # noqa: BLE001
                if time.monotonic() > deadline:
                    raise

    def transactional_producer(self, transactional_id: str) -> KafkaTxProducer:
        return KafkaTxProducer(self.conf, transactional_id)

    def idempotent_producer(self) -> KafkaIdempotentProducer:
        return KafkaIdempotentProducer(self.conf)

    def read_latest(self, topic: str, key: str) -> bytes | None:
        if topic not in self._latest:
            self._latest[topic] = (_Reader(self.conf, topic, group=None, read_committed=True), {})
        reader, latest = self._latest[topic]
        try:
            msgs, _ = reader.drain(max_wait_s=1.0)
        except BrokerUnavailable:
            # Same stale-metadata issue as the group consumer: rebuild on the next call.
            del self._latest[topic]
            reader.close()
            raise
        for m in msgs:
            latest[m.key] = m.value
        return latest.get(key)

    def consumer(self, group: str, topic: str, read_committed: bool = True) -> KafkaGroupConsumer:
        return KafkaGroupConsumer(self.conf, group, topic, read_committed)

    def close(self) -> None:
        for reader, _ in self._latest.values():
            reader.close()
        self._latest.clear()
