"""Same outbox experiment against real ZooKeeper + Kafka (testcontainers).

Run: ``uv sync --extra integration && uv run pytest -m integration``.
"""

from __future__ import annotations

import shutil
import uuid

import pytest

pytestmark = pytest.mark.integration

pytest.importorskip("kazoo")
pytest.importorskip("confluent_kafka")
pytest.importorskip("testcontainers")

from hosted_ram_poc.outbox import (  # noqa: E402
    RELAY_FAULTS,
    Backends,
    billing_scenarios,
    run_billing,
    run_relay_fault,
)
from hosted_ram_poc.outbox_real import KafkaBroker, KazooZk  # noqa: E402
from hosted_ram_poc.usage_api import HttpUsageSink, UsageApiDouble  # noqa: E402

KAFKA_IMAGE = "confluentinc/cp-kafka:7.5.0"
ZK_IMAGE = "zookeeper:3.9"


def _docker_ok() -> bool:
    if shutil.which("docker") is None:
        return False
    try:
        import docker

        docker.from_env().ping()
    except Exception:  # noqa: BLE001
        return False
    return True


@pytest.fixture(scope="module")
def infra():
    if not _docker_ok():
        pytest.skip("Docker not available")
    from testcontainers.community.kafka import KafkaContainer
    from testcontainers.core.container import DockerContainer

    kafka = (
        KafkaContainer(image=KAFKA_IMAGE)
        .with_kraft()
        .with_env("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
        .with_env("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
        .with_env("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
    )
    zk = DockerContainer(ZK_IMAGE).with_exposed_ports(2181)
    with kafka, zk:
        zk_hosts = f"{zk.get_container_host_ip()}:{zk.get_exposed_port(2181)}"
        yield kafka, zk_hosts


@pytest.fixture
def backends(infra):
    kafka, zk_hosts = infra
    tag = uuid.uuid4().hex[:8]
    broker = KafkaBroker(kafka.get_bootstrap_server())
    plans, progress = f"plans-{tag}", f"relay-progress-{tag}"
    broker.create_topics(plans, progress)
    zk = KazooZk(zk_hosts, chroot=f"/t-{tag}")
    container = kafka.get_wrapped_container()

    def set_broker_down(down: bool) -> None:
        if down:
            container.pause()
        else:
            container.unpause()
            broker.wait_until_available()

    be = Backends(
        zk=zk,
        broker=broker,
        set_broker_down=set_broker_down,
        plans_topic=plans,
        progress_topic=progress,
        transactional_id_prefix=f"relay-{tag}",
        group=f"billing-{tag}",
    )
    try:
        yield be
    finally:
        if container.status == "paused":
            container.unpause()
        broker.close()
        zk.close()


@pytest.fixture(scope="module")
def usage_api():
    api = UsageApiDouble()
    sink = HttpUsageSink(api.start())
    yield api, sink
    sink.close()
    api.stop()


@pytest.mark.parametrize("fault", RELAY_FAULTS)
def test_exactly_once_relay_on_real_zk_and_kafka(backends, usage_api, fault):
    api, sink = usage_api
    r = run_relay_fault(fault, "exactly_once", backends=backends, api=api, sink=sink)
    assert r.exactly_once, r
    assert r.outbox_left == 0, r
    assert r.billing_ok, r
    if fault == "zombie_relay":
        assert r.fenced
    if fault == "relay_crash_before_commit":
        assert r.uncommitted_dupes > 0  # the aborted txn is on the log, read_committed hides it


def test_at_least_once_baseline_duplicates_on_real_kafka(backends, usage_api):
    api, sink = usage_api
    r = run_relay_fault(
        "relay_crash_after_commit_before_delete", "at_least_once", backends=backends, api=api, sink=sink
    )
    assert r.dupes == 1 and r.gaps == 0
    assert r.billing_ok  # usage-api dedupes the deterministic hourly ids


@pytest.mark.parametrize("scenario", ["happy", "consumer_crash_before_commit", "broker_outage"])
def test_hourly_gated_billing_on_real_zk_and_kafka(backends, usage_api, scenario):
    api, sink = usage_api
    scn = next(s for s in billing_scenarios() if s.name == scenario)
    r = run_billing(scn, "hourly", "gate", api, sink, backends)
    assert r.ok, r
    if scenario == "consumer_crash_before_commit":
        assert api.stats["duplicate"] > 0
