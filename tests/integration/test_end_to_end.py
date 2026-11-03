"""End-to-end against real Kafka + a Mongo replica set (testcontainers). Run with: pytest -m integration

NOTE: written against the testcontainers API but not executed in the authoring environment (no Docker daemon).
"""
from __future__ import annotations

import json
import threading
import time

import pytest

pytestmark = pytest.mark.integration

docker = pytest.importorskip("docker")
try:
    docker.from_env().ping()
except Exception:  # noqa: BLE001
    pytest.skip("Docker daemon not available", allow_module_level=True)

from confluent_kafka import Consumer, Producer  # noqa: E402
from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402
from pymongo import MongoClient  # noqa: E402
from testcontainers.core.container import DockerContainer  # noqa: E402
from testcontainers.core.waiting_utils import wait_for_logs  # noqa: E402
from testcontainers.kafka import KafkaContainer  # noqa: E402

from payment_mock.config import load_settings  # noqa: E402
from payment_mock.messaging.outbox_relay import OutboxRelay  # noqa: E402
from payment_mock.persistence.repositories import CatalogRepository  # noqa: E402
from payment_mock.reporting.report import build_report  # noqa: E402
from payment_mock.runtime import (  # noqa: E402
    Repos,
    bootstrap,
    build_generation_service,
    build_publisher,
    build_status_consumer,
    build_stub,
)


@pytest.fixture(scope="module")
def kafka():
    with KafkaContainer("confluentinc/cp-kafka:7.7.1") as k:
        admin = AdminClient({"bootstrap.servers": k.get_bootstrap_server()})
        for t, p in (("payments.inbound.v1", 3), ("payment.status.v1", 3), ("payment.status.dlq.v1", 1)):
            for f in admin.create_topics([NewTopic(t, p, 1)]).values():
                f.result()
        yield k.get_bootstrap_server()


@pytest.fixture(scope="module")
def mongo_uri():
    c = DockerContainer("mongo:8.2").with_command("--replSet rs0 --bind_ip_all").with_exposed_ports(27017)
    with c:
        wait_for_logs(c, "Waiting for connections")
        host, port = c.get_container_host_ip(), c.get_exposed_port(27017)
        client = MongoClient(f"mongodb://{host}:{port}/?directConnection=true")
        client.admin.command("replSetInitiate", {"_id": "rs0", "members": [{"_id": 0, "host": f"{host}:{port}"}]})
        for _ in range(60):
            if client.admin.command("hello").get("isWritablePrimary"):
                break
            time.sleep(0.5)
        yield f"mongodb://{host}:{port}/?replicaSet=rs0&directConnection=true"


def settings_for(kafka, mongo_uri, db: str):
    return load_settings(
        kafka={"bootstrap_servers": kafka}, mongo={"uri": mongo_uri, "database": db},
        consumer={"group_id": f"g-{db}"}, outbox={"stale_after_seconds": 0},
        stub_orchestrator={"enabled": True, "delay_ms": 0}, generation={"random_seed": 1},
    )


def topic_events(kafka: str, topic: str, group: str, expect: int, timeout: float = 30):
    c = Consumer({"bootstrap.servers": kafka, "group.id": group, "auto.offset.reset": "earliest"})
    c.subscribe([topic])
    out, end = [], time.time() + timeout
    while len(out) < expect and time.time() < end:
        m = c.poll(1.0)
        if m is not None and not m.error():
            out.append(json.loads(m.value()))
    c.close()
    return out


def test_one_tick_with_stub_orchestrator_matches_100_percent(kafka, mongo_uri):
    s = settings_for(kafka, mongo_uri, "it_tick")
    client = MongoClient(s.mongo.uri, tz_aware=True)
    db = client[s.mongo.database]
    catalog = bootstrap(db)
    repos = Repos.for_db(db)
    gen = build_generation_service(s, client, db, catalog, repos, build_publisher(s, repos))
    res = gen.run_tick(1)
    assert res.generated == 20 and res.published == 20
    assert len(topic_events(kafka, "payments.inbound.v1", "it-check-1", 20)) >= 20

    stop = threading.Event()
    stub = build_stub(s, repos)
    consumer = build_status_consumer(s, client, repos)
    threads = [threading.Thread(target=stub.run, args=(stop,), daemon=True),
               threading.Thread(target=consumer.run, args=(stop,), daemon=True)]
    for t in threads:
        t.start()
    end = time.time() + 60
    while time.time() < end and build_report(db).overall.pending:
        time.sleep(1)
    stop.set()
    rep = build_report(db)
    assert rep.overall.total == 20 and rep.overall.matched == 20 and rep.ok


def test_crash_after_commit_before_publish_is_recovered(kafka, mongo_uri):
    s = settings_for(kafka, mongo_uri, "it_crash")
    client = MongoClient(s.mongo.uri, tz_aware=True)
    db = client[s.mongo.database]
    catalog = bootstrap(db)
    repos = Repos.for_db(db)
    gen = build_generation_service(s, client, db, catalog, repos, publisher=None)  # "crash": commit, no publish
    gen.run_tick(1)
    assert repos.outbox.count("PENDING") == 20
    relay = OutboxRelay(repos.outbox, build_publisher(s, repos), s.outbox)
    assert relay.relay_once() == 20
    events = topic_events(kafka, "payments.inbound.v1", "it-check-2", 20)
    mine = {d["_id"] for d in db.payments.find({}, {"_id": 1})}
    assert len({e["payment_id"] for e in events if e["payment_id"] in mine}) == 20
    assert CatalogRepository(db).load().scenarios  # sanity: seed present
    Producer({"bootstrap.servers": kafka}).flush(1)
