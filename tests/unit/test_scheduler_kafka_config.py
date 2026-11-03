from __future__ import annotations

import threading

from payment_mock.config import load_settings
from payment_mock.messaging.kafka_config import consumer_config, producer_config
from payment_mock.persistence.init_db import INDEXES, VALIDATORS
from payment_mock.scheduler import run_fixed_rate


def test_scheduler_runs_max_ticks_and_calls_on_stop():
    calls, stopped = [], []
    n = run_fixed_rate(calls.append, 0.01, threading.Event(), max_ticks=3, on_stop=lambda: stopped.append(1))
    assert n == 3 and calls == [1, 2, 3] and stopped == [1]


def test_scheduler_survives_failing_tick_and_stops_on_event():
    stop = threading.Event()
    seen = []

    def tick(n):
        seen.append(n)
        if n == 2:
            stop.set()
        raise RuntimeError("boom")

    run_fixed_rate(tick, 0.01, stop)
    assert seen == [1, 2]


def test_producer_config_is_idempotent_acks_all():
    cfg = producer_config(load_settings())
    assert cfg["acks"] == "all" and cfg["enable.idempotence"] is True and cfg["linger.ms"] == 0
    assert cfg["security.protocol"] == "PLAINTEXT" and "sasl.mechanism" not in cfg


def test_lightsail_settings_only_need_config(monkeypatch):
    monkeypatch.setenv("MOCK__KAFKA__BOOTSTRAP_SERVERS", "kafka.example:9093")
    monkeypatch.setenv("MOCK__KAFKA__SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("MOCK__KAFKA__SASL_USERNAME", "payment-mock")
    monkeypatch.setenv("MOCK__KAFKA__SASL_PASSWORD", "s3cret")
    monkeypatch.setenv("MOCK__KAFKA__SSL_CA_LOCATION", "/run/secrets/ca.pem")
    s = load_settings()
    for cfg in (producer_config(s), consumer_config(s)):
        assert cfg["bootstrap.servers"] == "kafka.example:9093" and cfg["security.protocol"] == "SASL_SSL"
        assert cfg["sasl.mechanism"] == "SCRAM-SHA-512" and cfg["sasl.username"] == "payment-mock"
        assert cfg["sasl.password"] == "s3cret" and cfg["ssl.ca.location"] == "/run/secrets/ca.pem"


def test_consumer_config_manual_commit_static_membership():
    cfg = consumer_config(load_settings())
    assert cfg["enable.auto.commit"] is False and cfg["group.id"] == "payment-mock-status"
    assert cfg["group.instance.id"] == "mock-1" and cfg["partition.assignment.strategy"] == "cooperative-sticky"


def test_init_db_definitions_cover_every_runtime_collection():
    names = {"payments", "outbox", "batches", "generation_requests", "processed_events", "orphan_statuses", "counters"}
    assert names <= set(VALIDATORS)
    assert {c for c, _, _ in INDEXES} >= names - {"counters"}
    uniq = {o.get("name") for c, _, o in INDEXES if o.get("unique")}
    assert {"uq_source_txn_ref", "uq_consumer_event"} <= uniq
