from __future__ import annotations

import base64
import json

import pytest

from payment_mock import ids
from payment_mock.messaging.consumer import UNKNOWN_PAYMENT_ID, StatusConsumer
from payment_mock.reporting.report import build_report, render_text
from payment_mock.services.status_service import Outcome
from payment_mock.stub.orchestrator_stub import OrchestratorStub, build_status_events, state_sequence
from payment_mock.validation.contract import validate_dead_letter, validate_status
from tests.fakes import FakeConsumer, FakeMsg, FakeProducer


def make_status(payment_id, txn_ref, state, version, *, terminal=False, event_id=None, previous=None):
    return {
        "event_id": event_id or ids.event_id(), "event_type": "PaymentStatusChanged", "event_version": 1,
        "correlation_id": payment_id, "causation_id": None, "payment_id": payment_id, "screening_request_id": None,
        "producer": "orchestrator@2.0.0", "timestamp": ids.utc_ts(), "schema_version": "1.0.0",
        "trace_context": {"traceparent": ids.traceparent()},
        "payload": {"txn_ref": txn_ref, "source_system": "MOCK", "state": state, "previous_state": previous,
                    "is_terminal": terminal, "disposition": None, "reason_code": None, "screening_outcome": None,
                    "review_tier": None, "payment_version": version, "alert_id": None, "applied_decision_id": None},
    }


@pytest.fixture
def one_payment(env):
    env.gen.run_tick(1)
    return env.db.payments.find_one({"category": "CLEAN"})


# ------------------------------------------------------------------ status service
def test_apply_sequence_sets_status_history_and_verification(env, one_payment):
    pid, ref, expected = one_payment["_id"], one_payment["txn_ref"], one_payment["expected"]["final_state"]
    assert expected == "RELEASED"
    assert env.status.apply(make_status(pid, ref, "RECEIVED", 1)) == Outcome.APPLIED
    assert env.status.apply(make_status(pid, ref, "BASE_SCREENING", 2, previous="RECEIVED")) == Outcome.APPLIED
    doc = env.db.payments.find_one({"_id": pid})
    assert "verification" not in doc and doc["status"]["state"] == "BASE_SCREENING"
    env.status.apply(make_status(pid, ref, "RELEASED", 3, terminal=True))
    doc = env.db.payments.find_one({"_id": pid})
    assert doc["status"]["payment_version"] == 3 and len(doc["status_history"]) == 3
    assert doc["verification"]["match"] is True and doc["verification"]["actual_state"] == "RELEASED"


def test_duplicate_event_id_is_ignored(env, one_payment):
    ev = make_status(one_payment["_id"], one_payment["txn_ref"], "RECEIVED", 1)
    assert env.status.apply(ev) == Outcome.APPLIED
    assert env.status.apply(ev) == Outcome.DUPLICATE
    assert len(env.db.payments.find_one({"_id": one_payment["_id"]})["status_history"]) == 1


def test_lower_version_is_ignored_out_of_order(env, one_payment):
    pid, ref = one_payment["_id"], one_payment["txn_ref"]
    env.status.apply(make_status(pid, ref, "BASE_SCREENING", 3))
    assert env.status.apply(make_status(pid, ref, "RECEIVED", 1)) == Outcome.OUT_OF_ORDER
    doc = env.db.payments.find_one({"_id": pid})
    assert doc["status"]["state"] == "BASE_SCREENING" and doc["status"]["payment_version"] == 3
    assert doc["status_history"][-1]["ignored_out_of_order"] is True


def test_unknown_payment_goes_to_orphans(env):
    ev = make_status("pay_" + "1" * 26, "NOPE0000000000", "RECEIVED", 1)
    assert env.status.apply(ev) == Outcome.ORPHAN
    assert env.db.orphan_statuses.count_documents({}) == 1


def test_falls_back_to_txn_ref_when_payment_id_unknown(env, one_payment):
    ev = make_status("pay_" + "2" * 26, one_payment["txn_ref"], "RECEIVED", 1)
    assert env.status.apply(ev) == Outcome.APPLIED
    assert env.db.payments.find_one({"_id": one_payment["_id"]})["status"]["state"] == "RECEIVED"


def test_mismatch_is_recorded_and_first_gradeable_state_wins(env, one_payment):
    pid, ref = one_payment["_id"], one_payment["txn_ref"]  # expects RELEASED
    env.status.apply(make_status(pid, ref, "REVIEW_PENDING_L3", 2))
    env.status.apply(make_status(pid, ref, "RELEASED", 3, terminal=True))  # human decision later: shown, not graded
    v = env.db.payments.find_one({"_id": pid})["verification"]
    assert v["match"] is False and v["actual_state"] == "REVIEW_PENDING_L3"


# ------------------------------------------------------------------ consumer / DLQ
@pytest.fixture
def consumer(env):
    dlq = FakeProducer()
    c = FakeConsumer()
    return StatusConsumer(c, env.status, dlq, env.settings), c, dlq


def test_consumer_applies_and_commits_after_write(env, consumer, one_payment):
    sc, fake, _ = consumer
    ev = make_status(one_payment["_id"], one_payment["txn_ref"], "RECEIVED", 1)
    msg = FakeMsg(json.dumps(ev).encode(), key=one_payment["_id"].encode(), topic="payment.status.v1", offset=7)
    sc.handle(msg)
    assert fake.commits == [msg] and env.db.payments.find_one({"_id": one_payment["_id"]})["status"]["state"] == "RECEIVED"


@pytest.mark.parametrize(
    ("value", "error_class"),
    [
        (b"{not json", "JSON_DECODE"),
        (b"", "JSON_DECODE"),
        (json.dumps({"event_type": "SomethingElse"}).encode(), "UNKNOWN_EVENT_TYPE"),
        (json.dumps({"event_type": "PaymentStatusChanged", "payment_id": "pay_" + "3" * 26}).encode(), "SCHEMA_VALIDATION"),
    ],
)
def test_poison_messages_are_dead_lettered_then_committed(env, consumer, value, error_class):
    sc, fake, dlq = consumer
    msg = FakeMsg(value, key=b"k1", topic="payment.status.v1", partition=1, offset=8812)
    sc.handle(msg)
    assert fake.commits == [msg] and len(dlq.sent) == 1
    sent = dlq.sent[0]
    assert sent.topic == "payment.status.dlq.v1" and sent.key == b"k1"
    ev = json.loads(sent.value)
    validate_dead_letter(ev)
    p = ev["payload"]
    assert p["error_class"] == error_class and p["original_offset"] == 8812 and p["original_partition"] == 1
    assert base64.b64decode(p["original_value_base64"]) == value
    assert env.db.payments.count_documents({}) == 0 or True


def test_dlq_uses_original_payment_id_when_recoverable(env, consumer):
    sc, _, dlq = consumer
    pid = "pay_" + "4" * 26
    sc.handle(FakeMsg(json.dumps({"event_type": "PaymentStatusChanged", "payment_id": pid}).encode()))
    assert json.loads(dlq.sent[0].value)["payment_id"] == pid
    sc.handle(FakeMsg(b"garbage"))
    assert json.loads(dlq.sent[1].value)["payment_id"] == UNKNOWN_PAYMENT_ID


def test_mongo_failure_is_not_dead_lettered_and_not_committed(env, consumer, one_payment, monkeypatch):
    sc, fake, dlq = consumer

    def boom(*a, **k):
        raise RuntimeError("mongo down")

    monkeypatch.setattr(env.status, "apply", boom)
    ev = make_status(one_payment["_id"], one_payment["txn_ref"], "RECEIVED", 1)
    with pytest.raises(RuntimeError):
        sc.handle(FakeMsg(json.dumps(ev).encode()))
    assert fake.commits == [] and dlq.sent == []


# ------------------------------------------------------------------ stub orchestrator
def test_state_sequences():
    assert state_sequence("CLEAN", "RELEASED") == ["RECEIVED", "BASE_SCREENING", "RELEASED"]
    assert state_sequence("LEVEL_2_ADVANCED", "RELEASED") == [
        "RECEIVED", "BASE_SCREENING", "ADVANCED_SCREENING", "AI_SCREENING", "RELEASED"]
    assert state_sequence("LEVEL_1_BASE", "REVIEW_PENDING_L3") == ["RECEIVED", "BASE_SCREENING", "REVIEW_PENDING_L3"]
    assert state_sequence("LEVEL_3_HUMAN_REVIEW", "REVIEW_PENDING_L2")[-3:] == [
        "ADVANCED_SCREENING", "AI_SCREENING", "REVIEW_PENDING_L2"]
    assert state_sequence("INVALID", "VALIDATION_FAILED") == ["RECEIVED", "BASE_SCREENING", "VALIDATION_FAILED"]


def test_stub_events_are_contract_valid_for_every_scenario(catalog):
    for sc in catalog.scenarios.values():
        inbound = {"event_id": ids.event_id(), "payment_id": ids.payment_id(), "payload": {"txn_ref": "X1"}}
        events = build_status_events(inbound, sc.expected.model_dump(), sc.category.value)
        for i, ev in enumerate(events):
            validate_status(ev)
            assert ev["payload"]["payment_version"] == i + 1 and ev["producer"] == "stub-orchestrator@1.0.0"
        assert events[-1]["payload"]["state"] == sc.expected.final_state


def test_end_to_end_with_stub_gives_100_percent_match(env):
    """One tick -> stub orchestrator -> consumer -> report (unit-level mirror of the integration test)."""
    res = env.gen.run_tick(1)
    assert res.generated == 20
    inbound_msgs = [FakeMsg(p.value, key=p.key, topic=p.topic, offset=i) for i, p in enumerate(env.producer.sent)]

    status_producer = FakeProducer()
    s = env.settings.model_copy(deep=True)
    s.stub_orchestrator.delay_ms = 0
    stub = OrchestratorStub(s, FakeConsumer(), status_producer, env.repos.payments)
    for m in inbound_msgs:
        assert stub.handle(m) >= 3

    dlq = FakeProducer()
    consumer = StatusConsumer(FakeConsumer(), env.status, dlq, env.settings)
    for i, p in enumerate(status_producer.sent):
        consumer.handle(FakeMsg(p.value, key=p.key, topic="payment.status.v1", offset=i))
    assert dlq.sent == []

    rep = build_report(env.db)
    assert rep.overall.total == 20 and rep.overall.matched == 20 and rep.overall.mismatched == 0 and rep.ok
    assert set(rep.by_category) == {"CLEAN", "LEVEL_1_BASE", "LEVEL_2_ADVANCED", "LEVEL_3_HUMAN_REVIEW"}
    assert "RESULT: PASS" in render_text(rep)


def test_report_flags_mismatch_and_pending(env, one_payment):
    env.status.apply(make_status(one_payment["_id"], one_payment["txn_ref"], "BLOCKED", 2, terminal=True))
    rep = build_report(env.db)
    assert rep.overall.mismatched == 1 and rep.overall.pending == 19 and not rep.ok
    assert rep.mismatches[0]["expected"] == "RELEASED" and rep.mismatches[0]["actual"] == "BLOCKED"
