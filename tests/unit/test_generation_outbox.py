from __future__ import annotations

from collections import Counter

from payment_mock.messaging.outbox_relay import OutboxRelay
from payment_mock.messaging.producer import KafkaPublisher
from payment_mock.validation.contract import validate_inbound
from tests.fakes import FakeProducer


def test_seed_is_idempotent(env):
    counts = env.repos.catalog.seed(__import__("payment_mock.runtime", fromlist=["SEED_DIR"]).SEED_DIR)
    assert counts["scenarios"] == 21
    assert env.db.scenarios.count_documents({}) == 21 and env.db.parties.count_documents({}) == 23


def test_one_tick_generates_20_valid_published_payments(env):
    res = env.gen.run_tick(1)
    assert res.generated == 20 and res.published == 20 and res.failed_validation == 0 and not res.errors
    assert env.db.payments.count_documents({}) == 20 and env.db.outbox.count_documents({"status": "PUBLISHED"}) == 20
    events = env.producer.events("payments.inbound.v1")
    assert len(events) == 20
    for ev in events:
        validate_inbound(ev)
    # round-robin: per format 2 clean + one of each level
    for fmt, cats in res.planned.items():
        assert cats == {"CLEAN": 2, "LEVEL_1_BASE": 1, "LEVEL_2_ADVANCED": 1, "LEVEL_3_HUMAN_REVIEW": 1}, fmt
    # Kafka key is payment_id; labels stay in Mongo only
    for sent in env.producer.sent:
        ev = __import__("json").loads(sent.value)
        assert sent.key.decode() == ev["payment_id"]
        assert not ({"scenario_id", "category", "expected"} & set(ev["payload"]))
    doc = env.db.payments.find_one({})
    assert doc["scenario_id"].startswith("SC-") and doc["expected"]["final_state"] and doc["publish"]["status"] == "PUBLISHED"
    batch = env.db.batches.find_one({"_id": res.batch_id})
    assert batch["generated"] == 20 and batch["finished_at"] is not None and batch["trigger"] == "SCHEDULE"


def test_restart_creates_no_duplicate_txn_ref(env):
    env.gen.run_tick(1)
    gen2 = env.new_generation_service()  # fresh process, same database
    gen2.run_tick(1)
    refs = [d["txn_ref"] for d in env.db.payments.find({})]
    assert len(refs) == 40 and len(set(refs)) == 40


def test_include_invalid_sends_failing_payment(env):
    s = env.settings.model_copy(deep=True)
    s.generation.include_invalid = True
    s.generation.round_robin_plan = ["INVALID"]
    s.generation.formats = ["NEFT", "RTGS", "MT103", "PACS008"]
    gen = env.new_generation_service(s)
    res = gen.run_tick(1)
    assert res.generated == 20 and res.failed_validation == 0
    docs = list(env.db.payments.find({}))
    assert all(d["validation"]["status"] == "INVALID" and d["validation"]["issues"] for d in docs)
    assert {d["expected"]["expected_issue_code"] for d in docs} <= {i["code"] for d in docs for i in d["validation"]["issues"]}


def test_invalid_scenarios_not_generated_by_default(env):
    env.gen.run_tick(1)
    assert env.db.payments.count_documents({"category": "INVALID"}) == 0


def test_duplicate_rate_republishes_same_event(env):
    s = env.settings.model_copy(deep=True)
    s.generation.duplicate_rate = 1.0
    s.generation.formats = ["NEFT"]
    gen = env.new_generation_service(s)
    res = gen.run_tick(1)
    sent = env.producer.events("payments.inbound.v1")
    assert len(sent) == 10 and res.generated == 5
    by_pid = Counter(e["event_id"] for e in sent)
    assert set(by_pid.values()) == {2}
    assert env.db.payments.count_documents({"duplicate_sent": True}) == 5
    assert env.db.payments.count_documents({}) == 5  # one payment document per txn_ref


def test_publish_failure_leaves_pending_and_relay_publishes_once(env):
    producer = FakeProducer(fail=True)
    publisher = KafkaPublisher(producer, env.repos.outbox, env.repos.payments)
    s = env.settings.model_copy(deep=True)
    s.generation.formats = ["NEFT"]
    gen = env.new_generation_service(s, publisher)
    res = gen.run_tick(1)
    assert res.generated == 5 and res.published == 0
    assert env.repos.outbox.count("PENDING") == 5
    row = env.db.outbox.find_one({})
    assert row["last_error"] and row["attempts"] == 1

    good = FakeProducer()
    relay_pub = KafkaPublisher(good, env.repos.outbox, env.repos.payments)
    s.outbox.stale_after_seconds = 0
    relay = OutboxRelay(env.repos.outbox, relay_pub, s.outbox)
    assert relay.relay_once() == 5
    assert env.repos.outbox.count("PENDING") == 0 and env.repos.outbox.count("PUBLISHED") == 5
    assert relay.relay_once() == 0  # nothing left: published exactly once
    original = {e["event_id"] for e in (__import__("json").loads(r["event"]) if isinstance(r["event"], str) else r["event"]
                                          for r in env.db.outbox.find({}))}
    assert {e["event_id"] for e in good.events()} == original  # relay re-sends the stored event (same event_id)


def test_crash_after_commit_before_publish_is_recovered_by_relay(env):
    s = env.settings.model_copy(deep=True)
    s.outbox.stale_after_seconds = 0
    gen = env.new_generation_service(s, publisher=None)
    gen.publisher = None  # simulate crash: committed, never published
    gen.run_tick(1)
    assert env.db.payments.count_documents({}) == 20 and env.repos.outbox.count("PENDING") == 20
    relay = OutboxRelay(env.repos.outbox, env.publisher, s.outbox)
    assert relay.relay_once() == 20
    assert len(env.producer.events()) == 20 and env.db.payments.count_documents({"publish.status": "PUBLISHED"}) == 20


def test_inflight_rows_are_not_published_twice(env):
    row = {"_id": "obx_1", "payment_id": "pay_" + "0" * 26, "topic": "t", "key": "k", "event": {"a": 1}, "headers": []}
    env.db.outbox.insert_one({**row, "status": "PENDING", "attempts": 0, "created_at": __import__("datetime").datetime.now(
        __import__("datetime").UTC)})
    env.producer.fail = False
    env.producer.poll = lambda timeout=0: 0  # slow broker: no delivery callback yet
    assert env.publisher.publish(row) is True
    assert env.publisher.publish(row) is False  # still in flight until the delivery callback runs
    env.publisher.flush()
    assert len(env.producer.sent) == 1


def test_generator_bug_is_counted_not_sent(env, monkeypatch):
    from payment_mock.services import generation_service as gs

    monkeypatch.setattr(gs, "validate", lambda fmt, raw: [__import__("payment_mock.validation.errors", fromlist=["x"]).ValidationIssue("V-AMOUNT", "amount", "x")])
    s = env.settings.model_copy(deep=True)
    s.generation.formats = ["NEFT"]
    res = env.new_generation_service(s).run_tick(1)
    assert res.generated == 0 and res.failed_validation == 5 and not env.producer.sent
