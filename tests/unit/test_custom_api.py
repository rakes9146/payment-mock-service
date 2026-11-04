"""The Swagger test console: hand-made payments of all four formats, the on/off switch and the results view."""
from __future__ import annotations

import json
import threading
import time

import pytest
from fastapi.testclient import TestClient

from payment_mock.api.app import EXAMPLES, ApiContext, create_app
from payment_mock.persistence.repositories import CatalogRepository
from payment_mock.scheduler import run_controlled
from payment_mock.services.control import GenerationControl
from payment_mock.services.custom_service import CustomPaymentService
from payment_mock.validation.contract import validate_inbound
from tests.unit.conftest import Env


def make_client(env: Env, *, api_key: str | None = None, with_producer: bool = True) -> tuple[TestClient, GenerationControl]:
    settings = env.settings.model_copy(deep=True)
    settings.api.api_key = api_key
    control = GenerationControl(settings.generation)
    catalog = CatalogRepository(env.db).load()
    custom = None
    gen = None
    if with_producer:
        from payment_mock.persistence.mongo import NullUnitOfWork
        custom = CustomPaymentService(settings, catalog, env.repos.counters, env.repos.payments, env.repos.outbox,
                                      env.repos.batches, NullUnitOfWork(), env.publisher)
        gen = env.gen
    ctx = ApiContext(settings, control, env.db["payments"], custom, gen)
    return TestClient(create_app(ctx)), control


def example(name: str) -> dict:
    return json.loads(json.dumps(EXAMPLES[name]["value"]))


@pytest.mark.parametrize("name,fmt", [("NEFT - plain domestic payment", "NEFT"), ("RTGS - large domestic payment", "RTGS"),
                                      ("MT103 - place word in the text", "MT103"), ("PACS008 - injection text", "PACS008")])
def test_each_swagger_example_is_sent_to_kafka_as_a_valid_message(env, name, fmt):
    client, _ = make_client(env)
    r = client.post("/api/v1/mock/payments/custom", json=example(name))
    assert r.status_code == 201, r.text
    body = r.json()
    assert body["format"] == fmt and body["published"] is True and body["validation"]["status"] == "VALID"
    assert body["topic"] == "payments.inbound.v1"

    sent = env.producer.events("payments.inbound.v1")
    assert len(sent) == 1
    validate_inbound(sent[0])                                     # the same contract as the automatic generator
    assert sent[0]["payment_id"] == body["payment_id"] and sent[0]["payload"]["format"] == fmt
    assert not ({"scenario_id", "category", "expected", "origin", "note"} & set(sent[0]["payload"]))   # no test labels on Kafka

    doc = env.db.payments.find_one({"_id": body["payment_id"]})
    assert doc["origin"] == "MANUAL" and doc["category"] == "CUSTOM" and "expected" not in doc
    assert doc["publish"]["status"] == "PUBLISHED"


def test_the_narrative_is_what_reaches_the_message(env):
    client, _ = make_client(env)
    body = example("MT103 - place word in the text")
    r = client.post("/api/v1/mock/payments/custom", json=body)
    assert "TEHRAN STREET HUB DUBAI" in r.json()["message"]
    neft = example("NEFT - plain domestic payment")
    neft["narrative"] = "my own text 123"
    raw = client.post("/api/v1/mock/payments/custom", json=neft).json()["message"]
    assert raw["remittance_info"] == "my own text 123" and raw["beneficiary"]["name"] == "Mohd Abdul Hafiz"


def test_an_invalid_message_is_refused_with_the_reasons_unless_forced(env):
    client, _ = make_client(env)
    bad = example("RTGS - large domestic payment")
    bad["amount"] = 1000.00                                       # RTGS minimum is 200000
    r = client.post("/api/v1/mock/payments/custom", json=bad)
    assert r.status_code == 422 and any(i["code"] == "V-RTGS-MIN-AMOUNT" for i in r.json()["issues"])
    assert env.db.payments.count_documents({}) == 0 and not env.producer.sent

    bad["send_even_if_invalid"] = True
    r = client.post("/api/v1/mock/payments/custom", json=bad)
    assert r.status_code == 201 and r.json()["validation"]["status"] == "INVALID"
    assert len(env.producer.events("payments.inbound.v1")) == 1


def test_domestic_formats_allow_inr_only(env):
    client, _ = make_client(env)
    body = example("NEFT - plain domestic payment")
    body["currency"] = "USD"
    r = client.post("/api/v1/mock/payments/custom", json=body)
    assert r.status_code == 422 and any(i["code"] == "V-CURRENCY" for i in r.json()["issues"])


def test_unknown_fields_and_missing_fields_are_rejected_by_the_schema(env):
    client, _ = make_client(env)
    body = example("NEFT - plain domestic payment")
    body["scenario_id"] = "SC-01"
    assert client.post("/api/v1/mock/payments/custom", json=body).status_code == 422
    assert client.post("/api/v1/mock/payments/custom", json={"format": "NEFT"}).status_code == 422


def test_default_banks_are_used_when_no_bank_code_is_given(env):
    client, _ = make_client(env)
    body = example("MT103 - place word in the text")
    body["debtor"].pop("bank_code")
    body["creditor"].pop("bank_code")
    r = client.post("/api/v1/mock/payments/custom", json=body)
    assert r.status_code == 201, r.text
    assert ":52A:FICTINBBXXX" in r.json()["message"] and ":57A:ZZDBAEADXXX" in r.json()["message"]


def test_results_show_what_was_sent_and_what_the_orchestrator_answered(env):
    client, _ = make_client(env)
    pid = client.post("/api/v1/mock/payments/custom", json=example("NEFT - plain domestic payment")).json()["payment_id"]

    view = client.get(f"/api/v1/mock/payments/{pid}").json()
    assert view["origin"] == "MANUAL" and view["sent_message"]["raw_message"]["message_type"] == "N06"
    assert view["current_status"] is None and view["final_state_reached"] is False and "expected" not in view

    doc = env.db.payments.find_one({"_id": pid})
    status = {
        "event_id": "01a14afe-c002-79e1-8ebc-000000000001", "payment_id": pid, "producer": "sanction-orchestrator@1.0.0",
        "payload": {"source_system": "MOCK", "txn_ref": doc["txn_ref"], "state": "RELEASED", "is_terminal": True,
                    "disposition": "RELEASED", "reason_code": "AI_CLEARED", "screening_outcome": None, "review_tier": None,
                    "payment_version": 5},
    }
    env.status.apply(status)                                     # a manual payment must not break the status consumer
    view = client.get(f"/api/v1/mock/payments/{pid}?wait_seconds=1").json()
    assert view["current_status"]["state"] == "RELEASED" and view["final_state_reached"] is True
    assert view["status_history"][0]["state"] == "RELEASED" and "verification" not in view

    listing = client.get("/api/v1/mock/payments").json()
    assert listing[0]["payment_id"] == pid and listing[0]["state"] == "RELEASED"
    assert client.get("/api/v1/mock/payments/pay_unknown").status_code == 404


def test_wait_seconds_returns_when_time_is_up_without_a_final_state(env):
    client, _ = make_client(env)
    pid = client.post("/api/v1/mock/payments/custom", json=example("NEFT - plain domestic payment")).json()["payment_id"]
    started = time.monotonic()
    view = client.get(f"/api/v1/mock/payments/{pid}?wait_seconds=1").json()
    assert view["final_state_reached"] is False and 0.9 <= time.monotonic() - started < 3


def test_the_report_ignores_manual_payments(env):
    from payment_mock.reporting.report import build_report

    client, _ = make_client(env)
    client.post("/api/v1/mock/payments/custom", json=example("NEFT - plain domestic payment"))
    assert build_report(env.db).overall.total == 0
    env.gen.run_tick(1)
    assert build_report(env.db).overall.total == 20


# ---------------------------------------------------------------- automatic generation switch
def test_automatic_generation_is_off_by_default_and_switchable(env):
    client, control = make_client(env)
    state = client.get("/api/v1/mock/generation").json()
    assert state["automatic_generation_enabled"] is False and state["payments_per_run"] == 20

    s = client.post("/api/v1/mock/generation/enable", json={"interval_seconds": 5, "per_format_count": 2, "formats": ["NEFT", "MT103"]}).json()
    assert s["automatic_generation_enabled"] is True and s["interval_seconds"] == 5 and s["payments_per_run"] == 4
    assert client.post("/api/v1/mock/generation/disable").json()["automatic_generation_enabled"] is False
    assert control.params().enabled is False


def test_run_once_sends_a_random_batch_without_enabling_the_timer(env):
    client, control = make_client(env)
    r = client.post("/api/v1/mock/generation/run-once", json={"formats": ["NEFT", "RTGS"], "per_format_count": 2}).json()
    assert r["generated"] == 4 and r["published"] == 4 and len(r["payment_ids"]) == 4
    assert control.params().enabled is False
    assert client.get("/api/v1/mock/generation").json()["batches_run"] == 1


def test_scheduler_runs_only_while_enabled_and_follows_changes(env):
    control = GenerationControl(env.settings.generation)
    control.disable()
    stop = threading.Event()
    seen: list[int] = []
    t = threading.Thread(target=run_controlled, args=(lambda n, p: seen.append(n), control, stop), kwargs={"poll_seconds": 0.02})
    t.start()
    time.sleep(0.3)
    assert seen == []                                            # off: nothing runs
    control.enable(interval_seconds=0.05)
    time.sleep(0.4)
    count = len(seen)
    assert count >= 3                                            # on: first run at once, then every interval
    control.disable()
    time.sleep(0.2)
    after = len(seen)
    time.sleep(0.3)
    assert len(seen) == after                                    # off again: stops
    stop.set()
    t.join(timeout=3)


def test_default_settings_start_with_automatic_generation_off():
    from payment_mock.config import load_settings

    assert load_settings().generation.enabled is False and load_settings().api.port == 8090


# ---------------------------------------------------------------- guards
def test_api_key_is_required_when_configured(env):
    client, _ = make_client(env, api_key="s3cret")
    assert client.get("/api/v1/mock/generation").status_code == 401
    assert client.get("/api/v1/mock/generation", headers={"X-API-Key": "s3cret"}).status_code == 200
    assert client.get("/health").status_code == 200


def test_an_instance_without_a_producer_refuses_to_send(env):
    client, _ = make_client(env, with_producer=False)
    assert client.post("/api/v1/mock/payments/custom", json=example("NEFT - plain domestic payment")).status_code == 409
    assert client.post("/api/v1/mock/generation/enable").status_code == 409
    assert client.get("/api/v1/mock/generation").status_code == 200


def test_swagger_documents_the_four_examples(env):
    client, _ = make_client(env)
    spec = client.get("/openapi.json").json()
    examples = spec["paths"]["/api/v1/mock/payments/custom"]["post"]["requestBody"]["content"]["application/json"]["examples"]
    assert {e["value"]["format"] for e in examples.values()} == {"NEFT", "RTGS", "MT103", "PACS008"}
    assert client.get("/docs").status_code == 200
