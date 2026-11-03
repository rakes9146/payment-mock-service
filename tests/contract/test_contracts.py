from __future__ import annotations

import json
import random
import re
from datetime import datetime

import pytest

from payment_mock import ids
from payment_mock.domain.draft_builder import build_draft
from payment_mock.domain.enums import Format
from payment_mock.formats.base import RenderContext, get_renderer
from payment_mock.messaging.envelope import build_envelope, kafka_headers, serialise
from payment_mock.validation.contract import ContractError, errors_for, validate_inbound
from tests.conftest import CONTRACTS

FORBIDDEN = {"scenario", "scenario_id", "category", "expected", "expected_outcome", "test_case"}
NOW = datetime(2026, 10, 17, 9, 42, tzinfo=ids.IST)


def make_event(catalog, scenario_id: str, fmt: Format):
    draft = build_draft(catalog.scenarios[scenario_id], fmt, catalog, random.Random(3))
    ref = ids.txn_ref(fmt.value, draft.debtor_agent.id if fmt.domestic else None, NOW, 1)
    msg = get_renderer(fmt).render(draft, RenderContext(ref, 1, NOW, ids.uetr()))
    pid = ids.payment_id()
    return pid, build_envelope(
        payment_id=pid, batch_id=ids.batch_id(), txn_ref=ref, fmt=fmt, raw_message=msg.content,
        content_type=msg.content_type, amount=draft.amount, currency=draft.currency,
        direction="OUTWARD" if draft.debtor.address.country == "IN" else "INWARD",
    )


def all_keys(obj) -> set[str]:
    if isinstance(obj, dict):
        return set(obj) | {k for v in obj.values() for k in all_keys(v)}
    if isinstance(obj, list):
        return {k for v in obj for k in all_keys(v)}
    return set()


def test_every_valid_scenario_event_matches_schema_and_has_no_label_leak(catalog):
    for sc in catalog.scenarios.values():
        if sc.category.value == "INVALID":
            continue
        for fmt in sc.formats:
            pid, ev = make_event(catalog, sc.id, fmt)
            validate_inbound(ev)
            assert ev["correlation_id"] == ev["payment_id"] == pid
            assert not (all_keys(ev) & FORBIDDEN), (sc.id, fmt)
            blob = serialise(ev).decode()
            assert sc.id not in blob and sc.category.value not in blob
            assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", ev["timestamp"])


def test_headers():
    ev = {"event_type": "PaymentSubmitted", "schema_version": "1.0.0", "trace_context": {"traceparent": "tp"}}
    h = dict(kafka_headers(ev))
    assert h["x-synthetic"] == b"true" and h["event_type"] == b"PaymentSubmitted" and h["traceparent"] == b"tp"


def test_schema_rejects_label_leak_and_bad_fields(catalog):
    _, ev = make_event(catalog, "SC-CLN-01", Format.NEFT)
    leaked = json.loads(json.dumps(ev))
    leaked["payload"]["scenario_id"] = "SC-CLN-01"
    assert errors_for("inbound", leaked)
    bad = json.loads(json.dumps(ev))
    bad["payload"]["amount"]["value"] = "12.5"
    assert errors_for("inbound", bad)
    with pytest.raises(ContractError):
        validate_inbound({"nope": 1})


SAMPLE_SCHEMAS = [
    ("inbound", "inbound"),
    ("responses", "status"),
]


@pytest.mark.parametrize("folder,schema", SAMPLE_SCHEMAS)
def test_reference_samples_validate(folder, schema):
    files = sorted((CONTRACTS / "samples" / folder).glob("*.json"))
    assert files
    for f in files:
        ev = json.loads(f.read_text(encoding="utf-8"))
        name = "dead_letter" if ev["event_type"] == "DeadLettered" else schema
        assert errors_for(name, ev) == [], f.name
