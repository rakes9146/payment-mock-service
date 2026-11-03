"""TEST-ONLY fake orchestrator. Reads the answer key from mockdb and replays it as status events.

It exists only so the mock can be demonstrated end to end before the real orchestrator exists.
It never screens anything. Events carry producer 'stub-orchestrator@1.0.0'.
"""
from __future__ import annotations

import json
import threading
import time
from typing import Any

from ulid import ULID

from .. import ids
from ..config import Settings
from ..logging import get_logger
from ..messaging.envelope import SCHEMA_VERSION, kafka_headers, serialise
from ..persistence.repositories import PaymentRepository
from ..validation import contract

log = get_logger(__name__)
STUB_PRODUCER = "stub-orchestrator@1.0.0"
STUB_GROUP = "stub-orchestrator"

WARNING_BANNER = (
    "\n" + "!" * 78 + "\n"
    "!! STUB ORCHESTRATOR IS RUNNING - TEST ONLY.                                   !!\n"
    "!! It fabricates screening outcomes from the scenario answer key in MongoDB.   !!\n"
    "!! Never run it next to the real orchestrator or against a shared environment. !!\n"
    + "!" * 78 + "\n"
)

PRE = ["RECEIVED", "BASE_SCREENING"]
ADVANCED = ["ADVANCED_SCREENING", "AI_SCREENING"]


def state_sequence(category: str, final_state: str) -> list[str]:
    """RELEASED/CLEAN: R->B->done; LEVEL_2: R->B->A->AI->done; LEVEL_1 review: R->B->review;
    LEVEL_3 review: R->B->A->AI->review; VALIDATION_FAILED: R->B->failed."""
    if final_state == "VALIDATION_FAILED":
        return [*PRE, final_state]
    if category in ("LEVEL_2_ADVANCED", "LEVEL_3_HUMAN_REVIEW"):
        return [*PRE, *ADVANCED, final_state]
    return [*PRE, final_state]


def build_status_events(inbound: dict[str, Any], expected: dict[str, Any], category: str) -> list[dict[str, Any]]:
    pid = inbound["payment_id"]
    txn_ref = inbound["payload"]["txn_ref"]
    states = state_sequence(category, expected["final_state"])
    out: list[dict[str, Any]] = []
    causation = inbound["event_id"]
    alert_id = None
    for i, state in enumerate(states):
        final = i == len(states) - 1
        terminal = final and state in ("RELEASED", "VALIDATION_FAILED", "REJECTED", "BLOCKED")
        review = final and state.startswith("REVIEW_PENDING")
        if (final and category in ("LEVEL_2_ADVANCED", "LEVEL_3_HUMAN_REVIEW", "LEVEL_1_BASE")) and alert_id is None:
            alert_id = "alr_" + str(ULID())
        payload = {
            "txn_ref": txn_ref, "source_system": "MOCK", "state": state,
            "previous_state": states[i - 1] if i else None, "is_terminal": terminal,
            "disposition": "RELEASE" if state == "RELEASED" else None,
            "reason_code": expected.get("expected_issue_code") if state == "VALIDATION_FAILED" else None,
            "screening_outcome": expected.get("screening_outcome") if (terminal or review) else None,
            "review_tier": (expected.get("review_tier") or None) if (terminal or review) else None,
            "payment_version": i + 1,
            "alert_id": alert_id if final else None,
            "applied_decision_id": None,
        }
        event_id = ids.event_id()
        out.append({
            "event_id": event_id, "event_type": "PaymentStatusChanged", "event_version": 1,
            "correlation_id": pid, "causation_id": causation, "payment_id": pid, "screening_request_id": None,
            "producer": STUB_PRODUCER, "timestamp": ids.utc_ts(), "schema_version": SCHEMA_VERSION,
            "trace_context": {"traceparent": ids.traceparent()}, "payload": payload,
        })
        causation = event_id
    return out


class OrchestratorStub:
    def __init__(self, settings: Settings, consumer, producer, payments: PaymentRepository):
        self.s = settings
        self.consumer = consumer
        self.producer = producer
        self.payments = payments

    def run(self, stop: threading.Event) -> None:
        print(WARNING_BANNER, flush=True)
        log.warning("stub_orchestrator_started", note="TEST ONLY")
        self.consumer.subscribe([self.s.producer.topic])
        try:
            while not stop.is_set():
                msg = self.consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    log.warning("stub_consumer_error", error=str(msg.error()))
                    continue
                self.handle(msg)
        finally:
            self.consumer.close()

    def handle(self, msg: Any) -> int:
        """Publish the status sequence for one inbound event; returns events published (0 if skipped)."""
        try:
            inbound = json.loads(msg.value())
            contract.validate_inbound(inbound)
        except Exception as e:  # noqa: BLE001
            log.warning("stub_skip_bad_event", error=str(e)[:200])
            self.consumer.commit(message=msg, asynchronous=False)
            return 0
        payment = None
        for _ in range(10):  # the payment is committed before publishing; tolerate brief replica lag
            payment = self.payments.get(inbound["payment_id"])
            if payment:
                break
            time.sleep(0.2)
        if payment is None:
            log.warning("stub_payment_not_found", payment_id=inbound["payment_id"])
            self.consumer.commit(message=msg, asynchronous=False)
            return 0
        if self.s.stub_orchestrator.delay_ms:
            time.sleep(self.s.stub_orchestrator.delay_ms / 1000)
        events = build_status_events(inbound, payment["expected"], payment["category"])
        for ev in events:
            contract.validate_status(ev)
            self.producer.produce(self.s.consumer.topic, value=serialise(ev), key=ev["payment_id"].encode(),
                                  headers=kafka_headers(ev))
            self.producer.poll(0)
        self.producer.flush(10)
        self.consumer.commit(message=msg, asynchronous=False)
        return len(events)
