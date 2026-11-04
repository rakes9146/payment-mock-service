"""Apply PaymentStatusChanged events idempotently and compare the outcome with the scenario's expectation."""
from __future__ import annotations

from enum import StrEnum
from typing import Any

from pymongo.errors import DuplicateKeyError

from ..domain.enums import REVIEW_STATES, TERMINAL_STATES, PaymentState
from ..logging import get_logger
from ..persistence.mongo import UnitOfWork, mongo_retry
from ..persistence.repositories import OrphanRepository, PaymentRepository, ProcessedEventRepository, utcnow

log = get_logger(__name__)


class Outcome(StrEnum):
    APPLIED = "applied"
    DUPLICATE = "duplicate"
    OUT_OF_ORDER = "out_of_order"
    ORPHAN = "orphan"


def _gradeable(state: str, is_terminal: bool) -> bool:
    """First terminal or review-pending state is the one graded (references/scenarios.md section 4)."""
    s = PaymentState(state)
    return is_terminal or s in TERMINAL_STATES or s in REVIEW_STATES


class StatusService:
    def __init__(self, consumer_name: str, payments: PaymentRepository, processed: ProcessedEventRepository,
                 orphans: OrphanRepository, uow: UnitOfWork):
        self.consumer_name = consumer_name
        self.payments = payments
        self.processed = processed
        self.orphans = orphans
        self.uow = uow

    @mongo_retry
    def apply(self, event: dict[str, Any]) -> Outcome:
        try:
            return self.uow.run(lambda session: self._apply(event, session))
        except DuplicateKeyError:
            # processed_events unique key hit -> this event_id was already handled
            log.info("status_duplicate_ignored", event_id=event["event_id"], payment_id=event["payment_id"])
            return Outcome.DUPLICATE

    def _apply(self, event: dict[str, Any], session) -> Outcome:
        p = event["payload"]
        pid = event["payment_id"]
        self.processed.insert(self.consumer_name, event["event_id"], session=session)  # first write: dedupe

        payment = self.payments.get(pid, session) or self.payments.find_by_ref(p["source_system"], p["txn_ref"], session)
        if payment is None:
            self.orphans.insert(pid, p["txn_ref"], event, session=session)
            log.warning("status_orphan", payment_id=pid, txn_ref=p["txn_ref"])
            return Outcome.ORPHAN

        now = utcnow()
        version = p["payment_version"]
        history = {"state": p["state"], "payment_version": version, "event_id": event["event_id"],
                   "producer": event["producer"], "received_at": now}
        stored_version = (payment.get("status") or {}).get("payment_version", 0)
        if version <= stored_version:
            self.payments.update(payment["_id"], {"$push": {"status_history": {**history, "ignored_out_of_order": True}}},
                                 session)
            return Outcome.OUT_OF_ORDER

        update: dict[str, Any] = {
            "$set": {
                "status": {"state": p["state"], "payment_version": version, "disposition": p["disposition"],
                           "reason_code": p["reason_code"], "screening_outcome": p["screening_outcome"],
                           "review_tier": p["review_tier"], "updated_at": now, "last_event_id": event["event_id"]},
                "updated_at": now,
            },
            "$push": {"status_history": history},
        }
        if "verification" not in payment and payment.get("expected") and _gradeable(p["state"], p["is_terminal"]):
            expected = payment["expected"]["final_state"]   # hand-made (Swagger) payments carry no expectation: nothing to grade
            update["$set"]["verification"] = {
                "expected_final_state": expected, "actual_state": p["state"],
                "match": expected == p["state"], "evaluated_at": now,
            }
        self.payments.update(payment["_id"], update, session)
        return Outcome.APPLIED
