"""One hand-made payment: request -> PaymentDraft -> message -> validate -> persist (+outbox) -> publish.

Uses the same renderers, validators, envelope and outbox as the automatic generator, so the orchestrator cannot tell the two apart.
The only differences are in MongoDB: origin = MANUAL, category = CUSTOM and no "expected" outcome (nothing to grade).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from pymongo.errors import DuplicateKeyError
from ulid import ULID

from .. import ids
from ..config import Settings
from ..domain.custom import CustomParty, CustomPaymentRequest
from ..domain.enums import Category, Format
from ..domain.models import Address, Bank, Expected, Party, PaymentDraft
from ..formats.base import RenderContext, get_renderer
from ..logging import get_logger
from ..messaging.envelope import build_envelope, kafka_headers
from ..messaging.producer import KafkaPublisher
from ..persistence.mongo import UnitOfWork, mongo_retry
from ..persistence.repositories import BatchRepository, CounterRepository, OutboxRepository, PaymentRepository, utcnow
from ..scenarios.catalog import Catalog
from ..validation import contract
from ..validation.format_validators import validate

log = get_logger(__name__)

# Seeded banks used when the request gives no bank code (all synthetic, none on a watchlist)
DEFAULT_BANKS = {
    "domestic": ("FICT0001001", "ZZBK0000101"),
    "cross_border": ("FICTINBB", "ZZDBAEAD"),
}


class ProducerDisabled(RuntimeError):
    """This instance runs without a Kafka producer (run_mode=consumer or producer.enabled=false)."""


class MessageRefused(ValueError):
    """The built message failed format validation (or the contract) and send_even_if_invalid is false."""

    def __init__(self, issues: list[dict[str, str]], rendered_message: Any):
        super().__init__("message failed validation")
        self.issues = issues
        self.rendered_message = rendered_message


@dataclass
class CustomResult:
    payment_id: str
    txn_ref: str
    format: str
    topic: str
    published: bool
    partition: int | None
    offset: int | None
    validation_status: str
    validation_issues: list[dict[str, str]] = field(default_factory=list)
    message: Any = None
    content_type: str = ""
    batch_id: str = ""


class CustomPaymentService:
    def __init__(self, settings: Settings, catalog: Catalog, counters: CounterRepository, payments: PaymentRepository,
                 outbox: OutboxRepository, batches: BatchRepository, uow: UnitOfWork, publisher: KafkaPublisher | None):
        self.s = settings
        self.catalog = catalog
        self.counters = counters
        self.payments = payments
        self.outbox = outbox
        self.batches = batches
        self.uow = uow
        self.publisher = publisher

    # ------------------------------------------------------------------ public
    def send(self, req: CustomPaymentRequest) -> CustomResult:
        if self.publisher is None or not self.s.producer.enabled:
            raise ProducerDisabled("this instance has no Kafka producer (run_mode=consumer or producer.enabled=false)")
        fmt = req.format
        draft = self._draft(req)

        created = ids.now_ist()
        seq = self.counters.next_seq(fmt.value, f"{created:%Y%m%d}")
        txn_ref = ids.txn_ref(fmt.value, draft.debtor_agent.id if fmt.domestic else None, created, seq)
        msg = get_renderer(fmt).render(draft, RenderContext(txn_ref, seq, created, ids.uetr()))

        issues = [i.as_dict() for i in validate(fmt, msg.content)]
        if issues and not req.send_even_if_invalid:
            raise MessageRefused(issues, msg.content)

        pid = ids.payment_id()
        bid = ids.batch_id()
        event = build_envelope(
            payment_id=pid, batch_id=bid, txn_ref=txn_ref, fmt=fmt, raw_message=msg.content,
            content_type=msg.content_type, amount=draft.amount, currency=draft.currency,
            direction="OUTWARD" if draft.debtor.address.country == "IN" else "INWARD",
        )
        contract_errors = contract.errors_for("inbound", event)
        if contract_errors:
            raise MessageRefused([{"code": "CONTRACT", "field": "event", "message": e} for e in contract_errors], msg.content)

        now = utcnow()
        outbox_id = "obx_" + str(ULID())
        payment_doc = {
            "_id": pid, "source_system": "MOCK", "txn_ref": txn_ref, "format": fmt.value,
            "scenario_id": "MANUAL", "category": "CUSTOM", "origin": "MANUAL", "note": req.note, "batch_id": bid,
            "request": req.model_dump(mode="json"), "event": event,
            "validation": {"status": "INVALID" if issues else "VALID", "issues": issues},
            "publish": {"outbox_id": outbox_id, "status": "PENDING"},
            "duplicate_sent": False, "status_history": [],
            "created_at": now, "updated_at": now, "synthetic": True,
        }
        outbox_doc = {
            "_id": outbox_id, "payment_id": pid, "topic": self.s.producer.topic, "key": pid, "event": event,
            "headers": [{"k": k, "v": v.decode()} for k, v in kafka_headers(event)],
            "status": "PENDING", "attempts": 0, "last_error": None, "created_at": now, "published_at": None,
        }
        self.batches.insert({"_id": bid, "trigger": "MANUAL", "request_id": None, "tick_no": 0, "started_at": now,
                             "finished_at": now, "planned": {fmt.value: {"CUSTOM": 1}}, "generated": 1, "published": 0,
                             "failed_validation": 0, "errors": []})
        try:
            self._persist(payment_doc, outbox_doc)
        except DuplicateKeyError as e:  # sequence counters make this impossible unless something is badly wrong
            raise RuntimeError(f"duplicate txn_ref {txn_ref}") from e

        self.publisher.publish(outbox_doc)
        self.publisher.flush()
        stored = self.payments.get(pid) or {}
        publish = stored.get("publish", {})
        published = publish.get("status") == "PUBLISHED"
        log.info("manual_payment_sent", payment_id=pid, txn_ref=txn_ref, format=fmt.value, published=published,
                 valid=not issues, note=req.note)
        return CustomResult(
            payment_id=pid, txn_ref=txn_ref, format=fmt.value, topic=self.s.producer.topic, published=published,
            partition=publish.get("partition"), offset=publish.get("offset"),
            validation_status=payment_doc["validation"]["status"], validation_issues=issues, message=msg.content,
            content_type=msg.content_type, batch_id=bid,
        )

    # ------------------------------------------------------------------ helpers
    def _draft(self, req: CustomPaymentRequest) -> PaymentDraft:
        fmt = req.format
        kind = "domestic" if fmt.domestic else "cross_border"
        d_default, c_default = DEFAULT_BANKS[kind]
        debtor_agent = self._bank(fmt, req.debtor.bank_code, d_default, req.debtor.bank_name, req.debtor.country)
        creditor_agent = self._bank(fmt, req.creditor.bank_code, c_default, req.creditor.bank_name, req.creditor.country)
        intermediary = self._bank(fmt, req.intermediary_bank_code, req.intermediary_bank_code or "", None, "XX") \
            if req.intermediary_bank_code and not fmt.domestic else None
        return PaymentDraft(
            scenario_id="MANUAL", category=Category.CLEAN, format=fmt,
            expected=Expected(validation="VALID", final_state="UNKNOWN", rule_status="MANUAL"),
            debtor=self._party("CUSTOM-DEBTOR", req.debtor), creditor=self._party("CUSTOM-CREDITOR", req.creditor),
            debtor_agent=debtor_agent, creditor_agent=creditor_agent, intermediary_agent=intermediary,
            narrative=req.narrative, instruction_for_next_agent=req.instruction_for_next_agent,
            amount=Decimal(req.amount).quantize(Decimal("0.01")), currency=req.currency.upper(),
        )

    @staticmethod
    def _party(party_id: str, p: CustomParty) -> Party:
        return Party(
            id=party_id, kind=p.kind, name=p.name, account_number=p.account_number,
            address=Address(street=p.street, town=p.town, state=p.state, postcode=p.postcode, country=p.country.upper()),
        )

    def _bank(self, fmt: Format, code: str | None, default: str, name: str | None, country_hint: str) -> Bank:
        code = (code or default).strip().upper()
        known = self.catalog.banks.get(code) or (self.catalog.banks.get(code[:8]) if not fmt.domestic else None)
        if known:
            return known
        if fmt.domestic:  # an IFSC that is not seeded: use it as written; the validator checks its shape
            return Bank(id=code, code_type="IFSC", bank_name=name or "Custom Bank", country="IN")
        bic8 = code[:8]
        country = code[4:6] if len(code) >= 6 and code[4:6].isalpha() else country_hint.upper()
        return Bank(id=bic8, code_type="BIC8", bic11=code if len(code) == 11 else f"{bic8}XXX",
                    bank_name=name or "Custom Bank", country=country)

    @mongo_retry
    def _persist(self, payment_doc: dict[str, Any], outbox_doc: dict[str, Any]) -> None:
        def fn(session):
            self.payments.insert(payment_doc, session=session)
            self.outbox.insert(outbox_doc, session=session)

        self.uow.run(fn)
