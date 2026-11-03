"""One scheduled tick or one on-demand batch: build -> validate -> persist (+outbox) -> publish."""
from __future__ import annotations

import random
from collections import Counter
from dataclasses import dataclass, field
from typing import Any

from pymongo.errors import DuplicateKeyError
from ulid import ULID

from .. import ids
from ..config import Settings
from ..domain.draft_builder import build_draft
from ..domain.enums import Category, Format
from ..domain.models import PaymentDraft
from ..formats.base import RenderContext, get_renderer
from ..logging import get_logger
from ..messaging.envelope import build_envelope, kafka_headers
from ..messaging.producer import KafkaPublisher
from ..persistence.mongo import UnitOfWork, mongo_retry
from ..persistence.repositories import (
    BatchRepository,
    CounterRepository,
    OutboxRepository,
    PaymentRepository,
    utcnow,
)
from ..scenarios.catalog import Catalog
from ..scenarios.selector import NoScenarioError, ScenarioSelector
from ..validation import contract
from ..validation.format_validators import validate

log = get_logger(__name__)


@dataclass
class BatchResult:
    batch_id: str
    planned: dict[str, dict[str, int]] = field(default_factory=dict)
    generated: int = 0
    published: int = 0
    failed_validation: int = 0
    errors: list[str] = field(default_factory=list)
    payment_ids: list[str] = field(default_factory=list)


class GenerationService:
    def __init__(
        self,
        settings: Settings,
        catalog: Catalog,
        selector: ScenarioSelector,
        counters: CounterRepository,
        payments: PaymentRepository,
        outbox: OutboxRepository,
        batches: BatchRepository,
        uow: UnitOfWork,
        publisher: KafkaPublisher | None,
        rng: random.Random | None = None,
    ):
        self.s = settings
        self.catalog = catalog
        self.selector = selector
        self.counters = counters
        self.payments = payments
        self.outbox = outbox
        self.batches = batches
        self.uow = uow
        self.publisher = publisher
        self.rng = rng or random.Random(settings.generation.random_seed)
        self.stats: Counter[str] = Counter()

    # ------------------------------------------------------------------ public
    def run_tick(
        self,
        tick_no: int = 0,
        *,
        trigger: str = "SCHEDULE",
        request_id: str | None = None,
        formats: list[str] | None = None,
        per_format_count: int | None = None,
        category: str | None = None,
    ) -> BatchResult:
        gen = self.s.generation
        bid = ids.batch_id()
        result = BatchResult(batch_id=bid)
        plan: list[tuple[Format, Any]] = []
        for fmt_name in formats or gen.formats:
            fmt = Format(fmt_name)
            n = per_format_count if per_format_count is not None else gen.per_format_count
            try:
                scenarios = (
                    [self.selector.select_category(fmt, category) for _ in range(n)]
                    if category
                    else self.selector.select(fmt, n)
                )
            except NoScenarioError as e:
                result.errors.append(str(e))
                log.error("no_scenario", error=str(e))
                continue
            counts = Counter(sc.category.value for sc in scenarios)
            result.planned[fmt.value] = dict(counts)
            plan += [(fmt, sc) for sc in scenarios]

        started = utcnow()
        self.batches.insert({"_id": bid, "trigger": trigger, "request_id": request_id, "tick_no": tick_no,
                             "started_at": started, "finished_at": None, "planned": result.planned,
                             "generated": 0, "published": 0, "failed_validation": 0, "errors": []})
        for fmt, sc in plan:
            try:
                self._generate_one(bid, fmt, sc, result)
            except Exception as e:  # noqa: BLE001 - one bad payment must not stop the tick
                msg = f"{sc.id}/{fmt.value}: {e!r}"
                result.errors.append(msg)
                log.exception("generation_error", scenario=sc.id, format=fmt.value)
        if self.publisher:
            self.publisher.flush()
        result.published = self.payments.count_published(bid)
        self.batches.finish(bid, {"generated": result.generated, "published": result.published,
                                  "failed_validation": result.failed_validation, "errors": result.errors[:50]})
        log.info("tick_done", batch_id=bid, tick=tick_no, generated=result.generated,
                 published=result.published, failed_validation=result.failed_validation)
        return result

    # ------------------------------------------------------------------ one payment
    def _generate_one(self, batch_id: str, fmt: Format, sc, result: BatchResult) -> None:
        draft = build_draft(sc, fmt, self.catalog, self.rng)
        created = ids.now_ist()
        seq = self.counters.next_seq(fmt.value, f"{created:%Y%m%d}")
        txn_ref = ids.txn_ref(fmt.value, draft.debtor_agent.id if fmt.domestic else None, created, seq)
        msg = get_renderer(fmt).render(draft, RenderContext(txn_ref, seq, created, ids.uetr()))

        issues = validate(fmt, msg.content)
        if not self._validation_ok(draft, issues):
            result.failed_validation += 1
            self.stats["failed_validation"] += 1
            return

        pid = ids.payment_id()
        event = build_envelope(
            payment_id=pid, batch_id=batch_id, txn_ref=txn_ref, fmt=fmt, raw_message=msg.content,
            content_type=msg.content_type, amount=draft.amount, currency=draft.currency,
            direction="OUTWARD" if draft.debtor.address.country == "IN" else "INWARD",
        )
        contract.validate_inbound(event)  # a contract violation here is a generator bug

        now = utcnow()
        outbox_id = "obx_" + str(ULID())
        payment_doc = {
            "_id": pid, "source_system": "MOCK", "txn_ref": txn_ref, "format": fmt.value,
            "scenario_id": sc.id, "category": sc.category.value, "batch_id": batch_id,
            "expected": sc.expected.model_dump(mode="json"), "event": event,
            "validation": {"status": "INVALID" if issues else "VALID", "issues": [i.as_dict() for i in issues]},
            "publish": {"outbox_id": outbox_id, "status": "PENDING"},
            "duplicate_sent": False, "status_history": [],
            "created_at": now, "updated_at": now, "synthetic": True,
        }
        outbox_doc = {
            "_id": outbox_id, "payment_id": pid, "topic": self.s.producer.topic, "key": pid, "event": event,
            "headers": [{"k": k, "v": v.decode()} for k, v in kafka_headers(event)],
            "status": "PENDING", "attempts": 0, "last_error": None, "created_at": now, "published_at": None,
        }
        try:
            self._persist(payment_doc, outbox_doc)
        except DuplicateKeyError:
            # Sequence counters make this impossible unless something is badly wrong. Never overwrite.
            self.stats["duplicate_txn_ref"] += 1
            log.error("duplicate_txn_ref", txn_ref=txn_ref, payment_id=pid)
            result.errors.append(f"duplicate txn_ref {txn_ref}")
            return
        result.generated += 1
        result.payment_ids.append(pid)
        self.stats["generated"] += 1

        if self.publisher and self.s.producer.enabled:
            self.publisher.publish(outbox_doc)
            if self.rng.random() < self.s.generation.duplicate_rate:
                # Deliberate duplicate: same stored event (same event_id, same txn_ref).
                self.publisher.flush()  # let the first delivery finish so the re-publish is not skipped as in-flight
                self.publisher.publish(outbox_doc)
                self.payments.mark_duplicate_sent(pid)

    def _validation_ok(self, draft: PaymentDraft, issues) -> bool:
        if draft.category == Category.INVALID:
            expected = draft.expected.expected_issue_code
            if expected not in {i.code for i in issues}:
                log.error("invalid_scenario_did_not_fail", scenario=draft.scenario_id, expected=expected,
                          got=[i.code for i in issues])
                return False
            return True
        if issues:
            log.error("generator_bug_invalid_payment", scenario=draft.scenario_id, format=draft.format.value,
                      issues=[i.as_dict() for i in issues])
            return False
        return True

    @mongo_retry
    def _persist(self, payment_doc: dict[str, Any], outbox_doc: dict[str, Any]) -> None:
        def fn(session):
            self.payments.insert(payment_doc, session=session)
            self.outbox.insert(outbox_doc, session=session)

        self.uow.run(fn)
