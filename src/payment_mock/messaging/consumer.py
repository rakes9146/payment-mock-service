"""StatusConsumer: payment.status.v1 -> StatusService, poison messages -> DLQ, manual commit after DB write."""
from __future__ import annotations

import base64
import json
import threading
from typing import Any, Protocol

from .. import ids
from ..config import Settings
from ..logging import get_logger
from ..services.status_service import StatusService
from ..validation import contract
from .envelope import SCHEMA_VERSION, kafka_headers, serialise

log = get_logger(__name__)
UNKNOWN_PAYMENT_ID = "pay_" + "0" * 26  # schema requires a payment_id; used when none can be recovered


class ConsumerLike(Protocol):
    def subscribe(self, topics: list[str]) -> None: ...
    def poll(self, timeout: float = ...) -> Any: ...
    def commit(self, message: Any = ..., asynchronous: bool = ...) -> Any: ...
    def close(self) -> None: ...


class DlqProducerLike(Protocol):
    def produce(self, topic: str, value: bytes | None = ..., key: bytes | None = ..., headers: Any = ...) -> None: ...
    def flush(self, timeout: float = ...) -> int: ...


class StatusConsumer:
    def __init__(self, consumer: Any, service: StatusService, dlq: Any, settings: Settings):
        self.consumer = consumer
        self.service = service
        self.dlq = dlq
        self.s = settings
        self.processed_count = 0
        self.dead_lettered = 0

    # -------------------------------------------------------------- loop
    def run(self, stop: threading.Event) -> None:
        self.consumer.subscribe([self.s.consumer.topic])
        log.info("consumer_started", topic=self.s.consumer.topic, group=self.s.consumer.group_id)
        try:
            while not stop.is_set():
                msg = self.consumer.poll(self.s.consumer.poll_timeout_seconds)
                if msg is None:
                    continue
                if msg.error():
                    log.warning("consumer_error", error=str(msg.error()))
                    continue
                self.handle(msg)
        finally:
            self.consumer.close()

    # -------------------------------------------------------------- one message
    def handle(self, msg: Any) -> None:
        """Exceptions from the Mongo write propagate (offset NOT committed) -> the process stops and restarts.
        Poison messages are dead-lettered and committed. Never DLQ because Mongo is down."""
        raw = msg.value()
        event, error = self._parse(raw)
        if error:
            self._dead_letter(msg, *error)
        else:
            assert event is not None
            outcome = self.service.apply(event)
            self.processed_count += 1
            log.info("status_applied", payment_id=event["payment_id"], state=event["payload"]["state"],
                     version=event["payload"]["payment_version"], outcome=str(outcome))
        self.consumer.commit(message=msg, asynchronous=False)

    def _parse(self, raw: bytes | None) -> tuple[dict[str, Any] | None, tuple[str, str] | None]:
        try:
            event = json.loads(raw or b"")
        except (ValueError, UnicodeDecodeError) as e:
            return None, ("JSON_DECODE", str(e))
        if not isinstance(event, dict) or event.get("event_type") != "PaymentStatusChanged":
            got = event.get("event_type") if isinstance(event, dict) else type(event).__name__
            return None, ("UNKNOWN_EVENT_TYPE", f"unexpected event_type {got!r}")
        errors = contract.errors_for("status", event)
        if errors:
            return None, ("SCHEMA_VALIDATION", "; ".join(errors)[:900])
        return event, None

    # -------------------------------------------------------------- DLQ
    def _dead_letter(self, msg: Any, error_class: str, detail: str) -> None:
        raw = msg.value() or b""
        original: dict[str, Any] = {}
        try:
            parsed = json.loads(raw)
            original = parsed if isinstance(parsed, dict) else {}
        except (ValueError, UnicodeDecodeError):
            pass
        key = msg.key().decode() if msg.key() else None
        payment_id = original.get("payment_id")
        if not (isinstance(payment_id, str) and payment_id.startswith("pay_") and len(payment_id) == 30):
            payment_id = key if key and key.startswith("pay_") and len(key) == 30 else UNKNOWN_PAYMENT_ID
        causation = original.get("event_id") if isinstance(original.get("event_id"), str) else None
        event = {
            "event_id": ids.event_id(), "event_type": "DeadLettered", "event_version": 1,
            "correlation_id": payment_id, "causation_id": causation, "payment_id": payment_id,
            "screening_request_id": None, "producer": ids.PRODUCER, "timestamp": ids.utc_ts(),
            "schema_version": SCHEMA_VERSION, "trace_context": {"traceparent": ids.traceparent()},
            "payload": {
                "original_topic": msg.topic(), "original_partition": msg.partition(), "original_offset": msg.offset(),
                "consumer_group": self.s.consumer.group_id, "error_class": error_class, "error_detail": detail,
                "attempts": 1, "retryable": False,
                "original_value_base64": base64.b64encode(raw).decode(),
            },
        }
        contract.validate_dead_letter(event)
        self.dlq.produce(self.s.consumer.dlq_topic, value=serialise(event), key=key.encode() if key else None,
                         headers=kafka_headers(event))
        self.dlq.flush(10)
        self.dead_lettered += 1
        log.warning("dead_lettered", error_class=error_class, partition=msg.partition(), offset=msg.offset())
