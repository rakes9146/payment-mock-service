"""KafkaPublisher: publishes stored outbox rows; delivery callbacks update the outbox."""
from __future__ import annotations

import threading
from typing import Any, Protocol

from ..logging import get_logger
from ..persistence.repositories import OutboxRepository, PaymentRepository
from .envelope import serialise

log = get_logger(__name__)


class ProducerLike(Protocol):
    def produce(self, topic: str, value: bytes | None = ..., key: bytes | None = ..., headers: Any = ...,
                on_delivery: Any = ...) -> None: ...
    def poll(self, timeout: float = ...) -> int: ...
    def flush(self, timeout: float = ...) -> int: ...


class KafkaPublisher:
    def __init__(self, producer: Any, outbox: OutboxRepository, payments: PaymentRepository,
                 flush_timeout: float = 10):
        self.producer = producer
        self.outbox = outbox
        self.payments = payments
        self.flush_timeout = flush_timeout
        self._inflight: set[str] = set()
        self._lock = threading.Lock()

    def is_inflight(self, outbox_id: str) -> bool:
        with self._lock:
            return outbox_id in self._inflight

    def publish(self, row: dict[str, Any]) -> bool:
        """Produce the stored event (same event_id every time). Returns False if it could not be queued."""
        oid, pid = row["_id"], row["payment_id"]
        with self._lock:
            if oid in self._inflight:
                return False
            self._inflight.add(oid)
        self.outbox.record_attempt(oid)

        def on_delivery(err, msg) -> None:
            with self._lock:
                self._inflight.discard(oid)
            if err is not None:
                log.warning("publish_failed", payment_id=pid, outbox_id=oid, error=str(err))
                self.outbox.mark_failed_attempt(oid, str(err))
                return
            self.outbox.mark_published(oid, msg.partition(), msg.offset())
            self.payments.mark_published(pid, msg.partition(), msg.offset())

        headers = [(h["k"], h["v"].encode()) for h in row.get("headers", [])]
        value = serialise(row["event"])
        for attempt in (1, 2):
            try:
                self.producer.produce(row["topic"], value=value, key=row["key"].encode(), headers=headers,
                                      on_delivery=on_delivery)
                break
            except BufferError:  # local queue full: serve callbacks, retry once
                self.producer.poll(1.0)
                if attempt == 2:
                    return self._fail(oid, pid, "producer queue full")
            except Exception as e:  # noqa: BLE001 - leave PENDING; the relay retries
                return self._fail(oid, pid, repr(e))
        self.producer.poll(0)
        return True

    def _fail(self, oid: str, pid: str, error: str) -> bool:
        with self._lock:
            self._inflight.discard(oid)
        log.warning("publish_not_queued", payment_id=pid, outbox_id=oid, error=error)
        self.outbox.mark_failed_attempt(oid, error)
        return False

    def poll(self, timeout: float = 0) -> int:
        return self.producer.poll(timeout)

    def flush(self) -> int:
        return self.producer.flush(self.flush_timeout)
