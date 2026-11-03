"""Re-publishes outbox rows still PENDING after outbox.stale_after_seconds (crash/failed-delivery recovery)."""
from __future__ import annotations

import threading

from ..config import OutboxCfg
from ..logging import get_logger
from ..persistence.repositories import OutboxRepository
from .producer import KafkaPublisher

log = get_logger(__name__)


class OutboxRelay:
    def __init__(self, outbox: OutboxRepository, publisher: KafkaPublisher, cfg: OutboxCfg):
        self.outbox = outbox
        self.publisher = publisher
        self.cfg = cfg

    def relay_once(self) -> int:
        """Publish stale PENDING rows with their stored event JSON (event_id unchanged). Returns rows queued."""
        rows = self.outbox.stale_pending(self.cfg.stale_after_seconds, self.cfg.batch_size)
        queued = sum(1 for r in rows if self.publisher.publish(r))
        if rows:
            self.publisher.flush()
            log.info("outbox_relayed", stale=len(rows), queued=queued)
        return queued

    def run(self, stop: threading.Event) -> None:
        while not stop.is_set():
            try:
                self.relay_once()
            except Exception:  # noqa: BLE001 - keep the relay alive
                log.exception("outbox_relay_error")
            stop.wait(self.cfg.relay_interval_seconds)
