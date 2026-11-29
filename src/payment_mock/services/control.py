"""Runtime switch for the automatic generator: on/off and its rate, changeable from the API without a restart."""
from __future__ import annotations

import threading
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from ..config import GenerationCfg


@dataclass(frozen=True)
class GenerationParams:
    enabled: bool
    interval_seconds: float
    per_format_count: int
    formats: tuple[str, ...]


class GenerationControl:
    """Thread-safe state shared by the scheduler thread and the API. `run_lock` keeps two batches from running at once."""

    def __init__(self, cfg: GenerationCfg):
        self._lock = threading.Lock()
        self.run_lock = threading.Lock()
        self._enabled = cfg.enabled
        self._interval = float(cfg.interval_seconds)
        self._per_format = int(cfg.per_format_count)
        self._formats = tuple(cfg.formats)
        self._batches = 0
        self._generated = 0
        self._last_batch_id: str | None = None
        self._last_run_at: datetime | None = None
        self._enabled_at: datetime | None = datetime.now(UTC) if cfg.enabled else None

    def params(self) -> GenerationParams:
        with self._lock:
            return GenerationParams(self._enabled, self._interval, self._per_format, self._formats)

    def enable(self, interval_seconds: float | None = None, per_format_count: int | None = None,
               formats: list[str] | None = None) -> None:
        with self._lock:
            if interval_seconds is not None:
                self._interval = float(interval_seconds)
            if per_format_count is not None:
                self._per_format = int(per_format_count)
            if formats:
                self._formats = tuple(formats)
            if not self._enabled:
                self._enabled_at = datetime.now(UTC)
            self._enabled = True

    def disable(self) -> None:
        with self._lock:
            self._enabled = False

    def record(self, batch_id: str, generated: int) -> None:
        with self._lock:
            self._batches += 1
            self._generated += generated
            self._last_batch_id = batch_id
            self._last_run_at = datetime.now(UTC)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "automatic_generation_enabled": self._enabled,
                "interval_seconds": self._interval,
                "per_format_count": self._per_format,
                "formats": list(self._formats),
                "payments_per_run": self._per_format * len(self._formats),
                "batches_run": self._batches,
                "payments_generated": self._generated,
                "last_batch_id": self._last_batch_id,
                "last_run_at": self._last_run_at,
                "enabled_since": self._enabled_at if self._enabled else None,
            }
