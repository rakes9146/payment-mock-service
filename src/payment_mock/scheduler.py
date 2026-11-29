"""Fixed-rate tick loop with graceful SIGINT/SIGTERM shutdown."""
from __future__ import annotations

import signal
import threading
import time
from collections.abc import Callable

from .logging import get_logger
from .services.control import GenerationControl, GenerationParams

log = get_logger(__name__)


def install_signal_handlers(stop: threading.Event) -> None:
    def handler(signum, _frame):  # noqa: ANN001
        log.info("shutdown_requested", signal=signum)
        stop.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, handler)
        except (ValueError, OSError):  # not in main thread / unsupported
            pass


def run_fixed_rate(
    tick: Callable[[int], object],
    interval_seconds: float,
    stop: threading.Event,
    max_ticks: int | None = None,
    on_stop: Callable[[], None] | None = None,
) -> int:
    """Call tick(n) every interval (fixed-rate: slow ticks do not drift the schedule). Returns ticks run."""
    n = 0
    next_at = time.monotonic()
    try:
        while not stop.is_set() and (max_ticks is None or n < max_ticks):
            n += 1
            try:
                tick(n)
            except Exception:  # noqa: BLE001 - a failing tick must not kill the scheduler
                log.exception("tick_failed", tick=n)
            next_at += interval_seconds
            if max_ticks is not None and n >= max_ticks:
                break
            if stop.wait(max(0.0, next_at - time.monotonic())):
                break
            if next_at < time.monotonic() - interval_seconds:  # fell far behind: resync, don't burst
                next_at = time.monotonic()
    finally:
        if on_stop:
            on_stop()
    return n


def run_controlled(
    tick: Callable[[int, GenerationParams], object],
    control: GenerationControl,
    stop: threading.Event,
    max_ticks: int | None = None,
    poll_seconds: float = 0.25,
) -> int:
    """Like run_fixed_rate, but the on/off switch and the rate come from `control` and can change while running.

    While disabled nothing is generated. Enabling starts a run at once, then one every `interval_seconds`.
    Returns the number of runs (stops early when max_ticks is reached, or `stop` is set).
    """
    n = 0
    last: float | None = None
    while not stop.is_set():
        p = control.params()
        if p.enabled:
            now = time.monotonic()
            if last is None or now - last >= p.interval_seconds:
                last = now
                n += 1
                try:
                    tick(n, p)
                except Exception:  # noqa: BLE001 - a failing run must not kill the scheduler
                    log.exception("tick_failed", tick=n)
                if max_ticks is not None and n >= max_ticks:
                    break
        else:
            last = None
        stop.wait(poll_seconds)
    return n
