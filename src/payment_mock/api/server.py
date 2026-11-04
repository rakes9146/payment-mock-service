"""Runs the FastAPI app with uvicorn in a background thread, next to the scheduler / consumer / relay threads."""
from __future__ import annotations

import threading

import uvicorn

from ..logging import get_logger
from .app import ApiContext, create_app

log = get_logger(__name__)


class ApiServer:
    def __init__(self, ctx: ApiContext):
        s = ctx.settings.api
        self.server = uvicorn.Server(uvicorn.Config(create_app(ctx), host=s.host, port=s.port, log_level="warning"))
        self.thread = threading.Thread(target=self.server.run, name="api", daemon=True)
        self.host, self.port = s.host, s.port

    def start(self) -> None:
        self.thread.start()
        log.info("api_started", swagger=f"http://localhost:{self.port}/docs", host=self.host, port=self.port)

    def stop(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=10)
