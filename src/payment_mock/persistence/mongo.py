"""Mongo client, unit-of-work (transactions) and transient-error retry."""
from __future__ import annotations

from collections.abc import Callable
from typing import Any, Protocol, TypeVar

from pymongo import MongoClient
from pymongo.errors import AutoReconnect, ConnectionFailure, ServerSelectionTimeoutError
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from ..config import Settings

T = TypeVar("T")

TRANSIENT = (AutoReconnect, ConnectionFailure, ServerSelectionTimeoutError)
mongo_retry = retry(
    retry=retry_if_exception_type(TRANSIENT),
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=0.5, max=5),
    reraise=True,
)


def make_client(settings: Settings) -> MongoClient:
    return MongoClient(
        settings.mongo.uri,
        tz_aware=True,
        serverSelectionTimeoutMS=settings.mongo.server_selection_timeout_ms,
        appname=settings.app.instance_id,
    )


class UnitOfWork(Protocol):
    def run(self, fn: Callable[[Any], T]) -> T: ...


class MongoUnitOfWork:
    """Runs fn(session) in a majority/snapshot transaction (needs a replica set)."""

    def __init__(self, client: MongoClient):
        self.client = client

    def run(self, fn: Callable[[Any], T]) -> T:
        with self.client.start_session() as session:
            return session.with_transaction(
                lambda s: fn(s),
                read_concern=ReadConcern("snapshot"),
                write_concern=WriteConcern("majority"),
            )


class NullUnitOfWork:
    """Test double for mongomock, which has no transactions: runs fn without a session."""

    def run(self, fn: Callable[[Any], T]) -> T:
        return fn(None)
