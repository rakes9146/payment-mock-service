"""Repositories over mockdb. All take a pymongo (or mongomock) Database."""
from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

from ..scenarios.catalog import SEED_COLLECTIONS, Catalog


def utcnow() -> datetime:
    return datetime.now(UTC)


class CatalogRepository:
    def __init__(self, db):
        self.db = db

    def load(self) -> Catalog:
        docs = {c: list(self.db[c].find({})) for c in SEED_COLLECTIONS}
        return Catalog.from_documents(docs)

    def seed(self, seed_dir: Path) -> dict[str, int]:
        """Upsert seed files by _id (same result as mongoimport --mode upsert). Validates first."""
        docs = {c: json.loads((Path(seed_dir) / f"{c}.json").read_text(encoding="utf-8")) for c in SEED_COLLECTIONS}
        catalog = Catalog.from_documents(docs)  # unknown override keys etc. fail loudly here
        problems = catalog.check_integrity()
        if problems:
            raise ValueError("seed integrity problems: " + "; ".join(problems))
        counts = {}
        for coll, items in docs.items():
            for d in items:  # tiny collections: per-document upsert keeps mongomock compatibility
                self.db[coll].replace_one({"_id": d["_id"]}, d, upsert=True)
            counts[coll] = len(items)
        return counts


class CounterRepository:
    def __init__(self, db):
        self.col = db["counters"]

    def next_seq(self, fmt: str, day: str) -> int:
        """Atomic per-format/per-day sequence; survives restarts so references are never reused."""
        doc = self.col.find_one_and_update(
            {"_id": f"{fmt}:{day}"}, {"$inc": {"seq": 1}}, upsert=True, return_document=ReturnDocument.AFTER
        )
        return int(doc["seq"])


class PaymentRepository:
    def __init__(self, db):
        self.col = db["payments"]

    def insert(self, doc: dict[str, Any], session=None) -> None:
        self.col.insert_one(doc, session=session)

    def get(self, payment_id: str, session=None) -> dict | None:
        return self.col.find_one({"_id": payment_id}, session=session)

    def find_by_ref(self, source_system: str, txn_ref: str, session=None) -> dict | None:
        return self.col.find_one({"source_system": source_system, "txn_ref": txn_ref}, session=session)

    def update(self, payment_id: str, update: dict[str, Any], session=None) -> None:
        self.col.update_one({"_id": payment_id}, update, session=session)

    def mark_published(self, payment_id: str, partition: int, offset: int) -> None:
        now = utcnow()
        self.col.update_one(
            {"_id": payment_id},
            {"$set": {"publish.status": "PUBLISHED", "publish.partition": partition, "publish.offset": offset,
                      "publish.published_at": now, "updated_at": now}},
        )

    def mark_duplicate_sent(self, payment_id: str) -> None:
        self.col.update_one({"_id": payment_id}, {"$set": {"duplicate_sent": True}})

    def count_published(self, batch_id: str) -> int:
        return self.col.count_documents({"batch_id": batch_id, "publish.status": "PUBLISHED"})


class OutboxRepository:
    def __init__(self, db):
        self.col = db["outbox"]

    def insert(self, doc: dict[str, Any], session=None) -> None:
        self.col.insert_one(doc, session=session)

    def get(self, outbox_id: str) -> dict | None:
        return self.col.find_one({"_id": outbox_id})

    def record_attempt(self, outbox_id: str) -> None:
        self.col.update_one({"_id": outbox_id}, {"$inc": {"attempts": 1}})

    def mark_published(self, outbox_id: str, partition: int, offset: int) -> None:
        self.col.update_one(
            {"_id": outbox_id},
            {"$set": {"status": "PUBLISHED", "published_at": utcnow(), "partition": partition, "offset": offset,
                      "last_error": None}},
        )

    def mark_failed_attempt(self, outbox_id: str, error: str) -> None:
        """Leave the row PENDING so the relay retries it."""
        self.col.update_one({"_id": outbox_id}, {"$set": {"last_error": error}})

    def stale_pending(self, stale_after_seconds: float, limit: int) -> list[dict]:
        cutoff = utcnow() - timedelta(seconds=stale_after_seconds)
        return list(self.col.find({"status": "PENDING", "created_at": {"$lt": cutoff}}).sort("created_at", 1).limit(limit))

    def count(self, status: str) -> int:
        return self.col.count_documents({"status": status})


class BatchRepository:
    def __init__(self, db):
        self.col = db["batches"]

    def insert(self, doc: dict[str, Any]) -> None:
        self.col.insert_one(doc)

    def finish(self, batch_id: str, fields: dict[str, Any]) -> None:
        self.col.update_one({"_id": batch_id}, {"$set": {**fields, "finished_at": utcnow()}})


class GenerationRequestRepository:
    def __init__(self, db):
        self.col = db["generation_requests"]

    def create(self, doc: dict[str, Any]) -> bool:
        """False when the idempotency_key was already used (the request must not run twice)."""
        try:
            self.col.insert_one(doc)
            return True
        except DuplicateKeyError:
            return False


class ProcessedEventRepository:
    def __init__(self, db):
        self.col = db["processed_events"]

    def insert(self, consumer: str, event_id: str, session=None) -> None:
        """Raises DuplicateKeyError if already processed. In a Mongo transaction that error aborts the
        transaction, so callers must catch it *outside* the unit of work."""
        self.col.insert_one({"consumer": consumer, "event_id": event_id, "processed_at": utcnow()}, session=session)


class OrphanRepository:
    def __init__(self, db):
        self.col = db["orphan_statuses"]

    def insert(self, payment_id: str, txn_ref: str, event: dict[str, Any], session=None) -> None:
        self.col.insert_one(
            {"payment_id": payment_id, "txn_ref": txn_ref, "event": event, "received_at": utcnow()}, session=session
        )
