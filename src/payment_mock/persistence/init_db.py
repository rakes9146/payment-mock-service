"""Idempotent collections, validators and indexes for mockdb.

Mirror of db/mongo-init.js so no Mongo tools are needed on the host. Keep both in sync.
"""
from __future__ import annotations

from typing import Any

from pymongo import ASCENDING as ASC
from pymongo import DESCENDING as DESC
from pymongo.database import Database

FORMATS = ["NEFT", "RTGS", "MT103", "PACS008"]
CATEGORIES = ["CLEAN", "LEVEL_1_BASE", "LEVEL_2_ADVANCED", "LEVEL_3_HUMAN_REVIEW", "INVALID"]
PAYMENT_CATEGORIES = [*CATEGORIES, "CUSTOM"]   # CUSTOM = hand-made through the Swagger API
DAY = 24 * 3600


def _v(schema: dict[str, Any]) -> dict[str, Any]:
    return {"$jsonSchema": schema}


VALIDATORS: dict[str, dict[str, Any] | None] = {
    "banks": _v({
        "bsonType": "object", "required": ["_id", "code_type", "bank_name", "country", "synthetic"],
        "properties": {"code_type": {"enum": ["IFSC", "BIC8"]},
                       "country": {"bsonType": "string", "pattern": "^[A-Z]{2}$"}, "synthetic": {"enum": [True]}}}),
    "parties": _v({
        "bsonType": "object", "required": ["_id", "kind", "name", "address", "account_number", "tags", "synthetic"],
        "properties": {"kind": {"enum": ["INDIVIDUAL", "ORGANISATION"]},
                       "address": {"bsonType": "object", "required": ["street", "town", "country"]},
                       "tags": {"bsonType": "array"}, "synthetic": {"enum": [True]}}}),
    "scenarios": _v({
        "bsonType": "object",
        "required": ["_id", "category", "formats", "enabled", "debtor_party_id", "creditor_party_id", "expected"],
        "properties": {"category": {"enum": CATEGORIES},
                       "formats": {"bsonType": "array", "minItems": 1, "items": {"enum": FORMATS}},
                       "enabled": {"bsonType": "bool"},
                       "expected": {"bsonType": "object", "required": ["validation", "final_state", "rule_status"]}}}),
    "narratives": None,
    "message_formats": None,
    "payments": _v({
        "bsonType": "object",
        "required": ["_id", "source_system", "txn_ref", "format", "scenario_id", "category", "batch_id", "event",
                     "validation", "created_at", "synthetic"],
        "properties": {"_id": {"bsonType": "string", "pattern": "^pay_[0-9A-HJKMNP-TV-Z]{26}$"},
                       "source_system": {"bsonType": "string"}, "txn_ref": {"bsonType": "string"},
                       "format": {"enum": FORMATS}, "category": {"enum": PAYMENT_CATEGORIES},
                       "validation": {"bsonType": "object", "required": ["status", "issues"]},
                       "synthetic": {"enum": [True]}}}),
    "outbox": _v({
        "bsonType": "object", "required": ["_id", "payment_id", "topic", "key", "event", "status", "created_at", "attempts"],
        "properties": {"status": {"enum": ["PENDING", "PUBLISHED", "FAILED"]}, "attempts": {"bsonType": "int"}}}),
    "batches": None,
    "generation_requests": None,
    "processed_events": None,
    "orphan_statuses": None,
    "counters": None,
}

# (collection, keys, options)
INDEXES: list[tuple[str, list[tuple[str, int]], dict[str, Any]]] = [
    ("banks", [("code_type", ASC), ("country", ASC)], {}),
    ("parties", [("tags", ASC)], {}),
    ("parties", [("watchlist_ref", ASC)], {"sparse": True}),
    ("scenarios", [("category", ASC), ("enabled", ASC), ("formats", ASC)], {}),
    ("narratives", [("category", ASC), ("formats", ASC)], {}),
    ("payments", [("source_system", ASC), ("txn_ref", ASC)], {"unique": True, "name": "uq_source_txn_ref"}),
    ("payments", [("batch_id", ASC)], {}),
    ("payments", [("status.state", ASC), ("updated_at", DESC)], {}),
    ("payments", [("scenario_id", ASC), ("created_at", DESC)], {}),
    ("payments", [("category", ASC), ("format", ASC), ("created_at", DESC)], {}),
    ("payments", [("verification.match", ASC)], {"sparse": True}),
    ("payments", [("created_at", ASC)], {"expireAfterSeconds": 90 * DAY, "name": "ttl_90d"}),
    ("outbox", [("status", ASC), ("created_at", ASC)], {}),
    ("outbox", [("payment_id", ASC)], {}),
    ("outbox", [("published_at", ASC)], {"expireAfterSeconds": 7 * DAY, "name": "ttl_published_7d"}),
    ("batches", [("started_at", DESC)], {}),
    ("batches", [("request_id", ASC)], {"sparse": True}),
    ("generation_requests", [("requested_at", DESC)], {}),
    ("generation_requests", [("idempotency_key", ASC)], {"unique": True, "sparse": True}),
    ("processed_events", [("consumer", ASC), ("event_id", ASC)], {"unique": True, "name": "uq_consumer_event"}),
    ("processed_events", [("processed_at", ASC)], {"expireAfterSeconds": 30 * DAY, "name": "ttl_30d"}),
    ("orphan_statuses", [("payment_id", ASC)], {}),
    ("orphan_statuses", [("received_at", ASC)], {"expireAfterSeconds": 30 * DAY}),
]


def init_db(db: Database, *, apply_validators: bool = True) -> list[str]:
    """Create collections/validators/indexes; safe to run repeatedly. Returns a log of actions."""
    log: list[str] = []
    existing = set(db.list_collection_names())
    for name, validator in VALIDATORS.items():
        opts: dict[str, Any] = {}
        if validator and apply_validators:
            opts = {"validator": validator, "validationLevel": "moderate", "validationAction": "error"}
        if name not in existing:
            db.create_collection(name, **opts)
            log.append(f"created {name}")
        elif opts:
            db.command("collMod", name, **opts)
            log.append(f"updated validator {name}")
    for coll, keys, options in INDEXES:
        db[coll].create_index(keys, **options)
    log.append(f"ensured {len(INDEXES)} indexes")
    return log
