"""JSON Schema (draft 2020-12) validation of every event against contracts/schemas."""
from __future__ import annotations

import json
from functools import lru_cache
from typing import Any

from jsonschema import Draft202012Validator

from ..config import PROJECT_ROOT

SCHEMA_DIR = PROJECT_ROOT / "contracts" / "schemas"
SCHEMA_FILES = {
    "inbound": "payments.inbound.v1.schema.json",
    "status": "payment.status.v1.schema.json",
    "dead_letter": "dead-letter.v1.schema.json",
    "envelope": "event-envelope.schema.json",
}


class ContractError(ValueError):
    def __init__(self, schema: str, errors: list[str]):
        super().__init__(f"{schema} contract violation: " + "; ".join(errors))
        self.schema = schema
        self.errors = errors


@lru_cache
def _validator(name: str) -> Draft202012Validator:
    schema = json.loads((SCHEMA_DIR / SCHEMA_FILES[name]).read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=Draft202012Validator.FORMAT_CHECKER)


def errors_for(name: str, event: Any) -> list[str]:
    return [
        f"{'/'.join(str(p) for p in e.absolute_path) or '<root>'}: {e.message[:200]}"
        for e in sorted(_validator(name).iter_errors(event), key=lambda e: list(e.absolute_path))
    ]


def validate_event(name: str, event: Any) -> None:
    errs = errors_for(name, event)
    if errs:
        raise ContractError(name, errs)


def validate_inbound(event: Any) -> None:
    validate_event("inbound", event)


def validate_status(event: Any) -> None:
    validate_event("status", event)


def validate_dead_letter(event: Any) -> None:
    validate_event("dead_letter", event)
