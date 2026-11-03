"""Standard event envelope (references/kafka-contracts.md section 2)."""
from __future__ import annotations

import json
from decimal import Decimal
from typing import Any

from .. import ids
from ..domain.enums import Format
from ..formats.base import FORMAT_VERSIONS

SCHEMA_VERSION = "1.0.0"
EVENT_VERSION = 1


def build_envelope(
    *,
    payment_id: str,
    batch_id: str,
    txn_ref: str,
    fmt: Format,
    raw_message: dict[str, Any] | str,
    content_type: str,
    amount: Decimal,
    currency: str,
    direction: str,
) -> dict[str, Any]:
    """PaymentSubmitted envelope. The payload deliberately holds no scenario/category/expected data."""
    return {
        "event_id": ids.event_id(),
        "event_type": "PaymentSubmitted",
        "event_version": EVENT_VERSION,
        "correlation_id": payment_id,
        "causation_id": None,
        "payment_id": payment_id,
        "screening_request_id": None,
        "producer": ids.PRODUCER,
        "timestamp": ids.utc_ts(),
        "schema_version": SCHEMA_VERSION,
        "trace_context": {"traceparent": ids.traceparent()},
        "payload": {
            "source_system": "MOCK",
            "txn_ref": txn_ref,
            "format": fmt.value,
            "format_version": FORMAT_VERSIONS[fmt],
            "channel": "DOMESTIC" if fmt.domestic else "CROSS_BORDER",
            "direction": direction,
            "amount": {"value": f"{amount:.2f}", "currency": currency},
            "content_type": content_type,
            "raw_message": raw_message,
            "batch_id": batch_id,
            "synthetic": True,
            "simplified": True,
        },
    }


def kafka_headers(event: dict[str, Any]) -> list[tuple[str, bytes]]:
    return [
        ("event_type", event["event_type"].encode()),
        ("schema_version", event["schema_version"].encode()),
        ("content-type", b"application/json"),
        ("x-synthetic", b"true"),
        ("traceparent", event["trace_context"]["traceparent"].encode()),
    ]


def serialise(event: dict[str, Any]) -> bytes:
    return json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
