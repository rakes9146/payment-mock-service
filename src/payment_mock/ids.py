"""Identifier factories. Reference formats are defined in references/message-formats.md section 1."""
from __future__ import annotations

import secrets
import uuid
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import uuid_utils
from ulid import ULID

IST = ZoneInfo("Asia/Kolkata")
PRODUCER = "payment-mock@1.0.0"


def now_ist() -> datetime:
    return datetime.now(IST)


def payment_id() -> str:
    return "pay_" + str(ULID())


def batch_id() -> str:
    return "bat_" + str(ULID())


def event_id() -> str:
    return str(uuid_utils.uuid7())


def uetr() -> str:
    return str(uuid.uuid4())


def traceparent() -> str:
    return f"00-{secrets.token_hex(16)}-{secrets.token_hex(8)}-01"


def utc_ts(dt: datetime | None = None) -> str:
    """RFC 3339 UTC, milliseconds, trailing Z."""
    dt = (dt or datetime.now(UTC)).astimezone(UTC)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def neft_ref(debtor_ifsc: str, d: datetime, seq: int) -> str:
    return f"{debtor_ifsc[:4]}N{d:%y}{d.timetuple().tm_yday:03d}{seq:06d}"


def rtgs_ref(debtor_ifsc: str, d: datetime, seq: int) -> str:
    return f"{debtor_ifsc[:4]}R5{d:%Y%m%d}{seq:08d}"


def mt103_ref(d: datetime, seq: int) -> str:
    return f"MT{d:%y%m%d}{seq:08d}"


def pacs008_ref(d: datetime, seq: int) -> str:
    return f"TX{d:%Y%m%d}{seq:08d}"


def pacs008_msg_id(debtor_bic8: str, d: datetime, seq: int) -> str:
    return f"{debtor_bic8}{d:%Y%m%d}{seq % 1_000_000:06d}"


def txn_ref(fmt: str, debtor_ifsc: str | None, d: datetime, seq: int) -> str:
    if fmt == "NEFT":
        assert debtor_ifsc
        return neft_ref(debtor_ifsc, d, seq)
    if fmt == "RTGS":
        assert debtor_ifsc
        return rtgs_ref(debtor_ifsc, d, seq)
    if fmt == "MT103":
        return mt103_ref(d, seq)
    if fmt == "PACS008":
        return pacs008_ref(d, seq)
    raise ValueError(f"unknown format {fmt}")
