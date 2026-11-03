"""Syntax-only field rules. Validators never judge sanctions content (e.g. 'XXXX' is syntactically valid)."""
from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation

IFSC_RE = re.compile(r"^[A-Z]{4}0[A-Z0-9]{6}$")
BIC_RE = re.compile(r"^[A-Z]{4}[A-Z]{2}[A-Z0-9]{2}([A-Z0-9]{3})?$")
UUID4_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
AMOUNT_RE = re.compile(r"^\d{1,15}\.\d{2}$")
ACCOUNT_RE = re.compile(r"^\d{9,18}$")
MT_32A_RE = re.compile(r"^\d{6}[A-Z]{3}\d{1,12},\d{0,2}$")
SWIFT_X_RE = re.compile(r"^[A-Za-z0-9/\-?:().,'+ ]*$")

TXN_REF_RE = {
    "NEFT": re.compile(r"^[A-Z]{4}N\d{11}$"),  # 16
    "RTGS": re.compile(r"^[A-Z]{4}R5\d{16}$"),  # 22
    "MT103": re.compile(r"^MT\d{14}$"),  # 16
    "PACS008": re.compile(r"^TX\d{16}$"),  # 18
}
CURRENCY_DECIMALS = {"JPY": 0, "KWD": 3, "BHD": 3}
RTGS_MIN = Decimal("200000.00")


def is_ifsc(v: object) -> bool:
    return isinstance(v, str) and bool(IFSC_RE.match(v))


def is_bic(v: object) -> bool:
    return isinstance(v, str) and bool(BIC_RE.match(v))


def is_positive_amount(v: object) -> bool:
    if not isinstance(v, str) or not AMOUNT_RE.match(v):
        return False
    try:
        return Decimal(v) > 0
    except InvalidOperation:
        return False


def decimals_for(currency: str) -> int:
    return CURRENCY_DECIMALS.get(currency, 2)
