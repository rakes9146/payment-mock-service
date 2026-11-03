"""Per-format validation: validate(format, raw_message) -> list[ValidationIssue]."""
from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from lxml import etree

from ..config import PROJECT_ROOT
from ..domain.enums import Format
from . import errors as E
from .errors import ValidationIssue as Issue
from .field_rules import (
    ACCOUNT_RE,
    MT_32A_RE,
    RTGS_MIN,
    SWIFT_X_RE,
    TXN_REF_RE,
    UUID4_RE,
    decimals_for,
    is_bic,
    is_ifsc,
    is_positive_amount,
)

PACS_NS = "urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08"
XSD_PATH = PROJECT_ROOT / "schemas" / "xsd" / "pacs.008.001.08.xsd"


# --------------------------------------------------------------------------- NEFT / RTGS
def _validate_domestic(fmt: Format, raw: Any) -> list[Issue]:
    issues: list[Issue] = []
    if not isinstance(raw, dict):
        return [Issue(E.V_REQUIRED, "raw_message", "domestic message must be a JSON object")]
    neft = fmt == Format.NEFT
    date_key = "transaction_date" if neft else "value_date"
    info_key = "remittance_info" if neft else "sender_to_receiver_info"
    required = ["message_type", "utr", date_key, "amount", "currency", "sender", "beneficiary", info_key]
    for k in required:
        if k not in raw:
            issues.append(Issue(E.V_REQUIRED, k, f"missing required key {k}"))
    if issues:
        return issues

    if raw["message_type"] != ("N06" if neft else "R41"):
        issues.append(Issue(E.V_REQUIRED, "message_type", "unexpected message_type"))
    if not TXN_REF_RE[fmt.value].match(str(raw["utr"])):
        issues.append(Issue(E.V_UTR_FORMAT, "utr", f"utr {raw['utr']!r} does not match {fmt.value} pattern"))
    if raw["currency"] != "INR":
        issues.append(Issue(E.V_CURRENCY, "currency", f"{fmt.value} allows INR only, got {raw['currency']}"))
    if not is_positive_amount(raw["amount"]):
        issues.append(Issue(E.V_AMOUNT, "amount", "amount must be a positive 2-decimal string"))
    elif not neft and Decimal(raw["amount"]) < RTGS_MIN:
        issues.append(Issue(E.V_RTGS_MIN_AMOUNT, "amount", f"RTGS minimum is {RTGS_MIN}"))
    for side in ("sender", "beneficiary"):
        party = raw[side]
        if not isinstance(party, dict):
            issues.append(Issue(E.V_REQUIRED, side, "must be an object"))
            continue
        for k in ("ifsc", "account_type", "account_number", "name", "address"):
            if k not in party:
                issues.append(Issue(E.V_REQUIRED, f"{side}.{k}", f"missing {side}.{k}"))
        if "ifsc" in party and not is_ifsc(party["ifsc"]):
            issues.append(Issue(E.V_IFSC_FORMAT, f"{side}.ifsc", f"invalid IFSC {party['ifsc']!r}"))
        if "name" in party and not 1 <= len(str(party["name"])) <= 50:
            issues.append(Issue(E.V_TEXT_LENGTH, f"{side}.name", "name must be 1-50 chars"))
        if "account_number" in party and not ACCOUNT_RE.match(str(party["account_number"])):
            issues.append(Issue(E.V_REQUIRED, f"{side}.account_number", "account must be 9-18 digits"))
    info = str(raw[info_key])
    if len(info) > 140:
        issues.append(Issue(E.V_TEXT_LENGTH, info_key, "free text over 140 chars"))
    if not neft and not info.strip():
        issues.append(Issue(E.V_REQUIRED, info_key, "RTGS requires a stated purpose"))
    return issues


# --------------------------------------------------------------------------- MT103
MT_HEADER_RE = re.compile(
    r"^\{1:F01[A-Z0-9]{12}\d{10}\}\{2:I103[A-Z0-9]{12}N\}"
    r"\{3:\{121:[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\}\}\{4:\r\n"
)
TAG_RE = re.compile(r"^:(\d{2}[A-Z]?):(.*)$")
MT_MANDATORY = ["20", "23B", "32A", "50K", "57A", "59", "71A"]


def _validate_mt103(raw: Any) -> list[Issue]:
    if not isinstance(raw, str):
        return [Issue(E.V_MT_HEADER, "raw_message", "MT103 must be a string")]
    m = MT_HEADER_RE.match(raw)
    if not m:
        return [Issue(E.V_MT_HEADER, "blocks 1-3", "block 1/2/3/4 header malformed")]
    issues: list[Issue] = []
    body = raw[m.end():]
    if not body.endswith("\r\n-}"):
        issues.append(Issue(E.V_MT_TAG_MISSING, "block 4", "block 4 must end with CRLF '-}'"))
        return issues
    body = body[: -len("\r\n-}")]

    fields: dict[str, list[str]] = {}
    current: str | None = None
    for line in body.split("\r\n"):
        t = TAG_RE.match(line)
        if t:
            current = t.group(1)
            fields.setdefault(current, [])
            content = t.group(2)
        else:
            content = line
            if current is None:
                issues.append(Issue(E.V_MT_HEADER, "block 4", "text before first tag"))
                continue
        fields[current].append(content)
        if len(content) > 35:
            issues.append(Issue(E.V_MT_LINE_LENGTH, f":{current}:", f"line over 35 chars ({len(content)})"))
        if not SWIFT_X_RE.match(content):
            issues.append(Issue(E.V_MT_CHARSET, f":{current}:", f"character outside Swift x-charset in {content!r}"))

    for tag in MT_MANDATORY:
        if tag not in fields:
            issues.append(Issue(E.V_MT_TAG_MISSING, f":{tag}:", f"mandatory tag :{tag}: missing"))
    if issues and any(i.code == E.V_MT_TAG_MISSING for i in issues):
        return issues

    ref = fields["20"][0]
    if len(ref) > 16 or ref.startswith("/") or ref.endswith("/") or "//" in ref:
        issues.append(Issue(E.V_UTR_FORMAT, ":20:", "':20:' max 16 chars, no leading/trailing '/' or '//'"))
    elif not TXN_REF_RE["MT103"].match(ref):
        issues.append(Issue(E.V_UTR_FORMAT, ":20:", "':20:' does not match MT103 reference pattern"))
    if not MT_32A_RE.match(fields["32A"][0]):
        issues.append(Issue(E.V_MT_32A, ":32A:", f"malformed :32A: {fields['32A'][0]!r}"))
    for tag in ("50K", "59"):
        lines = fields[tag]
        text_lines = lines[1:] if lines and lines[0].startswith("/") else lines
        if len(text_lines) > 4:
            issues.append(Issue(E.V_TEXT_LENGTH, f":{tag}:", "more than 4 name/address lines"))
    if len(fields.get("70", [])) > 4:
        issues.append(Issue(E.V_TEXT_LENGTH, ":70:", "more than 4 lines"))
    if len(fields.get("72", [])) > 6:
        issues.append(Issue(E.V_TEXT_LENGTH, ":72:", "more than 6 lines"))
    for tag in ("52A", "56A", "57A"):
        for line in fields.get(tag, [])[:1]:
            if not is_bic(line):
                issues.append(Issue(E.V_BIC_FORMAT, f":{tag}:", f"invalid BIC {line!r}"))
    return issues


# --------------------------------------------------------------------------- pacs.008
_P = {"p": PACS_NS}
_REQUIRED_PATHS = [
    "p:FIToFICstmrCdtTrf/p:GrpHdr/p:MsgId",
    "p:FIToFICstmrCdtTrf/p:GrpHdr/p:CreDtTm",
    "p:FIToFICstmrCdtTrf/p:GrpHdr/p:NbOfTxs",
    "p:FIToFICstmrCdtTrf/p:GrpHdr/p:SttlmInf/p:SttlmMtd",
    "p:FIToFICstmrCdtTrf/p:CdtTrfTxInf/p:PmtId/p:EndToEndId",
    "p:FIToFICstmrCdtTrf/p:CdtTrfTxInf/p:PmtId/p:TxId",
    "p:FIToFICstmrCdtTrf/p:CdtTrfTxInf/p:PmtId/p:UETR",
    "p:FIToFICstmrCdtTrf/p:CdtTrfTxInf/p:IntrBkSttlmAmt",
    "p:FIToFICstmrCdtTrf/p:CdtTrfTxInf/p:ChrgBr",
    "p:FIToFICstmrCdtTrf/p:CdtTrfTxInf/p:Dbtr/p:Nm",
    "p:FIToFICstmrCdtTrf/p:CdtTrfTxInf/p:DbtrAgt",
    "p:FIToFICstmrCdtTrf/p:CdtTrfTxInf/p:CdtrAgt",
    "p:FIToFICstmrCdtTrf/p:CdtTrfTxInf/p:Cdtr/p:Nm",
]


def _validate_pacs008(raw: Any, xsd_path: Path | None = None) -> list[Issue]:
    if not isinstance(raw, str):
        return [Issue(E.V_PACS008_XML, "raw_message", "pacs.008 must be an XML string")]
    parser = etree.XMLParser(resolve_entities=False, no_network=True)
    try:
        root = etree.fromstring(raw.encode("utf-8"), parser)
    except etree.XMLSyntaxError as e:
        return [Issue(E.V_PACS008_XML, "Document", f"not well-formed: {e}")]
    if root.tag != f"{{{PACS_NS}}}Document":
        return [Issue(E.V_PACS008_XML, "Document", f"wrong root/namespace: {root.tag}")]

    issues: list[Issue] = []
    for path in _REQUIRED_PATHS:
        el = root.find(path, _P)
        if el is None:
            issues.append(Issue(E.V_PACS008_REQUIRED, path.replace("p:", ""), "required element missing"))
        elif el.tag.endswith("Agt") is False and not (el.text or "").strip():
            issues.append(Issue(E.V_PACS008_REQUIRED, path.replace("p:", ""), "required element empty"))
    if issues:
        return issues

    tx = root.find("p:FIToFICstmrCdtTrf/p:CdtTrfTxInf", _P)
    assert tx is not None
    if root.findtext("p:FIToFICstmrCdtTrf/p:GrpHdr/p:NbOfTxs", namespaces=_P) != "1":
        issues.append(Issue(E.V_PACS008_REQUIRED, "GrpHdr/NbOfTxs", "NbOfTxs must be 1"))
    if not UUID4_RE.match(tx.findtext("p:PmtId/p:UETR", namespaces=_P) or ""):
        issues.append(Issue(E.V_PACS008_REQUIRED, "PmtId/UETR", "UETR must be a UUIDv4"))
    if not TXN_REF_RE["PACS008"].match(tx.findtext("p:PmtId/p:TxId", namespaces=_P) or ""):
        issues.append(Issue(E.V_UTR_FORMAT, "PmtId/TxId", "TxId does not match pacs.008 pattern"))
    if tx.findtext("p:ChrgBr", namespaces=_P) not in {"DEBT", "CRED", "SHAR", "SLEV"}:
        issues.append(Issue(E.V_PACS008_REQUIRED, "ChrgBr", "ChrgBr must be DEBT|CRED|SHAR|SLEV"))

    amt = tx.find("p:IntrBkSttlmAmt", _P)
    assert amt is not None
    ccy = amt.get("Ccy")
    if not ccy:
        issues.append(Issue(E.V_PACS008_REQUIRED, "IntrBkSttlmAmt/@Ccy", "currency attribute missing"))
    else:
        try:
            value = Decimal(amt.text or "")
            if value <= 0 or -value.as_tuple().exponent != decimals_for(ccy):  # type: ignore[operator]
                raise InvalidOperation
        except InvalidOperation:
            issues.append(Issue(E.V_AMOUNT, "IntrBkSttlmAmt", f"amount must be positive with {ccy} decimals"))

    for el in root.iter(f"{{{PACS_NS}}}Nm"):
        if len(el.text or "") > 140:
            issues.append(Issue(E.V_TEXT_LENGTH, "Nm", "Nm over 140 chars"))
    for el in root.iter(f"{{{PACS_NS}}}Ustrd"):
        if len(el.text or "") > 140:
            issues.append(Issue(E.V_TEXT_LENGTH, "RmtInf/Ustrd", "Ustrd over 140 chars"))
    for el in root.iter(f"{{{PACS_NS}}}BICFI"):
        if not is_bic(el.text):
            issues.append(Issue(E.V_BIC_FORMAT, "BICFI", f"invalid BICFI {el.text!r}"))

    xsd = xsd_path or XSD_PATH
    if xsd.exists():
        schema = etree.XMLSchema(etree.parse(str(xsd)))
        if not schema.validate(root):
            issues.append(Issue(E.V_PACS008_XSD, "Document", str(schema.error_log)))
    return issues


# --------------------------------------------------------------------------- dispatcher
def validate(fmt: Format | str, raw: Any) -> list[Issue]:
    fmt = Format(fmt)
    if fmt in (Format.NEFT, Format.RTGS):
        return _validate_domestic(fmt, raw)
    if fmt == Format.MT103:
        return _validate_mt103(raw)
    return _validate_pacs008(raw)


def xsd_available() -> bool:
    return XSD_PATH.exists()
