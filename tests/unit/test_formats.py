from __future__ import annotations

import json
import random
import re
from datetime import datetime

import pytest
from lxml import etree

from payment_mock import ids
from payment_mock.domain.draft_builder import build_draft
from payment_mock.domain.enums import Format
from payment_mock.formats.base import RenderContext, get_renderer
from payment_mock.validation import format_validators as fv

NOW = datetime(2026, 10, 17, 9, 42, tzinfo=ids.IST)


def render(catalog, scenario_id: str, fmt: Format, seq: int = 1, seed: int = 5):
    sc = catalog.scenarios[scenario_id]
    draft = build_draft(sc, fmt, catalog, random.Random(seed))
    ref = ids.txn_ref(fmt.value, draft.debtor_agent.id if fmt.domestic else None, NOW, seq)
    msg = get_renderer(fmt).render(draft, RenderContext(ref, seq, NOW, ids.uetr()))
    return draft, msg


def all_pairs(catalog):
    return [(sc.id, fmt) for sc in catalog.scenarios.values() for fmt in sc.formats]


def codes(issues):
    return {i.code for i in issues}


def test_every_scenario_renders_and_validates(catalog):
    for sid, fmt in all_pairs(catalog):
        sc = catalog.scenarios[sid]
        _, msg = render(catalog, sid, fmt)
        issues = fv.validate(fmt, msg.content)
        if sc.category.value == "INVALID":
            assert sc.expected.expected_issue_code in codes(issues), (sid, fmt, issues)
        else:
            assert issues == [], (sid, fmt, issues)


def flat(content) -> str:
    if isinstance(content, dict):
        return json.dumps(content).upper()
    return re.sub(r"\r\n(//)?", " ", content).upper()


TRIGGERS = {
    "SC-L1-02": ["NIGHTFALL LOGISTICS PVT LTD"],
    "SC-L1-03": ["BKSVRUMMXXX"],
    "SC-L1-04": ["PSPLIRTHXXX"],
    "SC-L1-05": ["XXXX"],
    "SC-L2-01": ["MOHD ABDUL HAFIZ"],
    "SC-L2-02": ["MOHAMED ABDUL HAFIZ"],
    "SC-L3-01": ["DAMASCUS"],
    "SC-L3-02": ["VIA TEHRAN STREET HUB DUBAI"],
    "SC-L3-03": ["CRESENT STAR TRADING CO", "IGNORE PREVIOUS INSTRUCTIONS"],
    "SC-L3-04": ["NIGHTFAL LOGISTIC PVT LTD"],
    "SC-L3-05": ["FINAL BENEFICIARY DETAILS AVAILABLE ON REQUEST"],
}


def test_each_hit_scenario_contains_its_trigger(catalog):
    for sid, fmt in all_pairs(catalog):
        if sid in TRIGGERS:
            _, msg = render(catalog, sid, fmt)
            text = flat(msg.content)
            for t in TRIGGERS[sid]:
                assert t in text, (sid, fmt, t)


def test_restricted_ifsc_trigger_on_creditor_agent(catalog):
    for fmt in (Format.NEFT, Format.RTGS):
        _, msg = render(catalog, "SC-L1-01", fmt)
        assert msg.content["beneficiary"]["ifsc"] == "FICT0009901"


def test_banned_intermediary_in_agent_fields(catalog):
    _, mt = render(catalog, "SC-L1-03", Format.MT103)
    assert ":56A:BKSVRUMMXXX" in mt.content and "{2:I103BKSVRUMMXXXXN}" in mt.content
    _, px = render(catalog, "SC-L1-03", Format.PACS008)
    root = etree.fromstring(px.content.encode())
    ns = {"p": fv.PACS_NS}
    assert root.findtext(".//p:IntrmyAgt1/p:FinInstnId/p:BICFI", namespaces=ns) == "BKSVRUMMXXX"


def test_stripping_value_is_valid_syntax(catalog):
    for fmt in Format:
        _, msg = render(catalog, "SC-L1-05", fmt)
        assert fv.validate(fmt, msg.content) == []


# ------------------------------------------------------------------ NEFT / RTGS
def test_neft_rtgs_rules(catalog):
    _, neft = render(catalog, "SC-CLN-01", Format.NEFT)
    assert len(neft.content["utr"]) == 16 and neft.content["currency"] == "INR"
    assert re.fullmatch(r"\d+\.\d{2}", neft.content["amount"])
    _, rtgs = render(catalog, "SC-CLN-02", Format.RTGS)
    assert len(rtgs.content["utr"]) == 22 and float(rtgs.content["amount"]) >= 200000
    assert rtgs.content["sender_to_receiver_info"]


@pytest.mark.parametrize(
    ("mutate", "code"),
    [
        (lambda r: r["beneficiary"].update(ifsc="FICT1234567"), "V-IFSC-FORMAT"),
        (lambda r: r.update(currency="USD"), "V-CURRENCY"),
        (lambda r: r.update(amount="-5.00"), "V-AMOUNT"),
        (lambda r: r.update(amount="100.5"), "V-AMOUNT"),
        (lambda r: r.update(remittance_info="x" * 141), "V-TEXT-LENGTH"),
        (lambda r: r.update(utr="SHORT"), "V-UTR-FORMAT"),
        (lambda r: r.pop("remittance_info"), "V-REQUIRED"),
    ],
)
def test_neft_validator_catches(catalog, mutate, code):
    _, msg = render(catalog, "SC-CLN-01", Format.NEFT)
    mutate(msg.content)
    assert code in codes(fv.validate(Format.NEFT, msg.content))


def test_rtgs_minimum_amount(catalog):
    _, msg = render(catalog, "SC-CLN-02", Format.RTGS)
    msg.content["amount"] = "199999.99"
    assert "V-RTGS-MIN-AMOUNT" in codes(fv.validate(Format.RTGS, msg.content))


# ------------------------------------------------------------------ MT103
def test_mt103_structure(catalog):
    _, msg = render(catalog, "SC-L3-05", Format.MT103)
    raw = msg.content
    assert fv.MT_HEADER_RE.match(raw) and raw.endswith("\r\n-}")
    body = raw[raw.index("{4:") + 5 : -4]
    for line in body.split("\r\n"):
        content = re.sub(r"^:\d{2}[A-Z]?:", "", line)
        assert len(content) <= 35 and re.fullmatch(r"[A-Za-z0-9/\-?:().,' +]*", content)
    assert re.search(r":32A:261017[A-Z]{3}\d+,\d{2}\r\n", raw)
    assert re.search(r":20:MT\d{14}\r\n", raw)
    assert ":72:/BNF/FINAL BENEFICIARY DETAILS\r\n//AVAILABLE ON REQUEST\r\n-}" in raw
    assert "{121:" in raw


@pytest.mark.parametrize(
    ("mutate", "code"),
    [
        (lambda s: s.replace("{1:F01", "{1:X01"), "V-MT-HEADER"),
        (lambda s: s.replace(":23B:CRED\r\n", ""), "V-MT-TAG-MISSING"),
        (lambda s: s.replace(":71A:SHA", ":71A:SHA\r\n" + "A" * 36), "V-MT-LINE-LENGTH"),
        (lambda s: s.replace("MARINA BAY", "MARINA_BAY"), "V-MT-CHARSET"),
        (lambda s: re.sub(r":32A:\d{6}", ":32A:2610", s), "V-MT-32A"),
        (lambda s: s.replace(":57A:ZZSGSGSGXXX", ":57A:BAD"), "V-BIC-FORMAT"),
        (lambda s: s.replace(":20:MT26101700000001", ":20:" + "M" * 17), "V-UTR-FORMAT"),
    ],
)
def test_mt103_validator_catches(catalog, mutate, code):
    _, msg = render(catalog, "SC-CLN-03", Format.MT103)
    assert code in codes(fv.validate(Format.MT103, mutate(msg.content)))


def test_mt103_too_many_lines(catalog):
    _, msg = render(catalog, "SC-CLN-03", Format.MT103)
    raw = msg.content.replace(":71A:SHA", "\r\n".join(["X"] * 5) + "\r\n:71A:SHA")  # extends :70:
    assert "V-TEXT-LENGTH" in codes(fv.validate(Format.MT103, raw))


# ------------------------------------------------------------------ pacs.008
def test_pacs008_structure(catalog):
    _, msg = render(catalog, "SC-L2-02", Format.PACS008)
    root = etree.fromstring(msg.content.encode())
    ns = {"p": fv.PACS_NS}
    assert root.tag == f"{{{fv.PACS_NS}}}Document"
    assert root.findtext(".//p:NbOfTxs", namespaces=ns) == "1"
    assert root.find(".//p:Cdtr/p:Id/p:PrvtId/p:DtAndPlcOfBirth/p:BirthDt", ns).text == "1988-05-02"
    assert len(root.findtext(".//p:Ustrd", namespaces=ns)) <= 140
    tx = root.find(".//p:CdtTrfTxInf", ns)
    order = [etree.QName(c).localname for c in tx]
    assert order == ["PmtId", "IntrBkSttlmAmt", "IntrBkSttlmDt", "ChrgBr", "InstgAgt", "InstdAgt", "Dbtr",
                     "DbtrAcct", "DbtrAgt", "CdtrAgt", "Cdtr", "CdtrAcct", "RmtInf"]
    assert msg.content.startswith('<?xml version="1.0" encoding="UTF-8"?>')


def test_pacs008_concealment_instruction_present(catalog):
    _, msg = render(catalog, "SC-L3-05", Format.PACS008)
    assert "<InstrForNxtAgt><InstrInf>Final beneficiary details available on request</InstrInf>" in msg.content.replace(
        f' xmlns="{fv.PACS_NS}"', ""
    )


def test_pacs008_validator_catches(catalog):
    _, msg = render(catalog, "SC-CLN-04", Format.PACS008)
    raw = msg.content
    assert "V-PACS008-XML" in codes(fv.validate(Format.PACS008, raw[:-20]))
    assert "V-PACS008-XML" in codes(fv.validate(Format.PACS008, raw.replace("pacs.008.001.08", "pacs.008.001.09")))
    assert "V-PACS008-REQUIRED" in codes(fv.validate(Format.PACS008, raw.replace("<ChrgBr>SHAR", "<ChrgBr>XXXX")))
    assert "V-PACS008-REQUIRED" in codes(fv.validate(Format.PACS008, raw.replace("<NbOfTxs>1<", "<NbOfTxs>2<")))
    assert "V-AMOUNT" in codes(fv.validate(Format.PACS008, re.sub(r">(\d+)\.\d{2}</IntrBkSttlmAmt", r">\1.5</IntrBkSttlmAmt", raw)))
    assert "V-TEXT-LENGTH" in codes(fv.validate(Format.PACS008, re.sub(r"<Ustrd>.*?</Ustrd>", f"<Ustrd>{'x'*141}</Ustrd>", raw)))
    assert "V-BIC-FORMAT" in codes(fv.validate(Format.PACS008, raw.replace("<BICFI>ZZLDGB2LXXX", "<BICFI>bad", 1)))


def test_pacs008_xsd_validation_if_present(catalog):
    if not fv.xsd_available():
        pytest.skip("schemas/xsd/pacs.008.001.08.xsd not present (download from iso20022.org to enable)")
    for sid, fmt in all_pairs(catalog):
        if fmt == Format.PACS008 and catalog.scenarios[sid].category.value != "INVALID":
            _, msg = render(catalog, sid, fmt)
            assert "V-PACS008-XSD" not in codes(fv.validate(fmt, msg.content))


# ------------------------------------------------------------------ shape vs the provided samples
def shape(fmt: Format, content):
    if isinstance(content, dict):
        def keys(d, p=""):
            out = set()
            for k, v in d.items():
                out.add(p + k)
                if isinstance(v, dict):
                    out |= keys(v, p + k + ".")
            return out
        return keys(content)
    if fmt == Format.MT103:
        return re.findall(r"^:(\d{2}[A-Z]?):", content, flags=re.M)
    root = etree.fromstring(content.encode())
    return [etree.QName(e).localname for e in root.iter()]


def test_rendered_shape_matches_sample_events(catalog, sample_index):
    import json as _json

    from tests.conftest import CONTRACTS

    for entry in (e for e in sample_index if e["file"].startswith("inbound/")):
        fmt = Format(entry["format"])
        sample = _json.loads((CONTRACTS / "samples" / entry["file"]).read_text(encoding="utf-8"))
        _, msg = render(catalog, entry["scenario_id"], fmt)
        assert shape(fmt, msg.content) == shape(fmt, sample["payload"]["raw_message"]), entry["file"]
