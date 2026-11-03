"""ISO 20022 pacs.008.001.08 (CBPR+-style subset), built with lxml. Rules: message-formats.md section 5."""
from __future__ import annotations

from lxml import etree

from .. import ids
from ..domain.enums import Format
from ..domain.models import Bank, Party, PaymentDraft
from .base import CONTENT_TYPES, RawMessage, RenderContext, money

NS = "urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08"
XML_DECL = '<?xml version="1.0" encoding="UTF-8"?>'


def _q(tag: str) -> str:
    return f"{{{NS}}}{tag}"


def _sub(parent: etree._Element, tag: str, text: str | None = None, **attrs: str) -> etree._Element:
    el = etree.SubElement(parent, _q(tag))
    for k, v in attrs.items():
        el.set(k, v)
    if text is not None:
        el.text = text
    return el


def _agent(parent: etree._Element, tag: str, bank: Bank) -> None:
    fin = _sub(_sub(parent, tag), "FinInstnId")
    _sub(fin, "BICFI", bank.bic11 or f"{bank.id}XXX")


def _party(parent: etree._Element, tag: str, party: Party, with_birth: bool = False) -> None:
    p = _sub(parent, tag)
    _sub(p, "Nm", party.name)
    a = _sub(p, "PstlAdr")
    _sub(a, "StrtNm", party.address.street)
    if party.address.postcode:
        _sub(a, "PstCd", party.address.postcode)
    _sub(a, "TwnNm", party.address.town)
    _sub(a, "Ctry", party.address.country)
    if with_birth and party.kind == "INDIVIDUAL" and party.dob:
        birth = _sub(_sub(_sub(p, "Id"), "PrvtId"), "DtAndPlcOfBirth")
        _sub(birth, "BirthDt", party.dob)
        _sub(birth, "CityOfBirth", party.place_of_birth or party.address.town)
        _sub(birth, "CtryOfBirth", party.nationality or party.address.country)


def _account(parent: etree._Element, tag: str, number: str) -> None:
    _sub(_sub(_sub(_sub(parent, tag), "Id"), "Othr"), "Id", number)


def _omit(tx: etree._Element, path: str) -> None:
    node = tx.find("/".join(f"p:{seg}" for seg in path.split("/")), {"p": NS})
    if node is None:
        raise KeyError(f"omit_element path {path} not found")
    parent = node.getparent()
    assert parent is not None
    parent.remove(node)


class Pacs008Renderer:
    format = Format.PACS008

    def render(self, draft: PaymentDraft, ctx: RenderContext) -> RawMessage:
        d = ctx.created_at
        root = etree.Element(_q("Document"), nsmap={None: NS})  # type: ignore[dict-item]
        doc = _sub(root, "FIToFICstmrCdtTrf")

        hdr = _sub(doc, "GrpHdr")
        _sub(hdr, "MsgId", ids.pacs008_msg_id(draft.debtor_agent.id, d, ctx.seq))
        _sub(hdr, "CreDtTm", d.replace(microsecond=0).isoformat())
        _sub(hdr, "NbOfTxs", "1")
        _sub(_sub(hdr, "SttlmInf"), "SttlmMtd", "INDA")

        tx = _sub(doc, "CdtTrfTxInf")
        pmt = _sub(tx, "PmtId")
        _sub(pmt, "InstrId", f"INSTR-{d:%Y%m%d}-{ctx.seq % 1_000_000:06d}")
        _sub(pmt, "EndToEndId", f"E2E-{d:%Y%m%d}-{ctx.seq % 1_000_000:06d}")
        _sub(pmt, "TxId", ctx.txn_ref)
        _sub(pmt, "UETR", ctx.uetr)
        _sub(tx, "IntrBkSttlmAmt", money(draft.amount), Ccy=draft.currency)
        _sub(tx, "IntrBkSttlmDt", d.strftime("%Y-%m-%d"))
        _sub(tx, "ChrgBr", "SHAR")
        _agent(tx, "InstgAgt", draft.debtor_agent)
        _agent(tx, "InstdAgt", draft.intermediary_agent or draft.creditor_agent)
        if draft.intermediary_agent:
            _agent(tx, "IntrmyAgt1", draft.intermediary_agent)
        _party(tx, "Dbtr", draft.debtor)
        _account(tx, "DbtrAcct", draft.debtor.account_number)
        _agent(tx, "DbtrAgt", draft.debtor_agent)
        _agent(tx, "CdtrAgt", draft.creditor_agent)
        _party(tx, "Cdtr", draft.creditor, with_birth=True)
        _account(tx, "CdtrAcct", draft.creditor.account_number)
        if draft.instruction_for_next_agent:
            _sub(_sub(tx, "InstrForNxtAgt"), "InstrInf", draft.instruction_for_next_agent)
        _sub(_sub(tx, "RmtInf"), "Ustrd", draft.narrative)

        if "omit_element" in draft.overrides:
            _omit(tx, draft.overrides["omit_element"])

        xml = XML_DECL + etree.tostring(root, encoding="unicode")
        return RawMessage(xml, CONTENT_TYPES[Format.PACS008])
