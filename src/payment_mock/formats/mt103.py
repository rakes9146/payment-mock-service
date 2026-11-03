"""SWIFT MT103 (simplified, legacy/contingency). Rules: references/message-formats.md section 4."""
from __future__ import annotations

import textwrap

from ..domain.enums import Format
from ..domain.models import Bank, Party, PaymentDraft
from .base import CONTENT_TYPES, RawMessage, RenderContext

CRLF = "\r\n"
LINE_MAX = 35


def wrap(text: str, width: int = LINE_MAX, first_width: int | None = None) -> list[str]:
    """Word-wrap upper-cased text; the first line may have a narrower width (tag prefixes)."""
    text = " ".join(text.upper().split())
    if first_width is None or first_width == width:
        return textwrap.wrap(text, width, break_long_words=True) or [""]
    head = textwrap.wrap(text, first_width, break_long_words=True)[:1] or [""]
    rest = text[len(head[0]):].strip()
    return head + (textwrap.wrap(rest, width, break_long_words=True) if rest else [])


def _party_lines(party: Party, name_override: str | None = None) -> list[str]:
    a = party.address
    name_lines = [name_override.upper()] if name_override else wrap(party.name)
    town = " ".join(x for x in (a.town, a.postcode) if x).upper()
    return [*name_lines, *wrap(a.street), town, a.country.upper()]


def _bic11(bank: Bank) -> str:
    return bank.bic11 or f"{bank.id}XXX"


class Mt103Renderer:
    format = Format.MT103

    def render(self, draft: PaymentDraft, ctx: RenderContext) -> RawMessage:
        next_bank: Bank = draft.intermediary_agent or draft.creditor_agent
        block1 = f"{{1:F01{draft.debtor_agent.id}A{_bic11(draft.debtor_agent)[8:]}0000000000}}"
        block2 = f"{{2:I103{next_bank.id}X{_bic11(next_bank)[8:]}N}}"
        block3 = f"{{3:{{121:{ctx.uetr}}}}}"

        lines: list[str] = [
            f":20:{ctx.txn_ref}",
            ":23B:CRED",
            f":32A:{ctx.created_at:%y%m%d}{draft.currency}{draft.amount:.2f}".replace(".", ","),
            f":50K:/{draft.debtor.account_number}",
            *_party_lines(draft.debtor),
            f":52A:{_bic11(draft.debtor_agent)}",
        ]
        if draft.intermediary_agent:
            lines.append(f":56A:{_bic11(draft.intermediary_agent)}")
        lines += [
            f":57A:{_bic11(draft.creditor_agent)}",
            f":59:/{draft.creditor.account_number}",
            *_party_lines(draft.creditor, draft.overrides.get("creditor_name_override")),
        ]
        narrative = wrap(draft.narrative)
        lines += [f":70:{narrative[0]}", *narrative[1:]]
        lines.append(":71A:SHA")
        if draft.instruction_for_next_agent:
            info = wrap(draft.instruction_for_next_agent, width=LINE_MAX - 2, first_width=LINE_MAX - 5)
            lines += [f":72:/BNF/{info[0]}", *(f"//{x}" for x in info[1:])]

        raw = f"{block1}{block2}{block3}{{4:{CRLF}" + CRLF.join(lines) + f"{CRLF}-}}"
        return RawMessage(raw, CONTENT_TYPES[Format.MT103])
