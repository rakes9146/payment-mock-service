from __future__ import annotations

from typing import Any

from ..domain.enums import Format
from ..domain.models import Bank, Party, PaymentDraft
from .base import CONTENT_TYPES, RawMessage, RenderContext, address_line, apply_raw_overrides, money


def domestic_side(party: Party, agent: Bank) -> dict[str, Any]:
    return {
        "ifsc": agent.id,
        "account_type": "10",
        "account_number": party.account_number,
        "name": party.name,
        "address": address_line(party.address),
    }


class NeftRenderer:
    format = Format.NEFT

    def render(self, draft: PaymentDraft, ctx: RenderContext) -> RawMessage:
        raw: dict[str, Any] = {
            "message_type": "N06",
            "utr": ctx.txn_ref,
            "transaction_date": ctx.created_at.strftime("%Y-%m-%d"),
            "amount": money(draft.amount),
            "currency": draft.currency,
            "sender": domestic_side(draft.debtor, draft.debtor_agent),
            "beneficiary": domestic_side(draft.creditor, draft.creditor_agent),
            "remittance_info": draft.narrative,
        }
        apply_raw_overrides(raw, draft.overrides)
        return RawMessage(raw, CONTENT_TYPES[Format.NEFT])
