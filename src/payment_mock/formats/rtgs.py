from __future__ import annotations

from typing import Any

from ..domain.enums import Format
from ..domain.models import PaymentDraft
from .base import CONTENT_TYPES, RawMessage, RenderContext, apply_raw_overrides, money
from .neft import domestic_side


class RtgsRenderer:
    format = Format.RTGS

    def render(self, draft: PaymentDraft, ctx: RenderContext) -> RawMessage:
        raw: dict[str, Any] = {
            "message_type": "R41",
            "utr": ctx.txn_ref,
            "value_date": ctx.created_at.strftime("%Y-%m-%d"),
            "amount": money(draft.amount),
            "currency": draft.currency,
            "sender": domestic_side(draft.debtor, draft.debtor_agent),
            "beneficiary": domestic_side(draft.creditor, draft.creditor_agent),
            "sender_to_receiver_info": draft.narrative,
        }
        apply_raw_overrides(raw, draft.overrides)
        return RawMessage(raw, CONTENT_TYPES[Format.RTGS])
