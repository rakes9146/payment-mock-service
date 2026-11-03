"""Renderer protocol and helpers shared by all four formats."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, Protocol

from ..domain.enums import Format
from ..domain.models import Address, PaymentDraft

CONTENT_TYPES = {
    Format.NEFT: "application/json",
    Format.RTGS: "application/json",
    Format.MT103: "text/x-swift-mt",
    Format.PACS008: "application/xml",
}
FORMAT_VERSIONS = {
    Format.NEFT: "POC-NEFT-1.0",
    Format.RTGS: "POC-RTGS-1.0",
    Format.MT103: "POC-MT103-1.0",
    Format.PACS008: "pacs.008.001.08",
}


@dataclass(frozen=True)
class RenderContext:
    txn_ref: str
    seq: int
    created_at: datetime  # timezone-aware, Asia/Kolkata
    uetr: str


@dataclass(frozen=True)
class RawMessage:
    content: dict[str, Any] | str
    content_type: str


class FormatRenderer(Protocol):
    format: Format

    def render(self, draft: PaymentDraft, ctx: RenderContext) -> RawMessage: ...


def money(value: Decimal) -> str:
    return f"{value:.2f}"


def address_line(a: Address) -> str:
    """'14 Hill Road, Bandra West, Mumbai, Maharashtra 400050, IN'"""
    region = " ".join(x for x in (a.state, a.postcode) if x)
    return ", ".join(x for x in (a.street, a.town, region, a.country) if x)


def apply_raw_overrides(raw: dict[str, Any], overrides: dict[str, Any]) -> None:
    """Apply 'raw.a.b.c' dotted-path overrides to a domestic JSON message, last."""
    for key, value in overrides.items():
        if not key.startswith("raw."):
            continue
        *parents, leaf = key[4:].split(".")
        node = raw
        for p in parents:
            node = node[p]
        if leaf not in node:
            raise KeyError(f"override path {key} does not exist")
        node[leaf] = value


def get_renderer(fmt: Format) -> FormatRenderer:
    from .mt103 import Mt103Renderer
    from .neft import NeftRenderer
    from .pacs008 import Pacs008Renderer
    from .rtgs import RtgsRenderer

    renderers: dict[Format, FormatRenderer] = {
        Format.NEFT: NeftRenderer(),
        Format.RTGS: RtgsRenderer(),
        Format.MT103: Mt103Renderer(),
        Format.PACS008: Pacs008Renderer(),
    }
    return renderers[fmt]
