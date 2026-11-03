from __future__ import annotations

from decimal import Decimal
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from .enums import Category, Format

ALLOWED_OVERRIDE_KEYS = {"debtor_party_id", "creditor_party_id", "creditor_name_override", "omit_element"}


class Bank(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)
    id: str = Field(alias="_id")
    code_type: str
    bank_name: str
    country: str
    town: str | None = None
    bic11: str | None = None
    screening_note: str | None = None

    @property
    def code(self) -> str:
        """IFSC (11 chars) or BIC11, as written into messages."""
        return self.bic11 or self.id


class Address(BaseModel):
    street: str
    town: str
    state: str | None = None
    postcode: str | None = None
    country: str


class Party(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)
    id: str = Field(alias="_id")
    kind: str
    name: str
    address: Address
    account_number: str
    ifsc_ref: str | None = None
    bic_ref: str | None = None
    tags: list[str] = []
    dob: str | None = None
    nationality: str | None = None
    place_of_birth: str | None = None
    watchlist_ref: str | None = None


class Amount(BaseModel):
    value: Decimal
    currency: str


class Expected(BaseModel):
    model_config = ConfigDict(extra="allow")
    validation: str
    expected_issue_code: str | None = None
    first_detected_stage: str | None = None
    triggering_rules: list[str] = []
    floors: list[str] = []
    review_tier: str | None = None
    final_state: str
    screening_outcome: str | None = None
    likely_disposition: str | None = None
    security_event: bool = False
    maps_to_test_case: str | None = None
    rule_status: str


class Scenario(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)
    id: str = Field(alias="_id")
    name: str
    category: Category
    formats: list[Format]
    enabled: bool
    debtor_party_id: str
    creditor_party_id: str
    debtor_agent_ref: str | None = None
    creditor_agent_ref: str | None = None
    intermediary_agent_ref: str | None = None
    narrative: str | None = None
    instruction_for_next_agent: str | None = None
    amount: Amount | None = None
    format_overrides: dict[str, dict[str, Any]] = {}
    expected: Expected

    @field_validator("format_overrides")
    @classmethod
    def _known_override_keys(cls, v: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
        for fmt, ov in v.items():
            if fmt not in Format.__members__:
                raise ValueError(f"format_overrides: unknown format {fmt!r}")
            for key in ov:
                if key not in ALLOWED_OVERRIDE_KEYS and not key.startswith("raw."):
                    raise ValueError(f"format_overrides[{fmt}]: unknown key {key!r}")
        return v

    @model_validator(mode="after")
    def _invalid_has_issue_code(self) -> Scenario:
        if self.category == Category.INVALID and not self.expected.expected_issue_code:
            raise ValueError("INVALID scenario needs expected.expected_issue_code")
        return self


class PaymentDraft(BaseModel):
    """Everything a renderer needs. Never serialised into Kafka."""

    scenario_id: str
    category: Category
    format: Format
    expected: Expected
    debtor: Party
    creditor: Party
    debtor_agent: Bank
    creditor_agent: Bank
    intermediary_agent: Bank | None = None
    narrative: str
    instruction_for_next_agent: str | None = None
    amount: Decimal
    currency: str
    overrides: dict[str, Any] = {}


class StatusUpdate(BaseModel):
    """Flattened PaymentStatusChanged event (envelope ids + payload)."""

    event_id: str
    payment_id: str
    txn_ref: str
    source_system: str
    state: str
    previous_state: str | None
    is_terminal: bool
    disposition: str | None = None
    reason_code: str | None = None
    screening_outcome: str | None = None
    review_tier: str | None = None
    payment_version: int
    alert_id: str | None = None
    applied_decision_id: str | None = None
    producer: str | None = None
    timestamp: str | None = None
