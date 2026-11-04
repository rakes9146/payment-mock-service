"""The request for ONE hand-made payment (sent from Swagger). It is turned into the same PaymentDraft the generator uses."""
from __future__ import annotations

from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from .enums import Format


class CustomParty(BaseModel):
    """Debtor (payer) or creditor (beneficiary)."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=140, description="Name as it should appear in the message. NEFT/RTGS allow 50 characters.")
    account_number: str = Field("123456789012", min_length=1, max_length=34,
                                description="NEFT/RTGS need 9-18 digits. MT103 / pacs.008 accept an account or IBAN text.")
    kind: Literal["INDIVIDUAL", "ORGANISATION"] = "ORGANISATION"
    street: str = Field("1 Sample Street", min_length=1, max_length=70)
    town: str = Field("Mumbai", min_length=1, max_length=35)
    state: str | None = Field(None, max_length=35)
    postcode: str | None = Field(None, max_length=16)
    country: str = Field("IN", min_length=2, max_length=2, pattern="^[A-Za-z]{2}$", description="ISO country code, for example IN, AE, GB.")
    bank_code: str | None = Field(
        None,
        description="NEFT/RTGS: the IFSC (11 characters, for example FICT0001001). MT103/pacs.008: the BIC (8 or 11 characters, for example ZZDBAEAD). "
                    "Leave empty to use a safe default from the seed data.",
    )
    bank_name: str | None = Field(None, max_length=70, description="Only used when the bank code is not one of the seeded banks.")


class CustomPaymentRequest(BaseModel):
    """One payment, any of the four formats. The service builds a valid message from these values and publishes it."""

    model_config = ConfigDict(extra="forbid")

    format: Format = Field(description="NEFT, RTGS, MT103 or PACS008.")
    amount: Decimal = Field(gt=0, max_digits=15, decimal_places=2, description="RTGS needs at least 200000.00.")
    currency: str = Field("INR", min_length=3, max_length=3, pattern="^[A-Za-z]{3}$", description="NEFT and RTGS allow INR only.")
    narrative: str = Field(
        min_length=1, max_length=140,
        description="The free text of the payment: NEFT remittance_info, RTGS sender_to_receiver_info, MT103 :70:, pacs.008 RmtInf/Ustrd. "
                    "This is what the AI reads, so put the text you want to test here.",
    )
    instruction_for_next_agent: str | None = Field(
        None, max_length=140, description="MT103 field :72: and pacs.008 InstrForNxtAgt. Ignored by NEFT and RTGS.")
    debtor: CustomParty
    creditor: CustomParty
    intermediary_bank_code: str | None = Field(None, description="Optional intermediary BIC (MT103 :56A:, pacs.008 IntrmyAgt1). Cross-border only.")
    send_even_if_invalid: bool = Field(
        False, description="false: a message that fails format validation is refused with the reasons. true: it is still sent, "
                           "to see how the orchestrator handles a bad message.")
    note: str | None = Field(None, max_length=200, description="Your own label for this test. Kept with the payment, never sent to Kafka.")
