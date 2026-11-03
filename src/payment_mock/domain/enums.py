from __future__ import annotations

from enum import StrEnum


class Format(StrEnum):
    NEFT = "NEFT"
    RTGS = "RTGS"
    MT103 = "MT103"
    PACS008 = "PACS008"

    @property
    def domestic(self) -> bool:
        return self in (Format.NEFT, Format.RTGS)


class Category(StrEnum):
    CLEAN = "CLEAN"
    LEVEL_1_BASE = "LEVEL_1_BASE"
    LEVEL_2_ADVANCED = "LEVEL_2_ADVANCED"
    LEVEL_3_HUMAN_REVIEW = "LEVEL_3_HUMAN_REVIEW"
    INVALID = "INVALID"


class Stage(StrEnum):
    STAGE_BASE = "STAGE_BASE"
    STAGE_ADVANCED = "STAGE_ADVANCED"


class ReviewTier(StrEnum):
    NONE = "NONE"
    ANALYST = "ANALYST"
    OFFICER = "OFFICER"


class PaymentState(StrEnum):
    RECEIVED = "RECEIVED"
    VALIDATION_FAILED = "VALIDATION_FAILED"
    BASE_SCREENING = "BASE_SCREENING"
    ADVANCED_SCREENING = "ADVANCED_SCREENING"
    AI_SCREENING = "AI_SCREENING"
    SCREENING = "SCREENING"  # orchestrator's combined base+advanced screening state
    AI_REVIEW = "AI_REVIEW"  # orchestrator's AI review state
    SCREENING_INCOMPLETE = "SCREENING_INCOMPLETE"
    REVIEW_PENDING_L2 = "REVIEW_PENDING_L2"
    REVIEW_PENDING_L3 = "REVIEW_PENDING_L3"
    RFI_PENDING = "RFI_PENDING"
    RELEASED = "RELEASED"
    REJECTED = "REJECTED"
    BLOCKED = "BLOCKED"
    PROCESSING_ERROR = "PROCESSING_ERROR"


TERMINAL_STATES = {
    PaymentState.RELEASED,
    PaymentState.REJECTED,
    PaymentState.BLOCKED,
    PaymentState.VALIDATION_FAILED,
}
REVIEW_STATES = {PaymentState.REVIEW_PENDING_L2, PaymentState.REVIEW_PENDING_L3}
