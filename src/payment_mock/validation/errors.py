from __future__ import annotations

from dataclasses import asdict, dataclass


@dataclass(frozen=True)
class ValidationIssue:
    code: str
    field: str
    message: str

    def as_dict(self) -> dict[str, str]:
        return asdict(self)


# Issue codes (references/message-formats.md section 6)
V_REQUIRED = "V-REQUIRED"
V_IFSC_FORMAT = "V-IFSC-FORMAT"
V_BIC_FORMAT = "V-BIC-FORMAT"
V_CURRENCY = "V-CURRENCY"
V_AMOUNT = "V-AMOUNT"
V_RTGS_MIN_AMOUNT = "V-RTGS-MIN-AMOUNT"
V_TEXT_LENGTH = "V-TEXT-LENGTH"
V_UTR_FORMAT = "V-UTR-FORMAT"
V_MT_HEADER = "V-MT-HEADER"
V_MT_TAG_MISSING = "V-MT-TAG-MISSING"
V_MT_LINE_LENGTH = "V-MT-LINE-LENGTH"
V_MT_CHARSET = "V-MT-CHARSET"
V_MT_32A = "V-MT-32A"
V_PACS008_XML = "V-PACS008-XML"
V_PACS008_REQUIRED = "V-PACS008-REQUIRED"
V_PACS008_XSD = "V-PACS008-XSD"
