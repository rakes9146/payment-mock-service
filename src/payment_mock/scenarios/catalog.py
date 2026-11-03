"""In-memory snapshot of the seed (reference) collections."""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ..domain.enums import Format
from ..domain.models import Bank, Party, Scenario

SEED_COLLECTIONS = ("banks", "parties", "scenarios", "narratives", "message_formats")


@dataclass
class Catalog:
    banks: dict[str, Bank] = field(default_factory=dict)
    parties: dict[str, Party] = field(default_factory=dict)
    scenarios: dict[str, Scenario] = field(default_factory=dict)
    narratives: list[dict[str, Any]] = field(default_factory=list)
    message_formats: dict[str, dict[str, Any]] = field(default_factory=dict)

    @classmethod
    def from_documents(cls, docs: dict[str, list[dict[str, Any]]]) -> Catalog:
        return cls(
            banks={d["_id"]: Bank.model_validate(d) for d in docs["banks"]},
            parties={d["_id"]: Party.model_validate(d) for d in docs["parties"]},
            scenarios={d["_id"]: Scenario.model_validate(d) for d in docs["scenarios"]},
            narratives=list(docs["narratives"]),
            message_formats={d["_id"]: d for d in docs["message_formats"]},
        )

    @classmethod
    def from_seed_dir(cls, seed_dir: Path) -> Catalog:
        return cls.from_documents(
            {c: json.loads((Path(seed_dir) / f"{c}.json").read_text(encoding="utf-8")) for c in SEED_COLLECTIONS}
        )

    def check_integrity(self) -> list[str]:
        """Referential integrity of scenarios -> parties/banks. Empty list means OK."""
        problems: list[str] = []
        for sc in self.scenarios.values():
            for ref in (sc.debtor_party_id, sc.creditor_party_id):
                if ref not in self.parties:
                    problems.append(f"{sc.id}: unknown party {ref}")
            for bref in (sc.debtor_agent_ref, sc.creditor_agent_ref, sc.intermediary_agent_ref):
                if bref and bref not in self.banks:
                    problems.append(f"{sc.id}: unknown bank {bref}")
            for fmt, ov in sc.format_overrides.items():
                for key in ("debtor_party_id", "creditor_party_id"):
                    if key in ov and ov[key] not in self.parties:
                        problems.append(f"{sc.id}[{fmt}]: unknown party {ov[key]}")
        for p in self.parties.values():
            for aref in (p.ifsc_ref, p.bic_ref):
                if aref and aref not in self.banks:
                    problems.append(f"{p.id}: unknown bank {aref}")
        for fmt in Format:
            if fmt.value not in self.message_formats:
                problems.append(f"message_formats missing {fmt.value}")
        return problems

    def enabled_scenarios(self, fmt: Format, category: str, include_invalid: bool = False) -> list[Scenario]:
        out = []
        for sc in self.scenarios.values():
            if fmt not in sc.formats or sc.category.value != category:
                continue
            if sc.enabled or (include_invalid and sc.category.value == "INVALID"):
                out.append(sc)
        return sorted(out, key=lambda s: s.id)
