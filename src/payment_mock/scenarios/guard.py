"""Clean-name guard (references/scenarios.md section 5): CLEAN data must never look like a watchlist entry."""
from __future__ import annotations

import re
import unicodedata

from rapidfuzz.distance import JaroWinkler

from .catalog import Catalog

WATCHLIST_NAMES = [
    "MOHAMMAD ABDUL HAFEEZ", "MUHAMMAD ABDUL HAFEEZ", "M A HAFEEZ",
    "VIKTOR ANDREYEVICH SOKOLOV", "VICTOR SOKOLOV", "VIKTOR SOKOLOW",
    "HUSSAIN ALI REZAEI", "HUSAIN ALI REZAI",
    "NIGHTFALL LOGISTICS", "NIGHTFALL FREIGHT SERVICES",
    "CRESCENT STAR TRADING", "CRESCENT STAR GENERAL TRADING",
    "VOLKOV MARITIME HOLDINGS", "VOLKOV MARINE HOLDINGS",
]
LOCATION_HIT_WORDS = [
    "IRAN", "TEHRAN", "BANDAR ABBAS", "NORTH KOREA", "DPRK", "PYONGYANG", "NAMPO", "SYRIA", "DAMASCUS",
    "ALEPPO", "LATAKIA", "CUBA", "HAVANA", "CRIMEA", "SEVASTOPOL", "SIMFEROPOL", "DONETSK", "LUHANSK",
]
BANNED_BIC8 = {"BKSVRUMM", "PSPLIRTH"}
RESTRICTED_IFSC = {"FICT0009901"}
SANCTIONED_COUNTRIES = {"KP", "IR", "SY", "CU"}
THRESHOLD = 0.85

_EXPAND = {"PVT": "PRIVATE", "LTD": "LIMITED", "CO": "COMPANY", "MOHD": "MOHAMMAD"}
_DROP = {"PRIVATE", "LIMITED", "LLC", "COMPANY", "FZE", "INC", "PLC"}


def normalise(name: str) -> str:
    s = unicodedata.normalize("NFKC", name).upper()
    s = re.sub(r"[^\w\s]", " ", s)
    tokens = [_EXPAND.get(t, t) for t in s.split()]
    return " ".join(t for t in tokens if t not in _DROP)


def similarity(a: str, b: str) -> float:
    return JaroWinkler.similarity(normalise(a), normalise(b))


def clean_party_ids(catalog: Catalog) -> set[str]:
    ids: set[str] = set()
    for sc in catalog.scenarios.values():
        if sc.category.value != "CLEAN":
            continue
        ids.update((sc.debtor_party_id, sc.creditor_party_id))
        for ov in sc.format_overrides.values():
            ids.update(v for k, v in ov.items() if k in ("debtor_party_id", "creditor_party_id"))
    return ids


def clean_data_violations(catalog: Catalog) -> list[str]:
    """Every problem found in CLEAN scenarios/narratives; empty means the guard passes."""
    problems: list[str] = []
    for pid in sorted(clean_party_ids(catalog)):
        party = catalog.parties[pid]
        for wl in WATCHLIST_NAMES:
            score = similarity(party.name, wl)
            if score >= THRESHOLD:
                problems.append(f"{pid} '{party.name}' ~ '{wl}' ({score:.2f})")
        if party.address.country in SANCTIONED_COUNTRIES:
            problems.append(f"{pid}: sanctioned country {party.address.country}")
        for ref in (party.ifsc_ref, party.bic_ref):
            if ref in BANNED_BIC8 or ref in RESTRICTED_IFSC:
                problems.append(f"{pid}: restricted agent {ref}")
    for n in catalog.narratives:
        if n["category"] != "CLEAN":
            continue
        text = n["text"].upper()
        for word in LOCATION_HIT_WORDS:
            if re.search(rf"\b{re.escape(word)}\b", text):
                problems.append(f"{n['_id']}: location word {word}")
    return problems
