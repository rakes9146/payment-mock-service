"""scenario + parties + banks -> PaymentDraft (see references/scenarios.md section 2)."""
from __future__ import annotations

import random
from decimal import Decimal

from ..scenarios.catalog import Catalog
from .enums import Format
from .models import Bank, Party, PaymentDraft, Scenario


class DraftError(ValueError):
    """Scenario cannot be turned into a draft (seed data problem, i.e. a generator bug)."""


def _agent(fmt: Format, party: Party, override_ref: str | None, catalog: Catalog) -> Bank:
    ref = override_ref or (party.ifsc_ref if fmt.domestic else party.bic_ref)
    if not ref:
        raise DraftError(f"party {party.id} has no {'IFSC' if fmt.domestic else 'BIC'} for {fmt.value}")
    try:
        return catalog.banks[ref]
    except KeyError as e:
        raise DraftError(f"unknown bank {ref}") from e


def _narrative(scenario: Scenario, fmt: Format, catalog: Catalog, rng: random.Random) -> str:
    if scenario.narrative:
        return scenario.narrative
    pool = [n for n in catalog.narratives if fmt.value in n["formats"] and n["category"] == "CLEAN"]
    if not pool:
        raise DraftError(f"no narrative for {fmt.value}")
    return rng.choice(pool)["text"].replace("{n}", str(rng.randint(1000, 9999)))


def _amount(scenario: Scenario, fmt: Format, catalog: Catalog, rng: random.Random) -> tuple[Decimal, str]:
    if scenario.amount:
        return scenario.amount.value.quantize(Decimal("0.01")), scenario.amount.currency
    spec = catalog.message_formats[fmt.value]
    lo, hi = int(Decimal(spec["amount_range"]["min"])), int(Decimal(spec["amount_range"]["max"]))
    value = Decimal(rng.randrange(lo, hi + 1, 50)).quantize(Decimal("0.01"))
    return value, rng.choice(spec["currency"])


def build_draft(scenario: Scenario, fmt: Format, catalog: Catalog, rng: random.Random) -> PaymentDraft:
    if fmt not in scenario.formats:
        raise DraftError(f"scenario {scenario.id} does not apply to {fmt.value}")
    ov = dict(scenario.format_overrides.get(fmt.value, {}))
    try:
        debtor = catalog.parties[ov.pop("debtor_party_id", scenario.debtor_party_id)]
        creditor = catalog.parties[ov.pop("creditor_party_id", scenario.creditor_party_id)]
    except KeyError as e:
        raise DraftError(f"unknown party {e}") from e
    amount, currency = _amount(scenario, fmt, catalog, rng)
    return PaymentDraft(
        scenario_id=scenario.id,
        category=scenario.category,
        format=fmt,
        expected=scenario.expected,
        debtor=debtor,
        creditor=creditor,
        debtor_agent=_agent(fmt, debtor, scenario.debtor_agent_ref, catalog),
        creditor_agent=_agent(fmt, creditor, scenario.creditor_agent_ref, catalog),
        intermediary_agent=(
            _agent(fmt, debtor, scenario.intermediary_agent_ref, catalog)
            if scenario.intermediary_agent_ref
            else None
        ),
        narrative=_narrative(scenario, fmt, catalog, rng),
        instruction_for_next_agent=scenario.instruction_for_next_agent,
        amount=amount,
        currency=currency,
        overrides=ov,
    )
