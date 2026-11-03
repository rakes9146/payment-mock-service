from __future__ import annotations

import random

import pytest
from pydantic import ValidationError

from payment_mock.config import GenerationCfg
from payment_mock.domain.draft_builder import build_draft
from payment_mock.domain.enums import Category, Format
from payment_mock.domain.models import Scenario
from payment_mock.scenarios.guard import clean_data_violations, normalise, similarity
from payment_mock.scenarios.selector import ScenarioSelector

CORE = ["CLEAN", "LEVEL_1_BASE", "LEVEL_2_ADVANCED", "LEVEL_3_HUMAN_REVIEW"]


def test_seed_counts(catalog):
    assert len(catalog.banks) == 14 and len(catalog.parties) == 23
    assert len(catalog.scenarios) == 21 and len(catalog.narratives) == 8
    assert set(catalog.message_formats) == {"NEFT", "RTGS", "MT103", "PACS008"}


def test_referential_integrity(catalog):
    assert catalog.check_integrity() == []


@pytest.mark.parametrize("fmt", list(Format))
@pytest.mark.parametrize("category", CORE)
def test_every_format_has_enabled_scenario_per_core_category(catalog, fmt, category):
    assert catalog.enabled_scenarios(fmt, category), f"{fmt}/{category}"


def test_clean_name_guard_passes_on_seed(catalog):
    assert clean_data_violations(catalog) == []


def test_normalise_and_similarity():
    assert normalise("Nightfall Logistics Pvt Ltd") == "NIGHTFALL LOGISTICS"
    assert similarity("Nightfall Logistics Pvt Ltd", "NIGHTFALL LOGISTICS") == 1.0
    assert similarity("Volga Heavy Industries LLC", "Volkov Maritime Holdings") < 0.85


def test_guard_detects_bad_clean_party(catalog):
    from payment_mock.scenarios.catalog import Catalog

    bad = Catalog(
        banks=catalog.banks, parties=dict(catalog.parties), message_formats=catalog.message_formats,
        scenarios=catalog.scenarios, narratives=list(catalog.narratives),
    )
    bad.parties["P-IN-IND-001"] = bad.parties["P-IN-IND-001"].model_copy(update={"name": "Nightfall Logistics"})
    assert any("P-IN-IND-001" in p for p in clean_data_violations(bad))


def test_unknown_override_key_rejected(catalog):
    doc = catalog.scenarios["SC-CLN-01"].model_dump(by_alias=True, mode="json")
    doc["format_overrides"] = {"NEFT": {"credtor_party_id": "P-IN-IND-002"}}
    with pytest.raises(ValidationError):
        Scenario.model_validate(doc)


@pytest.mark.parametrize("fmt", list(Format))
def test_round_robin_tick_covers_every_category(catalog, gen_cfg, fmt):
    sel = ScenarioSelector(catalog, gen_cfg)
    picked = sel.select(fmt, 5)
    cats = [s.category.value for s in picked]
    assert cats == gen_cfg.round_robin_plan
    assert cats.count("CLEAN") == 2 and set(cats) == set(CORE)


def test_round_robin_rotates_through_scenarios(catalog, gen_cfg):
    sel = ScenarioSelector(catalog, gen_cfg)
    ids = [s.id for _ in range(2) for s in sel.select(Format.NEFT, 5)]
    assert len(set(ids[:2])) == 2  # two CLEAN slots use different NEFT scenarios


def test_weighted_reproducible_with_seed(catalog):
    cfg = GenerationCfg(category_mode="weighted", random_seed=7)
    a = [s.id for s in ScenarioSelector(catalog, cfg).select(Format.MT103, 30)]
    b = [s.id for s in ScenarioSelector(catalog, cfg).select(Format.MT103, 30)]
    assert a == b and not any(i.startswith("SC-INV") for i in a)


def test_invalid_only_when_included(catalog):
    cfg = GenerationCfg(include_invalid=True, round_robin_plan=["INVALID"])
    sc = ScenarioSelector(catalog, cfg).select(Format.NEFT, 1)[0]
    assert sc.category == Category.INVALID


@pytest.mark.parametrize("fmt", list(Format))
def test_every_enabled_scenario_builds_a_draft(catalog, fmt):
    rng = random.Random(1)
    for sc in catalog.scenarios.values():
        if fmt in sc.formats:
            d = build_draft(sc, fmt, catalog, rng)
            assert d.amount > 0 and d.narrative
            if fmt.domestic:
                assert d.debtor_agent.code_type == "IFSC"
            else:
                assert d.debtor_agent.code_type == "BIC8"


def test_draft_uses_overrides_and_intermediary(catalog, rng):
    d = build_draft(catalog.scenarios["SC-L1-02"], Format.MT103, catalog, rng)
    assert d.debtor.id == "P-GB-ORG-001"  # format override
    d = build_draft(catalog.scenarios["SC-L1-03"], Format.PACS008, catalog, rng)
    assert d.intermediary_agent and d.intermediary_agent.id == "BKSVRUMM"
    assert str(d.amount) == "182500.00" and d.currency == "USD"
