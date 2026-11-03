from __future__ import annotations

import json
import random
from pathlib import Path

import pytest

from payment_mock.config import GenerationCfg
from payment_mock.scenarios.catalog import Catalog

ROOT = Path(__file__).resolve().parents[1]
SEED = ROOT / "db" / "seed"
CONTRACTS = ROOT / "contracts"


@pytest.fixture(scope="session")
def catalog() -> Catalog:
    return Catalog.from_seed_dir(SEED)


@pytest.fixture
def rng() -> random.Random:
    return random.Random(1234)


@pytest.fixture
def gen_cfg() -> GenerationCfg:
    return GenerationCfg()


@pytest.fixture(scope="session")
def sample_index() -> list[dict]:
    return json.loads((CONTRACTS / "samples" / "index.json").read_text(encoding="utf-8"))
