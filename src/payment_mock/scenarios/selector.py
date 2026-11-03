"""Category/scenario selection: round_robin (deterministic plan) or weighted (seedable)."""
from __future__ import annotations

import random
from collections import defaultdict

from ..config import GenerationCfg
from ..domain.enums import Format
from ..domain.models import Scenario
from .catalog import Catalog


class NoScenarioError(RuntimeError):
    pass


class ScenarioSelector:
    def __init__(self, catalog: Catalog, cfg: GenerationCfg, rng: random.Random | None = None):
        self.catalog = catalog
        self.cfg = cfg
        self.rng = rng or random.Random(cfg.random_seed)
        # rotation index per (format, category) so every scenario gets used
        self._rotation: dict[tuple[str, str], int] = defaultdict(int)
        self._plan_pos: dict[str, int] = defaultdict(int)

    def _candidates(self, fmt: Format, category: str) -> list[Scenario]:
        return self.catalog.enabled_scenarios(fmt, category, self.cfg.include_invalid)

    def _pick_scenario(self, fmt: Format, category: str) -> Scenario:
        cands = self._candidates(fmt, category)
        if not cands:
            raise NoScenarioError(f"no enabled scenario for {fmt.value}/{category}")
        key = (fmt.value, category)
        sc = cands[self._rotation[key] % len(cands)]
        self._rotation[key] += 1
        return sc

    def _next_category(self, fmt: Format) -> str:
        if self.cfg.category_mode == "round_robin":
            plan = self.cfg.round_robin_plan
            cat = plan[self._plan_pos[fmt.value] % len(plan)]
            self._plan_pos[fmt.value] += 1
            return cat
        cats = [c for c, w in self.cfg.weights.items() if w > 0 and self._candidates(fmt, c)]
        if not cats:
            raise NoScenarioError(f"no weighted category available for {fmt.value}")
        return self.rng.choices(cats, weights=[self.cfg.weights[c] for c in cats])[0]

    def select(self, fmt: Format, count: int) -> list[Scenario]:
        return [self._pick_scenario(fmt, self._next_category(fmt)) for _ in range(count)]

    def select_category(self, fmt: Format, category: str) -> Scenario:
        return self._pick_scenario(fmt, category)
