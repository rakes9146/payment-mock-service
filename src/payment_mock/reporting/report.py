"""Expected-vs-actual summary read from mockdb.payments."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class Bucket:
    total: int = 0
    matched: int = 0
    mismatched: int = 0
    pending: int = 0  # no gradeable status received yet

    @property
    def graded(self) -> int:
        return self.matched + self.mismatched

    @property
    def pass_rate(self) -> float | None:
        return self.matched / self.graded if self.graded else None


@dataclass
class Report:
    by_category: dict[str, Bucket] = field(default_factory=dict)
    by_format: dict[str, Bucket] = field(default_factory=dict)
    overall: Bucket = field(default_factory=Bucket)
    mismatches: list[dict[str, Any]] = field(default_factory=list)
    orphans: int = 0

    @property
    def ok(self) -> bool:
        return self.overall.mismatched == 0 and self.overall.pending == 0 and self.overall.total > 0


def build_report(db, batch_id: str | None = None, limit_mismatches: int = 50) -> Report:
    q: dict[str, Any] = {"origin": {"$ne": "MANUAL"}}   # hand-made payments have no expected outcome
    if batch_id:
        q["batch_id"] = batch_id
    rep = Report(orphans=db["orphan_statuses"].count_documents({}))
    proj = {"category": 1, "format": 1, "scenario_id": 1, "txn_ref": 1, "verification": 1, "expected.final_state": 1,
            "status.state": 1}
    for doc in db["payments"].find(q, proj):
        v = doc.get("verification")
        for bucket in (rep.overall, rep.by_category.setdefault(doc["category"], Bucket()),
                       rep.by_format.setdefault(doc["format"], Bucket())):
            bucket.total += 1
            if v is None:
                bucket.pending += 1
            elif v["match"]:
                bucket.matched += 1
            else:
                bucket.mismatched += 1
        if v is not None and not v["match"] and len(rep.mismatches) < limit_mismatches:
            rep.mismatches.append({"payment_id": doc["_id"], "txn_ref": doc["txn_ref"], "scenario": doc["scenario_id"],
                                   "format": doc["format"], "expected": v["expected_final_state"],
                                   "actual": v["actual_state"]})
    return rep


def render_text(rep: Report) -> str:
    def row(name: str, b: Bucket) -> str:
        rate = "n/a" if b.pass_rate is None else f"{b.pass_rate:6.1%}"
        return f"{name:<24}{b.total:>7}{b.matched:>9}{b.mismatched:>9}{b.pending:>9}{rate:>9}"

    head = f"{'':<24}{'total':>7}{'match':>9}{'mismatch':>9}{'pending':>9}{'rate':>9}"
    lines = ["Expected vs actual", head, "-" * len(head), "By category:"]
    lines += [row("  " + k, v) for k, v in sorted(rep.by_category.items())]
    lines.append("By format:")
    lines += [row("  " + k, v) for k, v in sorted(rep.by_format.items())]
    lines += ["-" * len(head), row("OVERALL", rep.overall)]
    if rep.orphans:
        lines.append(f"orphan status events: {rep.orphans}")
    if rep.mismatches:
        lines.append("Mismatches:")
        lines += [f"  {m['payment_id']} {m['scenario']}/{m['format']} expected {m['expected']} got {m['actual']}"
                  for m in rep.mismatches]
    lines.append("RESULT: " + ("PASS" if rep.ok else "NOT PASSING (mismatches or pending payments)"))
    return "\n".join(lines)
