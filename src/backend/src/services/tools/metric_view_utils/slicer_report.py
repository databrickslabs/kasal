"""Outcome of every selection measure of a run (``slicer_parameters``), for its limitations."""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass, field

# Outcome per measure, best first: a measure seen in several views keeps the best.
_RANK = {"rule": 0, "translated": 1, "llm": 2, "declined": 3}


@dataclass
class SlicerReport:
    """Outcome per Power BI measure over the whole run: one of ``rule`` (the CASE of the
    rule path), ``translated`` (the translator's own SQL, LLM when it is on), ``llm`` (not
    translated by the rules, handed to the LLM path), ``declined`` (with the reason)."""

    best: dict[str, tuple[str, str]] = field(default_factory=dict)

    def record(self, name: str, outcome: str, reason: str = "") -> None:
        current = self.best.get(name)
        if current is None or _RANK[outcome] < _RANK[current[0]]:
            self.best[name] = (outcome, reason)

    def as_dict(self) -> dict[str, object]:
        counts = Counter(outcome for outcome, _ in self.best.values())
        reasons = Counter(
            f"{outcome}: {_group(reason)}"
            for outcome, reason in self.best.values()
            if outcome in ("llm", "declined") and reason
        )
        return {
            "candidates": len(self.best),
            "counts": dict(counts),
            "reasons": dict(reasons),
            "by_measure": {
                name: [outcome, reason[:160]]
                for name, (outcome, reason) in sorted(self.best.items())
            },
        }


def _group(reason: str) -> str:
    """A reason with its quoted names and bracketed references removed, to count kinds."""
    return re.sub(r'"[^"]*"|\[[^\]]*\]', "…", reason)[:140]
