"""The sample questions of a Genie space, written from the metric views it reads.

A space built by a flow got the example crew's fixed questions ("What was total revenue
last month?"), which name no measure of the views. These are made from the views
themselves: each view's measures (by ``display_name``, else the name) over one of its
dimensions, so every question is one the space can answer. Deterministic, no LLM:

* the views are taken in name order and asked about in turn, so a few questions cover
  several views rather than one;
* a measure with an exact number comes first; a measure that returns text or a flag is
  never asked about, an ``APPROXIMATION`` only when a view has nothing else;
* a key column (``*_id``, ``*_key``) is not a dimension to ask by; a period (date, month,
  fiscal period ...) gives a "how does it change" question.

Pure functions: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Mapping

import yaml

from src.services.tools.genie_space_views import CATCH_ALL_VIEW
from src.services.tools.metric_view_deployer_utils.sql_helpers import (
    sanitize_identifier,
    sanitize_namespace,
)

DEFAULT_LIMIT = 5
_KEY = re.compile(r"(^id$|_id$|_key$|_sk$|^key_)", re.IGNORECASE)
_PERIOD = re.compile(
    r"date|day|week|month|quarter|year|period|fiscper|calday|calendar", re.IGNORECASE
)
_TEXT_RESULT = re.compile(r"THEN\s+'", re.IGNORECASE)


def _label(item: Mapping[str, object]) -> str:
    raw = str(item.get("display_name") or item.get("name") or "").strip()
    raw = raw.replace("_", " ") if not item.get("display_name") else raw
    words = [w if (w.isupper() and len(w) > 1) else w.lower() for w in raw.split()]
    return " ".join(words)


def _rank(measure: Mapping[str, object]) -> int | None:
    """0 for an exact number, 1 for an approximation, None for text or a flag."""
    comment = str(measure.get("comment") or "")
    if "text or boolean" in comment or _TEXT_RESULT.search(
        str(measure.get("expr") or "")
    ):
        return None
    return 1 if "APPROXIMATION" in comment else 0


def _items(spec: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    found = spec.get(key)
    if not isinstance(found, list):
        return []
    return [i for i in found if isinstance(i, Mapping) and _label(i)]


def _view_questions(text: object) -> list[str]:
    """The questions of one view's YAML, best first; [] when it does not parse."""
    try:
        spec = yaml.safe_load(text) if isinstance(text, str) else None
    except yaml.YAMLError:
        return []
    if not isinstance(spec, Mapping):
        return []
    ranked = [(r, m) for m in _items(spec, "measures") if (r := _rank(m)) is not None]
    best = min((r for r, _ in ranked), default=None)
    measures = [_label(m) for r, m in ranked if r == best]
    dims = [
        d for d in _items(spec, "dimensions") if not _KEY.search(str(d.get("name")))
    ]
    periods = [_label(d) for d in dims if _PERIOD.search(str(d.get("name")))]
    others = [_label(d) for d in dims if not _PERIOD.search(str(d.get("name")))]
    questions: list[str] = []
    for measure in measures:
        if others or periods:
            questions.append(f"What is the {measure} by {(others or periods)[0]}?")
        if others and periods:
            questions.append(f"How does the {measure} change by {periods[0]}?")
        if not dims:
            total = measure if measure.split()[0] == "total" else f"total {measure}"
            questions.append(f"What is the {total}?")
    return questions


def _view_names(
    ucmv: Mapping[str, object], catalog: str, schema: str
) -> dict[str, str]:
    """Table key -> the name the view has in the workspace."""
    names: dict[str, str] = {}
    results = ucmv.get("deployment_results")
    if isinstance(results, Mapping):
        for key, entry in results.items():
            if isinstance(entry, Mapping) and entry.get("view_name"):
                names[str(key)] = str(entry["view_name"]).replace("`", "").lower()
    namespace = f"{sanitize_namespace(catalog)}.{sanitize_namespace(schema)}"
    definitions = ucmv.get("yaml")
    for key in definitions if isinstance(definitions, Mapping) else ():
        names.setdefault(
            str(key), f"{namespace}.{sanitize_identifier(str(key).lower())}"
        )
    return names


def sample_questions_for(
    ucmv: object,
    view_names: list[str],
    catalog: str,
    schema: str,
    limit: int = DEFAULT_LIMIT,
) -> list[str]:
    """Up to ``limit`` questions about the views of ``view_names`` in ``ucmv`` (a deployer's
    or a generator's answer), the views asked about in turn; [] when there is nothing to ask.
    """
    if not isinstance(ucmv, Mapping) or not isinstance(ucmv.get("yaml"), Mapping):
        return []
    wanted = {name.replace("`", "").lower() for name in view_names}
    names = _view_names(ucmv, catalog, schema)
    per_view = [
        _view_questions(text)
        for key, text in sorted(ucmv["yaml"].items(), key=lambda kv: names[str(kv[0])])
        if key != CATCH_ALL_VIEW and names[str(key)] in wanted
    ]
    questions: list[str] = []
    for depth in range(max((len(q) for q in per_view), default=0)):
        for view in per_view:
            if depth < len(view) and view[depth] not in questions:
                questions.append(view[depth])
    return questions[:limit]
