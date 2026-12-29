"""Checks and repairs the composer applies to a model-written A2UI surface.

``compose_a2ui`` asks a model for a surface and then decides whether to ship it:
``validate_surface`` (every component is in the catalog and the root resolves),
``quiz_needs_work`` (a quiz with real, answerable questions). A surface that
passes is then repaired before it ships: ``drop_unsafe_theme`` keeps only hex
colours and ``normalize_tables`` coerces Chart-shaped tables to the catalog's
``rows`` shape.

Stdlib only, relative imports only: this module is copied verbatim into every
exported app alongside ``compose.py`` (see that module's design constraints).
"""

from __future__ import annotations

import re
from typing import Mapping


def _catalog_components(catalog: Mapping[str, object]) -> set[str]:
    """The component names a catalog allows (none when it has no components)."""
    components = catalog.get("components") or {}
    return set(components) if isinstance(components, dict) else set()


def validate_surface(payload: object, catalog: Mapping[str, object]) -> bool:
    """A surface is valid if every component is in the catalog and root resolves."""
    if not isinstance(payload, dict):
        return False
    comps = payload.get("components")
    if not isinstance(comps, list) or not comps:
        return False
    allowed = _catalog_components(catalog)
    ids: set[object] = set()
    for c in comps:
        if (
            not isinstance(c, dict)
            or "id" not in c
            or c.get("component") not in allowed
        ):
            return False
        ids.add(c["id"])
    return payload.get("root") in ids


#: The only colour a surface ``theme`` may carry. The renderer paints theme values
#: into CSS as they are (``background: theme.panel``), so anything else, such as
#: ``url(...)``, could make the browser fetch it.
_HEX_COLOUR = re.compile(r"#(?:[0-9a-fA-F]{3}|[0-9a-fA-F]{6}|[0-9a-fA-F]{8})")


def drop_unsafe_theme(payload: dict[str, object]) -> dict[str, object]:
    """Keep only the hex colours of a model-sent ``theme``; drop every other
    entry, and the theme itself when nothing is left."""
    if "theme" not in payload:
        return payload
    sent = payload["theme"]
    theme = sent if isinstance(sent, dict) else {}
    kept = {
        key: value.strip()
        for key, value in theme.items()
        if isinstance(value, str) and _HEX_COLOUR.fullmatch(value.strip())
    }
    if kept:
        payload["theme"] = kept
    else:
        del payload["theme"]
    return payload


def _deref(value: object, data_model: object) -> object:
    """Resolve a literal-or-{path} binding against dataModel (shallow JSON pointer)."""
    if isinstance(value, dict) and isinstance(value.get("path"), str):
        cur: object = data_model or {}
        for part in value["path"].split("/"):
            if part == "":
                continue
            if isinstance(cur, dict):
                cur = cur.get(part)
            else:
                return None
        return cur
    return value


def _object_rows_as_arrays(
    comp: dict[str, object], rows: list[object], data_model: object
) -> list[object]:
    """Turn object rows into arrays ordered by the table's ``columns``.

    Columns come from the first object row's keys when the table has none, and
    are written back to the component so header and cells line up."""
    columns = _deref(comp.get("columns"), data_model)
    if not isinstance(columns, list):
        first = next(r for r in rows if isinstance(r, dict))
        columns = list(first.keys())
        comp["columns"] = columns
    return [
        [r.get(str(c)) for c in columns] if isinstance(r, dict) else r for r in rows
    ]


def _normalize_table(comp: dict[str, object], data_model: object) -> None:
    """Rewrite one ``Table`` component in place to the catalog's row-array shape."""
    source = comp["rows"] if "rows" in comp else comp.get("data")
    rows = _deref(source, data_model)
    if not isinstance(rows, list):
        return
    has_objects = any(isinstance(r, dict) for r in rows)
    if "rows" in comp and "data" not in comp and not has_objects:
        return  # already catalog-shaped (literal or bound row arrays)
    if has_objects:
        comp["rows"] = _object_rows_as_arrays(comp, rows, data_model)
    else:
        comp["rows"] = list(rows)
    comp.pop("data", None)


def normalize_tables(payload: dict[str, object]) -> dict[str, object]:
    """Coerce every ``Table`` to the catalog shape: ``rows`` as a list of arrays.

    Models borrow Chart's shape for tables — ``data: {"path": "/x"}`` bound to a
    list of row OBJECTS — but the catalog's Table takes ``rows`` (row arrays
    aligned to ``columns``) and has no ``data`` prop, so the renderer drew an
    empty table. Rewrite in place: resolve ``rows`` (else ``data``), turn object
    rows into arrays by ``columns`` (deriving columns from the first row's keys
    when absent), and drop ``data``. Well-formed tables are left untouched.
    """
    components = payload.get("components")
    if not isinstance(components, list):
        return payload
    data_model = payload.get("dataModel") or {}
    for comp in components:
        if isinstance(comp, dict) and comp.get("component") == "Table":
            _normalize_table(comp, data_model)
    return payload


def _quiz_item_ok(q: object) -> bool:
    """One quiz question is usable: a stem, 3+ distinct options, a valid answer index."""
    if not isinstance(q, dict) or not str(q.get("question") or "").strip():
        return False
    opts = q.get("options")
    if not isinstance(opts, list):
        return False
    texts = [str(o).strip() for o in opts if str(o).strip()]
    # need >= 3 non-empty, DISTINCT options (4 is the asked-for norm)
    if len(texts) < 3 or len(set(texts)) != len(texts):
        return False
    ans = q.get("answer")
    if ans is None or isinstance(ans, bool):
        return False
    try:
        ans_i = int(ans)
    except (TypeError, ValueError):
        return False
    return 0 <= ans_i < len(opts)


def quiz_needs_work(payload: object) -> bool:
    """True when a quiz surface is low quality — the model returned a *description*
    of a quiz, too few real questions, or malformed items (bad option lists / answer
    indices). Drives a retry, then a markdown fallback, instead of shipping a broken
    quiz. Option ORDER is not checked: the renderer shuffles display order, so a model
    that parks every answer at one index is already handled there.
    """
    if not isinstance(payload, dict):
        return False
    if str(payload.get("surfaceKind") or "").lower() != "quiz":
        return False
    comps = [c for c in (payload.get("components") or []) if isinstance(c, dict)]
    quiz = next((c for c in comps if c.get("component") == "Quiz"), None)
    if quiz is None:
        return False
    questions = _deref(quiz.get("questions"), payload.get("dataModel") or {})
    if not isinstance(questions, list) or not questions:
        return True
    valid = [q for q in questions if _quiz_item_ok(q)]
    if len(valid) < 3:
        return True
    return (len(questions) - len(valid)) * 2 >= len(questions)
