"""Rebuilding a flattened table name (``unflatten_tables``), only where the result exists.

Some workspaces hold copies of tables under one schema with the original three-part name folded
into the leaf: ``main.test.prod__md__dim_company`` for ``prod.md.dim_company``. The option
``unflatten_tables`` turns such a name back into the original. The Power BI model reads the
flattened copy, though, and the original is usually a production name that does not exist in the
workspace the views are deployed to: a join to it fails the deploy of the whole view.

So a name is rebuilt only when that is known to be right:

* the rebuilt name is one of the tables the input says exist (``known_tables`` in the pipeline
  config: three-part names, case and back-quotes ignored), or
* the input says the flattened names were written by Kasal's own source layer
  (``flattened_by_source_layer: true`` in the pipeline config), whose originals it read.

Otherwise the name is kept as given, and the kept names are recorded with the reason.

Pure functions plus one small recorder: no I/O.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field

_TRUE_STRINGS = frozenset({"1", "true", "yes", "on"})
_FROM_JOIN = re.compile(r"(FROM\s+|JOIN\s+)([\w.]+)", re.IGNORECASE)

KEPT_REASON = (
    "kept as given: the rebuilt name is not in known_tables and the pipeline config "
    "does not say the flattened names come from Kasal's source layer "
    "(flattened_by_source_layer)"
)


def _flag(raw: object) -> bool:
    if isinstance(raw, str):
        return raw.strip().lower() in _TRUE_STRINGS
    return bool(raw)


def _normalized(name: str) -> str:
    return ".".join(p.strip().strip("`").lower() for p in str(name).split(".") if p)


def rebuilt_name(name: str) -> str | None:
    """The three-part name folded into a flattened leaf, or None when ``name`` is not one.

    ``cat.sch.a__b__c`` and ``sch.a__b__c`` give ``a.b.c``. A leaf with fewer than three
    ``__`` parts is no folded three-part name."""
    text = (name or "").strip()
    if "__" not in text or "(" in text or any(ch.isspace() for ch in text):
        return None
    parts = text.split(".")
    if len(parts) not in (2, 3) or "__" not in parts[-1]:
        return None
    folded = parts[-1].split("__")
    if len(folded) < 3 or not all(folded):
        return None
    return ".".join(folded)


@dataclass
class UnflattenPolicy:
    """Whether and where a flattened name may be rebuilt, and what was kept."""

    enabled: bool = False
    known_tables: frozenset[str] = frozenset()
    trusted: bool = False
    kept: dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_inputs(
        cls, enabled: bool, config: Mapping[str, object] | None
    ) -> UnflattenPolicy:
        cfg = config or {}
        raw = cfg.get("known_tables")
        known: Iterable[object] = raw if isinstance(raw, (list, tuple, set)) else ()
        return cls(
            enabled=bool(enabled),
            known_tables=frozenset(_normalized(str(t)) for t in known if t),
            trusted=_flag(cfg.get("flattened_by_source_layer", False)),
        )

    def rebuild(self, name: str) -> str:
        """``name`` rebuilt when allowed, else ``name`` (a kept one is recorded)."""
        if not self.enabled:
            return name
        target = rebuilt_name(name)
        if target is None:
            return name
        if self.trusted or _normalized(target) in self.known_tables:
            return target
        self.kept.setdefault(name, KEPT_REASON)
        return name

    def rebuild_sql(self, sql: str) -> str:
        """``sql`` with each ``FROM`` / ``JOIN`` table name passed through :meth:`rebuild`."""
        if not self.enabled:
            return sql

        def _one(match: re.Match[str]) -> str:
            return match.group(1) + self.rebuild(match.group(2))

        return _FROM_JOIN.sub(_one, sql)

    def report(self) -> list[dict[str, str]]:
        """The kept names, for the run's ``limitations``."""
        return [
            {"name": name, "rebuilt": rebuilt_name(name) or "", "reason": reason}
            for name, reason in sorted(self.kept.items())
        ]
