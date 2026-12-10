"""Measure references the writer checks before it emits a view.

A measure whose expression reads a join alias the view does not declare, names a ``MEASURE()``
that is not in the view, or spells a fact column differently from the source is dealt with
here, before the YAML is written (``yaml_emitter.emit_yaml``). The drops name their reason on the
measure (``skip_reason``) and move it to the untranslated list.

Pure functions over the measures: no I/O.
"""

from __future__ import annotations

import re

from .data_classes import MetricViewSpec, TranslationResult
from .source_column_spelling import spell_source_refs, spellings

STRING_LITERAL = re.compile(r"'(?:[^'\\]|''|\\.)*'")


def undeclared_alias(expr: str, declared: set[str]) -> str | None:
    """The first ``alias.column`` of ``expr`` whose alias is not a declared join (or
    ``source``), None when every one is. A decimal (``0.8``) and the text of a string
    literal are not ``alias.column``."""
    for alias_m in re.finditer(
        r"(?<![\w.])([A-Za-z_]\w*)\.(\w+)", STRING_LITERAL.sub("''", expr)
    ):
        alias = alias_m.group(1)
        if alias not in declared and alias.lower() not in declared:
            return alias
    return None


def spell_spec_columns(
    spec: MetricViewSpec, measure_lists: tuple[list[TranslationResult], ...]
) -> None:
    """Write each ``source.<col>`` of the measures and dimensions as the fact's columns spell
    it (``source_column_spelling``): ``source.Y`` for a source column ``y``."""
    known = {**spellings(spec.fact_columns), **spec.column_spellings}
    for measure_list in measure_lists:
        for m in measure_list:
            if m.sql_expr:
                m.sql_expr = spell_source_refs(m.sql_expr, known)
    for d in spec.dimensions:
        d["expr"] = spell_source_refs(str(d.get("expr") or ""), known)


def drop_undeclared_alias_measures(
    spec: MetricViewSpec, measure_lists: tuple[list[TranslationResult], ...]
) -> None:
    """Move to the untranslated list each measure that reads a join alias the view does not
    declare: ``hr_a.col`` with no ``hr_a`` join, or ``dim_wkctr.col`` with ``dim_wkctr`` not
    joined."""
    declared = {j["name"] for j in spec.joins} if spec.joins else set()
    declared.add("source")
    for measure_list in measure_lists:
        drop_idx = []
        for i, m in enumerate(measure_list):
            if m.sql_expr:
                bad_alias = undeclared_alias(m.sql_expr, declared)
                if bad_alias:
                    m.is_translatable = False
                    m.skip_reason = f"References undeclared join alias: {bad_alias}"
                    m.sql_expr = None
                    spec.untranslatable.append(m)
                    drop_idx.append(i)
        for i in reversed(drop_idx):
            measure_list.pop(i)


def drop_dangling_measure_refs(
    spec: MetricViewSpec,
    base_measures: list[TranslationResult],
    measure_lists: tuple[list[TranslationResult], ...],
) -> None:
    """Move to the untranslated list each measure whose ``MEASURE(name)`` calls name no measure
    of the view. Iterative: dropping one measure can leave another dangling."""
    for _mref_pass in range(5):
        final_names = {
            m.measure_name
            for m in [*base_measures, *(m for lst in measure_lists for m in lst)]
        }
        dropped = 0
        for measure_list in measure_lists:
            drop_idx = []
            for i, m in enumerate(measure_list):
                if m.sql_expr:
                    measure_refs = set(re.findall(r"\bMEASURE\((\w+)\)", m.sql_expr))
                    invalid_refs = measure_refs - final_names
                    if invalid_refs:
                        m.is_translatable = False
                        m.skip_reason = (
                            f"References non-existent measures: {invalid_refs}"
                        )
                        m.sql_expr = None
                        spec.untranslatable.append(m)
                        drop_idx.append(i)
                        dropped += 1
            for i in reversed(drop_idx):
                measure_list.pop(i)
        if dropped == 0:
            break
