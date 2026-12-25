"""The dimensions of an emitted metric view: what is declared, and how it is written.

``emit_yaml`` (``yaml_emitter``) works on a copy of the view's specification. Once the
measures are settled, ``finish_dimensions`` enriches the dimensions with their metadata,
orders them, and drops the ones a metric view would reject (empty, repeated, or named
like a measure). ``render_dimensions`` then writes the ``dimensions:`` block.
"""

from __future__ import annotations

from .data_classes import MetricViewSpec
from .metadata_generator import MetadataGenerator
from .yaml_scalars import _yaml_scalar, _yaml_val


def render_dimensions(lines: list[str], dimensions: list[dict]) -> None:
    """Append the ``dimensions:`` block (nothing when there are none)."""
    if not dimensions:
        return
    lines.append("")
    lines.append("# \u2500\u2500\u2500 Dimensions " + "\u2500" * 63)
    lines.append("")
    lines.append("dimensions:")
    for d in dimensions:
        lines.append(f'  - name: {d["name"]}')
        expr = d["expr"]
        lines.append(f"    expr: {_yaml_scalar(expr, indent=4)}")
        if d.get("comment"):
            lines.append(f'    comment: {_yaml_val(d["comment"])}')
        if d.get("display_name"):
            lines.append(f'    display_name: {_yaml_val(d["display_name"])}')
        if d.get("synonyms"):
            lines.append("    synonyms:")
            lines.extend(f"      - {_yaml_val(syn)}" for syn in d["synonyms"])


def _apply_dimension_override(d: dict, d_override: dict) -> None:
    """Per-table dimension metadata overrides have priority."""
    if "display_name" not in d or d_override.get("display_name"):
        d["display_name"] = d_override.get("display_name", d.get("display_name", ""))
    if "comment" not in d or d_override.get("comment"):
        d["comment"] = d_override.get("comment", d.get("comment", ""))
    if d_override.get("synonyms"):
        d["synonyms"] = d_override["synonyms"]


def _enrich_dimensions(
    dimensions: list[dict], dimension_metadata: dict, meta_gen: MetadataGenerator
) -> None:
    """Enrich dimensions with metadata (display_name, synonyms)."""
    for d in dimensions:
        d_name = d["name"]
        if d_name in dimension_metadata:
            _apply_dimension_override(d, dimension_metadata[d_name])
        elif "display_name" not in d:
            meta = meta_gen.get_dimension_meta(d_name)
            d.update(meta)


def _dedupe_dimensions(dimensions: list[dict]) -> list[dict]:
    """Deduplicate dimensions by name (CORRECTNESS: a metric view rejects repeated dimension
    names). Seen when one calendar is reached via several join aliases (dim_calendar,
    dim_calendar_dummy, ... all map to `date`). Keep the FIRST occurrence (richest
    metadata, earliest join precedence)."""
    seen_dim_names: set[str] = set()
    deduped_dims = []
    for d in dimensions:
        nm = d["name"]
        if nm in seen_dim_names:
            continue
        seen_dim_names.add(nm)
        deduped_dims.append(d)
    return deduped_dims


def finish_dimensions(
    spec: MetricViewSpec,
    measure_names: set[str],
    meta_gen: MetadataGenerator,
    dimension_metadata: dict,
    dimension_order: list[str] | None,
) -> None:
    """Enrich, order, filter and deduplicate the dimensions the view declares.

    ``measure_names`` are the measures the view emits; ``dimension_metadata`` the
    per-table overrides; ``dimension_order`` the order to declare them in, if any.
    """
    _enrich_dimensions(spec.dimensions, dimension_metadata, meta_gen)

    # Apply dimension ordering if specified
    if dimension_order:
        order_map = {name: i for i, name in enumerate(dimension_order)}
        spec.dimensions.sort(key=lambda d: order_map.get(d["name"], 999))

    # Filter out empty/phantom dimensions before emission
    spec.dimensions = [
        d
        for d in spec.dimensions
        if d.get("name") and d.get("expr") and d["expr"] != "source."
    ]
    spec.dimensions = _dedupe_dimensions(spec.dimensions)

    # Drop dimensions that collide by name with an emitted measure: a UCMV cannot declare
    # both (validation fails). A source column (`kbi_value`, `ebit`) passed through and
    # aggregated as well is dropped as the dimension: the measure is the KPI, and it is
    # the one that stays.
    spec.dimensions = [d for d in spec.dimensions if d["name"] not in measure_names]
