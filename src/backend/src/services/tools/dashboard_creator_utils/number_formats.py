"""Metric-view measure formats -> Lakeview widget number formats.

The input is the ``format`` of a metric-view measure as the Databricks YAML reference defines it:
``number`` / ``currency`` (with ``currency_code``) / ``percentage``, ``decimal_places`` with
``type`` max | exact | all and ``places``, and ``abbreviation`` none | compact | scientific. The
translator writes that format from the Power BI ``formatString``, so the creator never sees a DAX
format string.

The output is one ``format`` object, on a counter's ``encodings.value``, on a chart's axis or
measure encoding, and on a table column (the public Lakeview widget spec names ``format`` for
all three):

    {"type": "number-plain" | "number-currency" | "number-percent",
     "abbreviation": "none" | "compact", "currencyCode": "EUR",
     "decimalPlaces": {"type": "max" | "exact", "places": N}}

Anything the target cannot show returns ``(None, reason)``; the caller keeps the Lakeview default
and records the reason in the coverage report. Scientific notation, byte sizes, and a hidden
group separator (no documented Lakeview option) are not mapped.
"""

from __future__ import annotations

from collections.abc import Mapping

_DECIMAL_TYPES = ("max", "exact", "all")


def _places(fmt: Mapping[str, object]) -> tuple[str, int | None] | None:
    """``(type, places)`` of ``decimal_places``, or ``None`` when it is not given."""
    dp = fmt.get("decimal_places")
    if not isinstance(dp, Mapping):
        return None
    kind = str(dp.get("type") or "")
    places = dp.get("places")
    if kind not in _DECIMAL_TYPES:
        return None
    return kind, int(places) if isinstance(places, int) else None


def lakeview_format(
    fmt: Mapping[str, object] | None,
) -> tuple[dict[str, object] | None, str]:
    """The Lakeview ``format`` object of a measure, or ``(None, reason)``.

    ``None`` without a reason means the measure has no format and the default applies.
    """
    if not fmt:
        return None, ""
    kind = str(fmt.get("type") or "")
    if kind not in ("number", "currency", "percentage"):
        return None, f"format type {kind!r} has no Lakeview counterpart"
    if fmt.get("hide_group_separator") is True:
        return None, "hidden group separator has no documented Lakeview option"
    abbreviation = str(fmt.get("abbreviation") or "none")
    if abbreviation not in ("none", "compact"):
        return None, f"abbreviation {abbreviation!r} has no Lakeview counterpart"
    out: dict[str, object] = {}
    if kind == "currency":
        code = str(fmt.get("currency_code") or "")
        if not code:
            return None, "currency format without a currency_code"
        out |= {"type": "number-currency", "currencyCode": code}
    elif kind == "percentage":
        out["type"] = "number-percent"
    else:
        out["type"] = "number-plain"
    if kind != "percentage":
        out["abbreviation"] = abbreviation
    places = _places(fmt)
    if places is not None:
        decimal_type, count = places
        out["decimalPlaces"] = {"type": decimal_type} | (
            {"places": count} if count is not None else {}
        )
    return out, ""
