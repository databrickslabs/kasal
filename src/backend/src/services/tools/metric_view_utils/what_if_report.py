"""The migration report's section on what-if parameters (``what_if_values.py``): every parameter the
model reads, whether a value was supplied (or the DAX's alternate used), and the measures that depend
on it. Pure functions over the limitations record: no I/O."""

from __future__ import annotations

from collections.abc import Mapping


def what_if_lines(limitations: Mapping[str, object]) -> list[str]:
    """The markdown lines of the section; none when the model reads no parameter."""
    record = limitations.get("what_if_parameters")
    if not isinstance(record, Mapping):
        return []
    parameters = record.get("parameters")
    rows = parameters if isinstance(parameters, list) else []
    missing = record.get("not_read")
    not_read = missing if isinstance(missing, list) else []
    if not rows and not not_read:
        return []
    lines = ["", "## What-if parameters", ""]
    lines.append(
        "A what-if parameter has no slicer in a metric view. Under the default `what_if_mode` "
        "`parameter`, each value (the `what_if_values` option, else the DAX alternate) is the default "
        "of a metric view parameter: the measures read it by name, and a query passes another value "
        "(`FROM <catalog>.<schema>.<view>(<name> => <value>)`; a plain `FROM <view>` uses the default). "
        "Under `what_if_mode` `constant` the value is fixed in the measures and not interactive. "
        "A metric view with parameters cannot be materialized."
    )
    lines.append("")
    lines.append(
        "| Parameter | Value | Source | Measures that read it | Measures that depend on it |"
    )
    lines.append("|---|---|---|---|---|")
    for item in rows:
        if not isinstance(item, Mapping):
            continue
        lines.append(_row(item))
    for key in not_read:
        lines.append(
            f"- `{key}`: the option names a parameter that no measure reads (not applied)"
        )
    return lines


def _row(item: Mapping[str, object]) -> str:
    if item.get("connected"):
        value, source = "not applied", "the table has a relationship to the model"
    elif item.get("value") is None:
        value, source = "no value", "set the what_if_values option"
    else:
        value = _number(item["value"])
        origin = "supplied" if item.get("source") == "supplied" else "DAX alternate"
        if item.get("variable"):
            source = (
                f"{origin}; parameter `{item['variable']}`, passed at query time "
                f"as FROM <view>({item['variable']} => <value>)"
            )
        else:
            source = origin
    readers = _names(item.get("measures")) or "none"
    dependents = _names(item.get("dependents")) or "none"
    return (
        f"| `{item.get('parameter')}` | {value} | {source} | {readers} | {dependents} |"
    )


def _names(found: object) -> str:
    return ", ".join(str(n) for n in found) if isinstance(found, list) else ""


def _number(value: object) -> str:
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)
