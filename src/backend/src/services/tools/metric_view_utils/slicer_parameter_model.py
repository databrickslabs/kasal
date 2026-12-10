"""A selector's metric view parameter (``slicer_parameters``): its name, options and default.

Split out of ``slicer_parameters`` so that module stays under the size limit; it re-exports
everything here.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from .utils import to_snake_case

NOTHING_SELECTED = ""


@dataclass
class SelectorParameter:
    """A string parameter of one view, read from one disconnected selector."""

    name: str
    selector: str  # "Table[column]"
    values: list[str] = field(
        default_factory=list
    )  # the literals the DAX compares with
    alternates: list[str] = field(default_factory=list)  # SELECTEDVALUE alternates
    bare_reads: int = 0  # reads without an alternate

    @property
    def default(self) -> str | None:
        """The alternate when every read gives the same one, else "nothing selected"; None
        when the selector cannot be one text parameter (``unusable_reason``)."""
        if self.unusable_reason():
            return None
        return self.alternates[0] if self.alternates else NOTHING_SELECTED

    @property
    def nothing_selected(self) -> bool:
        return not self.alternates

    def unusable_reason(self) -> str:
        if not self.values and not self.alternates:
            return (
                "no text literal is compared with the selector and it has no text alternate "
                "(a numeric selector is not a text parameter)"
            )
        if len(self.alternates) > 1 or (self.alternates and self.bare_reads):
            return (
                f"the measures of this view read {self.selector} with different alternates; "
                "one parameter has one default"
            )
        if self.nothing_selected and NOTHING_SELECTED in self.values:
            return "an option is the empty text, which stands for nothing selected"
        return ""

    def read_sql(self) -> str:
        """How a translated measure reads the parameter: BLANK when nothing is selected."""
        return f"NULLIF({self.name}, '')" if self.nothing_selected else self.name

    def to_dict(self) -> dict[str, object]:
        return {
            "name": self.name,
            "data_type": "string",
            "default": self.default,
            "allowed_values": list(self.values),
            "selector": self.selector,
            "nothing_selected": self.nothing_selected,
        }


def _param_name(table: str, column: str, taken: set[str]) -> str:
    base = re.sub(r"[^a-z0-9_]", "_", to_snake_case(f"{table}_{column}")).strip("_")
    return _unique(base or "selector", taken)


def _unique(base: str, taken: set[str]) -> str:
    """``base`` (``p_`` before a leading digit), with a numeric suffix when it is taken."""
    if base[0].isdigit():
        base = f"p_{base}"
    name, suffix = base, 2
    while name in taken:
        name = f"{base}_{suffix}"
        suffix += 1
    return name
