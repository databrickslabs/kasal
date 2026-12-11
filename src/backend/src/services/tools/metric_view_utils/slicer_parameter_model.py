"""A selector's metric view parameter (``slicer_parameters``): its name, options and default.

Split out of ``slicer_parameters`` so that module stays under the size limit; it re-exports
everything here.

A text selector is a ``string`` parameter, "nothing selected" being ``''``. A numeric selector
(``SWITCH(SELECTEDVALUE(T[k]), 1, ..., 2, ...)``, ``a = 1`` after a VAR) is an ``int`` or
``double`` parameter. With no alternate its "nothing selected" is a number no option carries
(``-1``, or the next negative one): every choice misses it and takes its ELSE branch, which is
what Power BI's BLANK does; a bare read is ``NULLIF(p, -1)``, BLANK as in Power BI.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from .utils import to_snake_case

NOTHING_SELECTED = ""


def _number(text: str) -> int | float:
    """A canonical number text as a Python number (``"3"`` -> 3, ``"2.5"`` -> 2.5)."""
    return int(text) if re.fullmatch(r"-?\d+", text) else float(text)


@dataclass
class SelectorParameter:
    """One parameter of one view, read from one disconnected selector."""

    name: str
    selector: str  # "Table[column]"
    values: list[str] = field(
        default_factory=list
    )  # the literals the DAX compares with (canonical text)
    alternates: list[str] = field(default_factory=list)  # SELECTEDVALUE alternates
    bare_reads: int = 0  # reads without an alternate
    kinds: set[bool] = field(default_factory=set)  # True: a number literal was seen

    @property
    def numeric(self) -> bool:
        return self.kinds == {True}

    @property
    def default(self) -> str | None:
        """The alternate when every read gives the same one, else "nothing selected" (``''``
        for text, a number no option carries for a numeric selector); None when the selector
        cannot be one parameter (``unusable_reason``)."""
        if self.unusable_reason():
            return None
        if self.alternates:
            return self.alternates[0]
        return self.nothing_value() if self.numeric else NOTHING_SELECTED

    @property
    def nothing_selected(self) -> bool:
        return not self.alternates

    def nothing_value(self) -> str:
        """The number that stands for "nothing selected": the first of -1, -2, ... that no
        option and no alternate carries."""
        taken = set(self.values) | set(self.alternates)
        number = -1
        while str(number) in taken:
            number -= 1
        return str(number)

    def unusable_reason(self) -> str:
        if len(self.kinds) > 1:
            return "the selector is compared with text and with numbers"
        if not self.values and not self.alternates:
            return (
                "no literal is compared with the selector and it has no alternate "
                "(a selector that nothing compares is not a parameter)"
            )
        if len(self.alternates) > 1 or (self.alternates and self.bare_reads):
            return (
                f"the measures of this view read {self.selector} with different alternates; "
                "one parameter has one default"
            )
        if self.nothing_selected and NOTHING_SELECTED in self.values:
            return "an option is the empty text, which stands for nothing selected"
        return ""

    def show(self, value: str) -> str:
        """An option or default as written in a comment or in the stated difference."""
        return value if self.numeric else f"'{value}'"

    def read_sql(self) -> str:
        """How a translated measure reads the parameter: BLANK when nothing is selected."""
        if not self.nothing_selected:
            return self.name
        if self.numeric:
            return f"NULLIF({self.name}, {self.nothing_value()})"
        return f"NULLIF({self.name}, '')"

    def to_dict(self) -> dict[str, object]:
        default = self.default
        if not self.numeric:
            return {
                "name": self.name,
                "data_type": "string",
                "default": default,
                "allowed_values": list(self.values),
                "selector": self.selector,
                "nothing_selected": self.nothing_selected,
            }
        whole = all(re.fullmatch(r"-?\d+", v) for v in [*self.values, *self.alternates])
        return {
            "name": self.name,
            "data_type": "int" if whole else "double",
            "default": _number(default) if default is not None else None,
            "allowed_values": list(self.values),
            "selector": self.selector,
            "nothing_selected": self.nothing_selected,
            "numeric": True,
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
