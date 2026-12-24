"""What a DAX function translator needs from the row emitter that calls it.

``_emitter.RowEmitter`` dispatches to the function modules (``_functions_core``, ``_functions_date``,
``_functions_text``), and those modules annotate their functions with the emitter. Importing the
class for that annotation would close a cycle, so the functions name this Protocol instead. A leaf
module: it imports nothing from the emitter or the function modules.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Protocol

from ._common import Val


class Emitter(Protocol):
    def emit(self, node: object, env: Mapping[str, Val]) -> Val: ...

    def compare(self, op: str, left: Val, right: Val) -> Val: ...

    def related_column(self, node: object) -> Val: ...
