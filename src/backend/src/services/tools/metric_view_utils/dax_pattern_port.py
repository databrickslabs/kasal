"""What a DAX pattern matcher needs from the translator that runs it.

``dax_patterns`` is run by ``DaxTranslator``, and ``DaxTranslator`` registers the patterns, so the
pattern module cannot import the translator without a cycle. The matchers only read two members of
it, and this Protocol names them. A leaf module: it imports nothing from the translator.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Protocol


class PatternTranslator(Protocol):
    @property
    def _measure_resolutions(self) -> Mapping[str, dict]: ...

    def _resolve_scalar_inner(self, expr: str) -> str | None: ...
