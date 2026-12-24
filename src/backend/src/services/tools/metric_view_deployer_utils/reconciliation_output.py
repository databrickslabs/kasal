"""The verify-numbers output the reconciliation gate and the flags read, as a mapping.

A leaf module: ``reconciliation_flags`` and ``reconciliation_gate`` both read the same output, so
the reader lives here and neither of them imports the other for it.
"""

from __future__ import annotations

import json
from collections.abc import Mapping

from src.services.tools.metric_view_utils.raw_fields import as_map


def as_output(ucmv_output: object) -> Mapping[str, object]:
    if isinstance(ucmv_output, str):
        try:
            return as_map(json.loads(ucmv_output))
        except ValueError:
            return {}
    return as_map(ucmv_output)
