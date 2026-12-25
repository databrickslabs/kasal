"""The pip SDK refuses a run timeout the server would refuse, and no other.

The SDK (packaging/kasal) ships without the backend, so it cannot import
MAX_RUN_TIMEOUT_SECONDS and keeps its own MAX_TIMEOUT_MINUTES. This test reads
the SDK's value from its source file and fails when the two drift apart.
"""

import ast
from pathlib import Path

from src.schemas.run_timeout import MAX_RUN_TIMEOUT_SECONDS

_SDK_SETTINGS = (
    Path(__file__).resolve().parents[5] / "packaging" / "kasal" / "sdk" / "settings.py"
)


def _sdk_constant(name: str) -> int:
    tree = ast.parse(_SDK_SETTINGS.read_text())
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(t, ast.Name) and t.id == name for t in node.targets
        ):
            return ast.literal_eval(node.value)
    raise AssertionError(f"{name} is not assigned in {_SDK_SETTINGS}")


def test_the_sdk_ceiling_is_the_server_ceiling():
    assert _sdk_constant("MAX_TIMEOUT_MINUTES") * 60 == MAX_RUN_TIMEOUT_SECONDS
