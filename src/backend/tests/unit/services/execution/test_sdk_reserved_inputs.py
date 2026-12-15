"""The input names the headless CLI refuses must be the ones the server refuses.

`POST /crews/{crew_id}/run` answers 400 for an `inputs` key the engine reads as
a setting of the run (`ENGINE_INPUT_KEYS`). `kasal validate` says so before
anything is started, from a copy of that set: the pip package's SDK must import
without the backend. A key added on the server and not in the copy would pass
`kasal validate` and fail only after the crew was imported; a key only in the
copy would refuse an input the server accepts. This test fails first.
"""

import sys
from pathlib import Path

from src.services.execution.saved_crew_run import ENGINE_INPUT_KEYS

_PACKAGING = Path(__file__).resolve().parents[6] / "packaging"


def _sdk_reserved_inputs() -> frozenset[str]:
    if str(_PACKAGING) not in sys.path:
        sys.path.insert(0, str(_PACKAGING))
    from kasal.sdk.validation import RESERVED_INPUTS

    return frozenset(RESERVED_INPUTS)


def test_the_sdk_refuses_exactly_the_inputs_the_server_refuses():
    assert ENGINE_INPUT_KEYS, "the server lists no reserved input"
    assert _sdk_reserved_inputs() == frozenset(ENGINE_INPUT_KEYS)
