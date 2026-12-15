"""The per-run wall-clock limit a caller may send with a crew or flow run.

``run_timeout_seconds`` is optional on every run request. When it is absent the
server uses ``KASAL_CREW_RUN_TIMEOUT_SECONDS`` (services/execution/run_timeout.py).
The cap keeps one caller from holding a run slot for longer than any real
generation takes; a larger value is refused at the boundary, not clamped.
"""

from typing import Annotated, Optional

from pydantic import Field

#: 12 hours. Larger than any headless generate step measured so far, small
#: enough that a stuck run is still found within a working day.
MAX_RUN_TIMEOUT_SECONDS = 12 * 60 * 60

RunTimeoutSeconds = Annotated[
    Optional[int],
    Field(
        default=None,
        gt=0,
        le=MAX_RUN_TIMEOUT_SECONDS,
        description=(
            "Wall-clock limit for this run, in seconds, counted from when its "
            f"process starts. Omitted: the server default. At most {MAX_RUN_TIMEOUT_SECONDS}."
        ),
    ),
]
