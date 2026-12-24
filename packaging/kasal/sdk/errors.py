"""The errors the headless package raises, in a module that imports nothing of its own.

They sit apart from the modules that raise them so that every one of those
modules can import them without importing the others: ``client`` raises
``KasalError`` and imports the crew and flow importers, which raise it too.
"""

from __future__ import annotations

from typing import Sequence


class KasalError(RuntimeError):
    """A request to Kasal failed.

    ``status_code`` is the HTTP status, or None when no response arrived (the
    server could not be reached) or the failure is the client's own finding
    (a flow that names a crew nobody imported).
    """

    def __init__(
        self,
        status_code: int | None,
        detail: str,
        *,
        retry_after: float | None = None,
    ) -> None:
        self.status_code = status_code
        self.detail = detail
        #: Seconds the server asked to wait before trying again (429 / 503).
        self.retry_after = retry_after
        prefix = f"Kasal answered {status_code}" if status_code else "Kasal"
        super().__init__(f"{prefix}: {detail}")


class ExistsError(KasalError):
    """A crew or flow of this name exists and the import may not replace it.

    Nothing was changed on the server. ``kind`` is ``"crew"`` or ``"flow"``.
    """

    def __init__(self, kind: str, name: str, existing_id: str) -> None:
        self.kind = kind
        self.name = name
        self.existing_id = existing_id
        super().__init__(
            409,
            f"a {kind} named {name!r} already exists on this server "
            f"(id {existing_id}) and replacing it was not allowed",
        )


class ApprovalRequired(KasalError):
    """A flow stopped at a human-approval gate and nobody may approve it here.

    The run is still waiting on the server: approve it in the UI, or run again
    with approval switched on.
    """

    def __init__(
        self,
        execution_id: str,
        approval_ids: Sequence[int],
        detail: str | None = None,
    ) -> None:
        self.execution_id = execution_id
        self.approval_ids = tuple(approval_ids)
        super().__init__(
            None,
            detail
            or f"run {execution_id} is waiting for a human approval "
            f"(approval {', '.join(str(a) for a in self.approval_ids) or 'unknown'})",
        )


class DefinitionError(ValueError):
    """A file is not a crew or flow definition, or is asked for something it cannot do."""
