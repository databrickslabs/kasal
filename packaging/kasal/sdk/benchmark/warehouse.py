"""Run the reference statements on a SQL warehouse, through the Databricks SDK.

The SDK signs in with the profile it is given (or its own default), and reads
the token itself: nothing here reads or prints it. A statement that does not
succeed, or whose answer comes in more than one chunk, raises ``SqlError``.
A partial answer is never compared.
"""

from __future__ import annotations

import time
from typing import Any, Callable

from kasal.sdk.benchmark.reference import SqlError

__all__ = ["WarehouseSql"]

POLL_SECONDS = 2.0
TIMEOUT_SECONDS = 900.0
_PENDING = frozenset({"PENDING", "RUNNING"})


def _state_of(response: Any) -> str:
    status = getattr(response, "status", None)
    state = getattr(status, "state", None)
    return str(getattr(state, "value", state) or "UNKNOWN")


def _error_of(response: Any, state: str) -> str:
    status = getattr(response, "status", None)
    error = getattr(status, "error", None)
    message = getattr(error, "message", None)
    return f"the statement ended as {state}" + (f": {message}" if message else "")


class WarehouseSql:
    """A ``SqlRows`` that runs each statement on one SQL warehouse.

    Args:
        warehouse_id: The id of the SQL warehouse.
        profile: The Databricks CLI profile to sign in with; ``None`` takes the
            SDK's own default sign-in.
        client: A ``WorkspaceClient``. Tests pass a fake; ``None`` builds one.
        sleep: Waits between polls of a statement that is still running.
        clock: Seconds since an arbitrary start, for the poll timeout.
    """

    def __init__(
        self,
        *,
        warehouse_id: str,
        profile: str | None = None,
        client: Any = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not warehouse_id.strip():
            raise SqlError("no SQL warehouse id was given")
        if client is None:
            from databricks.sdk import WorkspaceClient

            client = WorkspaceClient(profile=profile) if profile else WorkspaceClient()
        self._client = client
        self._warehouse_id = warehouse_id.strip()
        self._sleep = sleep
        self._clock = clock

    def rows(self, statement: str) -> list[dict[str, str | None]]:
        """The rows of one statement, each as ``{column: text}``.

        Raises:
            SqlError: the statement fails, times out, or its answer is partial.
        """
        response = self._client.statement_execution.execute_statement(
            statement=statement,
            warehouse_id=self._warehouse_id,
            wait_timeout="50s",
        )
        response = self._wait(response)
        state = _state_of(response)
        if state != "SUCCEEDED":
            raise SqlError(_error_of(response, state))
        result = getattr(response, "result", None)
        if result is not None and getattr(result, "next_chunk_index", None) is not None:
            raise SqlError("the answer comes in more than one chunk; it is not used")
        manifest = getattr(response, "manifest", None)
        schema = getattr(manifest, "schema", None)
        columns = (
            [str(column.name) for column in (schema.columns or [])] if schema else []
        )
        data = getattr(result, "data_array", None) or []
        return [dict(zip(columns, row, strict=False)) for row in data]

    def _wait(self, response: Any) -> Any:
        started = self._clock()
        while _state_of(response) in _PENDING:
            if self._clock() - started > TIMEOUT_SECONDS:
                raise SqlError("the statement did not finish in time")
            self._sleep(POLL_SECONDS)
            response = self._client.statement_execution.get_statement(
                response.statement_id
            )
        return response
