"""
Power BI DAX Executor Tool for CrewAI

Executes a pre-configured DAX query directly against a Power BI semantic model.
Unlike the DAX Generator, this tool does not use an LLM — it takes a DAX EVALUATE
statement that the user has already written and executes it via the Execute Queries API.

Author: Kasal Team
Date: 2026
"""

import logging
from typing import Any, Coroutine, Dict, Optional, Type, TypeVar

import httpx
from pydantic import BaseModel, Field, PrivateAttr

from src.services.powerbi.http_retry import send_with_throttle_retry_async
from src.services.powerbi.ids import execute_queries_url
from src.services.tools.base import BaseTool, merge_tool_args
from src.services.tools.powerbi_auth_utils import (
    POWERBI_LOCKED_KEYS,
    get_powerbi_access_token,
)

logger = logging.getLogger(__name__)
_T = TypeVar("_T")


def _run_async_in_sync_context(coro: Coroutine[Any, Any, _T]) -> _T:
    """Run ``coro`` from this tool's sync code via the shared ``async_bridge``.

    The bridge copies the caller's ContextVars (group, OBO token, execution id)
    into the worker thread, bounds the wait (``DEFAULT_TIMEOUT``) and lets the
    coroutine's own exceptions through (the old local copy caught RuntimeError
    around ``future.result()``, re-ran the spent coroutine and waited forever).
    """
    from src.services.tools.async_bridge import DEFAULT_TIMEOUT, run_async_with_context

    return run_async_with_context(coro, timeout=DEFAULT_TIMEOUT)


def _clean_column_name(column: str) -> str:
    """The column's own name from a Power BI result header.

    Headers come as ``[Table].[Column]``, ``Table[Column]`` / ``'Table'[Column]``
    or ``[name]`` (a ROW / SUMMARIZECOLUMNS alias).
    """
    if column.endswith("]") and "[" in column:
        return column[column.rindex("[") + 1 : -1]
    return column


class PowerBIDaxExecutorSchema(BaseModel):
    """Input schema for PowerBIDaxExecutorTool."""

    dax_query: Optional[str] = Field(
        None,
        description="[Required] The DAX EVALUATE statement to execute against the Power BI semantic model.",
    )

    # NOTE: connection / auth / LLM plumbing is deliberately NOT part of this
    # schema. Those values are injected at tool-construction time from
    # tool_configs (see __init__) — exposing them as LLM-fillable parameters
    # bloated every LLM call and invited the model to echo credentials.

    # Output options
    output_format: Optional[str] = Field(
        "markdown",
        description="Output format: 'markdown' (default), 'json', or 'table'.",
    )
    max_rows: Optional[int] = Field(
        1000, description="Maximum number of rows to return (default 1000)."
    )


class PowerBIDaxExecutorTool(BaseTool):
    """
    Executes a pre-configured DAX query directly against a Power BI semantic model.

    Takes a DAX EVALUATE statement the user has already written and executes it
    via the Power BI Execute Queries API. No LLM is involved.
    Supports Service Principal, Service Account, and User OAuth authentication.
    """

    name: str = "Power BI DAX Executor"
    description: str = (
        "Executes a pre-configured DAX EVALUATE statement directly against a Power BI semantic model "
        "via the Execute Queries API. Accepts workspace ID, dataset ID, authentication credentials, "
        "and a DAX EVALUATE statement. Returns results as a formatted markdown table or JSON. "
        "No LLM required — use when you already have a working DAX query and want to run it against Power BI."
    )
    args_schema: Type[BaseModel] = PowerBIDaxExecutorSchema

    _default_config: Dict[str, Any] = PrivateAttr(default_factory=dict)

    def __init__(self, **kwargs: Any) -> None:
        config_keys = [
            "workspace_id",
            "dataset_id",
            "dax_query",
            "auth_method",
            "tenant_id",
            "client_id",
            "client_secret",
            "username",
            "password",
            "access_token",
            "output_format",
            "max_rows",
        ]
        default_config = {k: kwargs.pop(k, None) for k in config_keys}
        super().__init__(**kwargs)
        self._default_config = {
            k: v for k, v in default_config.items() if v is not None
        }

    def _run(self, **kwargs: Any) -> str:
        """Synchronous entry point — delegates to async _execute."""
        return _run_async_in_sync_context(self._execute(kwargs))

    async def _execute(self, kwargs: Dict[str, Any]) -> str:
        """Async execution: merge config, auth, execute DAX, format output."""
        # One precedence rule (merge_tool_args): argument > configuration >
        # schema default; credentials and the workspace/dataset stay configured.
        config = merge_tool_args(
            kwargs,
            self._default_config,
            schema=self.args_schema,
            locked=POWERBI_LOCKED_KEYS,
        )

        workspace_id = config.get("workspace_id") or ""
        dataset_id = config.get("dataset_id") or ""
        dax_query = config.get("dax_query") or ""
        output_format = config.get("output_format") or "markdown"
        max_rows = int(config.get("max_rows") or 1000)

        if not workspace_id:
            return "Error: workspace_id is required."
        if not dataset_id:
            return "Error: dataset_id is required."
        if not dax_query:
            return "Error: dax_query is required."

        # Authenticate
        try:
            access_token = await get_powerbi_access_token(
                tenant_id=config.get("tenant_id"),
                client_id=config.get("client_id"),
                client_secret=config.get("client_secret"),
                access_token=config.get("access_token"),
                username=config.get("username"),
                password=config.get("password"),
                auth_method=config.get("auth_method"),
            )
        except Exception as e:
            return f"Error obtaining Power BI access token: {e}"

        # Execute DAX
        result = await self._execute_dax_query(
            workspace_id, dataset_id, access_token, dax_query
        )

        if not result["success"]:
            return f"DAX execution failed: {result.get('error', 'Unknown error')}"

        rows = result["data"]
        columns = result["columns"]

        if not rows:
            return "DAX query executed successfully but returned no rows."

        # Cap at max_rows
        if len(rows) > max_rows:
            rows = rows[:max_rows]
            truncated = True
        else:
            truncated = False

        # Format output
        output = self._format_output(rows, columns, output_format)

        if truncated:
            output += f"\n\n_Results truncated to {max_rows} rows._"

        return output

    async def _execute_dax_query(
        self, workspace_id: str, dataset_id: str, access_token: str, dax_query: str
    ) -> Dict[str, Any]:
        """Execute DAX query via Power BI Execute Queries API."""
        url = execute_queries_url(dataset_id, workspace_id)
        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
        }
        payload = {
            "queries": [{"query": dax_query}],
            "serializerSettings": {"includeNulls": True},
        }
        result: Dict[str, Any] = {
            "success": False,
            "data": [],
            "row_count": 0,
            "columns": [],
            "error": None,
        }

        async with httpx.AsyncClient(timeout=120.0) as client:
            try:
                response = await send_with_throttle_retry_async(
                    lambda: client.post(url, headers=headers, json=payload),
                    "executeQueries",
                )
                response.raise_for_status()
                data = response.json()
                if "error" in data:
                    result["error"] = data["error"].get("message", str(data["error"]))
                    return result
                tables = data.get("results", [{}])[0].get("tables", [])
                if tables:
                    rows = tables[0].get("rows", [])
                    result["data"] = rows
                    result["row_count"] = len(rows)
                    result["success"] = True
                    if rows:
                        result["columns"] = list(rows[0].keys())
                return result
            except httpx.HTTPStatusError as e:
                result["error"] = (
                    f"HTTP {e.response.status_code}: {e.response.text[:500]}"
                )
                return result
            except Exception as e:
                result["error"] = str(e)
                return result

    def _format_output(self, rows: list, columns: list, output_format: str) -> str:
        """Format query results as markdown table, JSON, or plain table."""
        import json as _json

        if output_format == "json":
            return _json.dumps(rows, indent=2, default=str)

        # Markdown or table (both produce a markdown table)
        if not columns:
            return "No columns returned."

        clean_cols = [_clean_column_name(c) for c in columns]

        header = "| " + " | ".join(clean_cols) + " |"
        separator = "| " + " | ".join(["---"] * len(clean_cols)) + " |"
        data_rows = []
        for row in rows:
            cells = ["" if row.get(col) is None else str(row[col]) for col in columns]
            data_rows.append("| " + " | ".join(cells) + " |")

        return "\n".join([header, separator] + data_rows)
