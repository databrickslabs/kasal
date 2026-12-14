"""The Power BI DAX executor and the sync bridge it runs on, for the UCMV reconciliation.

Split out of ``ucmv_reconciliation_tool`` (which stays under the file-size ceiling). The
tool imports both names under their old spellings.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextvars
from collections.abc import Coroutine
from typing import Optional, TypeVar

import pandas as pd

from src.services.tools.metric_view_utils.raw_fields import as_list, as_map

_T = TypeVar("_T")


def run_coro_sync(coro: Coroutine[object, object, _T]) -> _T:
    """Run a coroutine to completion from a sync context, propagating contextvars
    (execution_id, group_id, OBO token) into any worker thread."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            return loop.run_until_complete(coro)
        finally:
            loop.close()
            asyncio.set_event_loop(None)
    ctx = contextvars.copy_context()
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as ex:
        value: _T = ex.submit(ctx.run, asyncio.run, coro).result()
    return value


class PBIExecutor:
    """``execute(semantic_model_id, dax) -> (DataFrame, err)`` over the reused
    ``PowerBIDaxExecutorTool._execute_dax_query``."""

    def __init__(self, workspace_id: str, access_token: str) -> None:
        from src.services.tools.powerbi_dax_executor_tool import PowerBIDaxExecutorTool

        self.workspace_id = workspace_id
        self.access_token = access_token
        self._tool = PowerBIDaxExecutorTool()

    def execute(
        self, semantic_model_id: str, dax_query: str
    ) -> tuple[Optional[pd.DataFrame], object]:
        result = as_map(
            run_coro_sync(
                self._tool._execute_dax_query(
                    self.workspace_id, semantic_model_id, self.access_token, dax_query
                )
            )
        )
        if not result.get("success"):
            return pd.DataFrame(), result.get("error")
        return pd.DataFrame(as_list(result.get("data"))), None
