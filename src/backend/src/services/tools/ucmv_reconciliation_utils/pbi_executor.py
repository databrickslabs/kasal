"""The Power BI DAX executor and the sync bridge it runs on, for the UCMV reconciliation.

Split out of ``ucmv_reconciliation_tool`` (which stays under the file-size ceiling). The
tool imports both names under their old spellings.
"""

from __future__ import annotations

from collections.abc import Coroutine
from typing import Optional, TypeVar

import pandas as pd

from src.services.tools.metric_view_utils.raw_fields import as_list, as_map

_T = TypeVar("_T")


#: Upper bound on one Power BI DAX query. A stalled query fails instead of hanging.
PBI_QUERY_TIMEOUT_SECONDS = 600.0


def run_coro_sync(coro: Coroutine[object, object, _T]) -> _T:
    """Run a coroutine to completion from a sync context, propagating contextvars
    (execution_id, group_id, OBO token) into a worker thread, bounded in time.

    Uses the async bridge (daemon worker, timeout that returns); the previous
    ``with ThreadPoolExecutor`` join could block forever.
    """
    from src.services.tools.async_bridge import run_async_with_context

    return run_async_with_context(coro, timeout=PBI_QUERY_TIMEOUT_SECONDS)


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
