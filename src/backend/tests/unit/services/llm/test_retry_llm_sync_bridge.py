"""The sync bridges for LLM and Power BI calls return, and keep the caller's ContextVars."""

import asyncio
import time

import pytest

from src.services.llm.handlers import databricks_retry_llm
from src.services.tools.ucmv_reconciliation_utils import pbi_executor


def test_the_retry_llm_bridge_returns_a_value():
    async def value():
        return 7

    assert databricks_retry_llm._run_coro_sync(value()) == 7


def test_the_retry_llm_bridge_times_out_instead_of_blocking(monkeypatch):
    monkeypatch.setattr(databricks_retry_llm, "_LLM_CALL_TIMEOUT_SECONDS", 0.2)

    async def stalled():
        await asyncio.sleep(30)

    started = time.monotonic()
    with pytest.raises(TimeoutError):
        databricks_retry_llm._run_coro_sync(stalled())
    assert time.monotonic() - started < 5


def test_the_retry_llm_bridge_keeps_the_callers_contextvars():
    import contextvars

    marker = contextvars.ContextVar("marker")
    marker.set("caller-group")

    async def read():
        return marker.get()

    assert databricks_retry_llm._run_coro_sync(read()) == "caller-group"


def test_the_pbi_bridge_returns_a_value():
    async def value():
        return "rows"

    assert pbi_executor.run_coro_sync(value()) == "rows"


def test_the_pbi_bridge_times_out_instead_of_blocking(monkeypatch):
    monkeypatch.setattr(pbi_executor, "PBI_QUERY_TIMEOUT_SECONDS", 0.2)

    async def stalled():
        await asyncio.sleep(30)

    started = time.monotonic()
    with pytest.raises(TimeoutError):
        pbi_executor.run_coro_sync(stalled())
    assert time.monotonic() - started < 5
