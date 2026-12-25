"""Tests for LakebaseStorageBackend — focused on the TIMESTAMPTZ timezone fix.

Regression coverage for the Cognitive Memory Browser bug where Lakebase records
showed "0 this run" even though the table held rows: CrewAI hands the backend
naive ``datetime.utcnow()`` timestamps, and asyncpg's TIMESTAMPTZ encoder runs
``obj.astimezone(utc)`` — which presumes a naive datetime is in the HOST's local
timezone and shifts it by the machine's UTC offset. Every ``created_at`` then
landed hours off true UTC, so the browser's per-run time window (anchored on the
run's correctly-stored ``completed_at``) rejected all of a run's records.
"""

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest

from src.services.memory.engine import MemoryRecord
from src.services.memory.storage.lakebase import LakebaseStorageBackend
from src.services.memory.storage.pg_codec import to_aware_utc


def _make_lakebase_ctx(mock_session):
    """Async context manager mock for get_lakebase_session."""
    ctx = AsyncMock()
    ctx.__aenter__ = AsyncMock(return_value=mock_session)
    ctx.__aexit__ = AsyncMock(return_value=False)
    return ctx


@pytest.fixture
def backend():
    return LakebaseStorageBackend(
        table_name="crew_memory",
        crew_id="group_crew_abc123",
        group_id="group_1",
        session_id="job_1",
        embedding_dimension=4,
    )


class TestToAwareUtc:
    """The helper that prevents the naive-datetime shift."""

    def test_naive_gets_utc_tzinfo_without_shifting_walltime(self):
        naive = datetime(2026, 6, 22, 16, 45, 0)  # CrewAI's datetime.utcnow() shape
        aware = to_aware_utc(naive)
        assert aware.tzinfo is not None
        # Same wall-clock, now explicitly UTC — NOT reinterpreted as local time.
        assert aware == naive.replace(tzinfo=timezone.utc)

    def test_aware_non_utc_is_converted_to_utc(self):
        # 16:45 at +02:00 is 14:45 UTC — convert, preserving the instant.
        aware_cest = datetime(2026, 6, 22, 16, 45, tzinfo=timezone(timedelta(hours=2)))
        result = to_aware_utc(aware_cest)
        assert result == datetime(2026, 6, 22, 14, 45, tzinfo=timezone.utc)


class TestSaveTimestampTz:
    """asave() must bind offset-aware UTC to the TIMESTAMPTZ columns."""

    @pytest.mark.asyncio
    async def test_created_at_is_bound_offset_aware_utc(self, backend):
        session = AsyncMock()
        session.execute = AsyncMock()
        # Naive UTC instant, exactly what CrewAI produces via datetime.utcnow().
        created = datetime(2026, 6, 22, 16, 45, 0)
        record = MemoryRecord(
            content="hello",
            created_at=created,
            last_accessed=created,
            embedding=[0.1, 0.2, 0.3, 0.4],
        )

        with patch(
            "src.services.memory.storage.lakebase.get_lakebase_session",
            return_value=_make_lakebase_ctx(session),
        ):
            await backend.asave([record])

        # Find the INSERT specifically rather than assuming it is the only
        # statement — every operation is preceded by the schema self-heal check
        # (see lakebase_schema), so a call-count assertion here would be
        # asserting something other than what this test is about.
        params = next(
            call.args[1]
            for call in session.execute.await_args_list
            if "INSERT INTO" in str(call.args[0])
        )

        # Bound values must carry tzinfo so asyncpg does not localize them.
        assert params["created_at"].tzinfo is not None
        assert params["updated_at"].tzinfo is not None

        # The crux: simulate asyncpg's TIMESTAMPTZ encoder (obj.astimezone(utc)).
        # The persisted instant must equal the original UTC wall-clock — i.e. NO
        # host-offset shift. With the old naive bind this would shift on any host
        # whose local timezone is not UTC.
        persisted = params["created_at"].astimezone(timezone.utc).replace(tzinfo=None)
        assert persisted == created


class TestHybridSearchSql:
    """asearch must blend semantic + keyword + recency + importance and keep
    the pgvector index in play via the two-stage candidate re-rank."""

    def _run_search(self, backend, **kwargs):
        import asyncio

        captured = {}
        mock_session = AsyncMock()

        async def _execute(sql, params):
            captured["sql"] = str(sql)
            captured["params"] = params
            result = AsyncMock()
            result.fetchall = lambda: []
            return result

        mock_session.execute = _execute
        with patch(
            "src.services.memory.storage.lakebase.get_lakebase_session",
            return_value=_make_lakebase_ctx(mock_session),
        ):
            asyncio.run(backend.asearch(query_embedding=[0.1, 0.2, 0.3, 0.4], **kwargs))
        return captured

    def test_two_stage_query_with_all_scoring_terms(self, backend):
        captured = self._run_search(backend, query_text="swiss market news")
        sql = captured["sql"]

        # Inner stage: index-friendly vector ordering with a candidate pool.
        assert "ORDER BY embedding <=>" in sql
        assert "LIMIT :candidate_limit" in sql
        # Outer stage: blended score over the candidates.
        assert ":w_semantic * c.semantic" in sql
        assert "ts_rank_cd" in sql
        assert "EXP(" in sql  # recency decay
        assert "importance" in sql
        assert captured["params"]["query_text"] == "swiss market news"
        assert captured["params"]["candidate_limit"] == 50

    def test_no_query_text_drops_keyword_term(self, backend):
        captured = self._run_search(backend)
        assert "ts_rank_cd" not in captured["sql"]
        assert "query_text" not in captured["params"]

    def test_weights_are_configurable(self):
        custom = LakebaseStorageBackend(
            table_name="crew_memory",
            crew_id="c",
            group_id="g",
            semantic_weight=1.0,
            keyword_weight=0.0,
        )
        assert custom.semantic_weight == 1.0
        assert custom.keyword_weight == 0.0


class TestRelevanceGateSql:
    def test_semantic_gate_in_outer_query(self, backend):
        captured = TestHybridSearchSql()._run_search(backend)
        assert "WHERE c.semantic >= :relevance_threshold" in captured["sql"]
        assert captured["params"]["relevance_threshold"] == 0.35

    def test_gate_is_configurable(self):
        custom = LakebaseStorageBackend(
            table_name="crew_memory",
            crew_id="c",
            group_id="g",
            relevance_threshold=0.6,
        )
        assert custom.relevance_threshold == 0.6


@pytest.mark.asyncio
async def test_save_sends_every_record_in_one_call_in_input_order(backend):
    """One executemany for all records: the driver pipelines it, so the chunks of
    100 it used to be split into only added round trips."""
    session = AsyncMock()
    records = [
        MemoryRecord(id=str(i), content=str(i), embedding=[0.1] * 4) for i in range(205)
    ]
    with patch.object(backend, "_session", return_value=_make_lakebase_ctx(session)):
        await backend.asave(records)
    (call,) = session.execute.await_args_list
    assert [row["id"] for row in call.args[1]] == [str(i) for i in range(205)]
    assert all(row["group_id"] == "group_1" for row in call.args[1])
