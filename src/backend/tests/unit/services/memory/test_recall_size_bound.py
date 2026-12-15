"""Recall must never inject an unbounded amount of stored text into a prompt.

Regression for the metric-view deployer incident: a crew with ``memory: true``
re-ran daily, and earlier runs' ~0.5 MB tool outputs came back into the prompt
(1.46M tokens, context_length_exceeded). The block builder is capped; these tests
pin that cap against oversized stored records, and against the one path that
used to bypass it (CrewAI formatting ``agent.memory`` matches itself).
"""

import logging
from types import SimpleNamespace

from src.services.memory.run.recall import (
    _SNIPPET_CHAR_CAP,
    MEMORY_BLOCK_CHAR_CAP,
    build_memory_preamble,
)


class _FakeMemory:
    """Minimal stand-in for ``engine.Memory``: a fixed list of recall hits."""

    def __init__(self, records):
        self._records = records
        self.root_scope = None

    def recall(self, query, limit=5, **_kwargs):
        return list(self._records[:limit])


def _record(content, kind="episodic", source="crew_task"):
    return SimpleNamespace(
        content=content,
        source=source,
        kind=kind,
        metadata={"task_name": "deploy"},
        created_at=None,
        categories=[],
        score=0.9,
    )


_WARNING_PREFIX = "[memory] recall trimmed"


def _trim_warnings(caplog):
    return [r for r in caplog.records if r.getMessage().startswith(_WARNING_PREFIX)]


def test_half_megabyte_record_is_cut_to_snippet_cap():
    huge = "x" * 500_000
    block = build_memory_preamble(_FakeMemory([_record(huge)]), "deploy the views")

    assert block, "a usable record must still produce a block"
    assert len(block) <= MEMORY_BLOCK_CHAR_CAP
    # The one record is cut to the snippet cap, not sent whole.
    assert len(block) < _SNIPPET_CHAR_CAP + 500


def test_many_oversized_records_stay_within_block_budget():
    records = [_record(f"run {i} " + "y" * 200_000) for i in range(20)]
    block = build_memory_preamble(_FakeMemory(records), "deploy the views", limit=20)

    assert len(block) <= MEMORY_BLOCK_CHAR_CAP


def test_oversized_records_produce_exactly_one_warning(caplog):
    records = [_record("z" * 50_000) for _ in range(6)]
    with caplog.at_level(logging.WARNING, logger="src.services.memory.run.recall"):
        build_memory_preamble(_FakeMemory(records), "deploy the views")

    warnings = _trim_warnings(caplog)
    assert len(warnings) == 1
    assert warnings[0].levelno == logging.WARNING


def test_small_records_produce_no_warning(caplog):
    records = [_record("short fact about the deployment")]
    with caplog.at_level(logging.WARNING, logger="src.services.memory.run.recall"):
        block = build_memory_preamble(_FakeMemory(records), "deploy the views")

    assert "short fact about the deployment" in block
    assert _trim_warnings(caplog) == []


def test_snippet_truncation_keeps_block_readable():
    block = build_memory_preamble(
        _FakeMemory([_record("w" * 10_000)]), "deploy the views"
    )
    lines = block.splitlines()
    # header + one snippet line, the snippet no longer than the cap plus the label
    assert len(lines) == 2
    assert len(lines[1]) <= _SNIPPET_CHAR_CAP + 80
