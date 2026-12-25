"""Which agent a generated task goes to, and which tasks it depends on."""

import pytest

from src.models.task import Task
from src.repositories.crew_generator_repository import (
    _match_agent,
    _resolve_context_refs,
)

AGENTS = {"Research Analyst": "a-1", "Report Writer": "a-2"}


@pytest.mark.parametrize(
    "name,agent_id,how",
    [
        ("Research Analyst", "a-1", "exact"),
        ("report writer", "a-2", "case-insensitive"),
        ("Senior Report Writer", "a-2", "best match 'Report Writer' (10)"),
        ("Analyst", "a-1", "best match 'Research Analyst' (8)"),
        ("Chef", None, ""),
        ("", None, ""),
        (None, None, ""),
    ],
)
def test_an_agent_is_matched_exactly_then_loosely(name, agent_id, how):
    assert _match_agent(name, AGENTS) == (agent_id, how)


def test_a_weak_partial_match_is_no_match():
    # One letter in common scores nothing; a score must be above 2.
    assert _match_agent("x", {"y": "a-1"}) == (None, "")


def _task(task_id):
    return Task(id=task_id, name=task_id)


def test_context_refs_resolve_in_order_once_and_skip_self_and_unknown():
    by_name = {"A": _task("t-a"), "B": _task("t-b"), "C": _task("t-c")}
    refs = ["B", "A", "B", "C", "missing", 7]
    assert _resolve_context_refs("C", "t-c", refs, by_name) == ["t-b", "t-a"]
