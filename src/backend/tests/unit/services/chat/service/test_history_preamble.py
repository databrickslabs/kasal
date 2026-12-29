"""LightAgentService._conversation_preamble: the cross-turn transcript and the compaction summary."""

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.chat.service import LightAgentService

from .light_agent_support import cfg_ctx, history_patches, history_row


@pytest.mark.asyncio
async def test_preamble_builds_transcript_excluding_current_turn():
    """Prior turns become a transcript; the current turn (last user row + its
    Thinking.../[ui-card] placeholders) and placeholder rows are excluded."""
    messages = [
        history_row("user", "my name is ada lovelace"),
        history_row("assistant", "Thinking..."),
        history_row("assistant", "[ui-card]"),
        history_row("assistant", "Hello Ada Lovelace! Nice to meet you."),
        history_row("user", "who am i"),  # <- current turn (last user)
        history_row("assistant", "Thinking..."),
    ]
    p_sess, p_repo = history_patches(messages)
    config, ctx = cfg_ctx()
    with p_sess, p_repo:
        out = await LightAgentService()._conversation_preamble(
            config, ctx, "g1", lambda *_: None
        )
    assert "User: my name is ada lovelace" in out
    assert "Assistant: Hello Ada Lovelace! Nice to meet you." in out
    assert "who am i" not in out  # current turn excluded
    assert "Thinking..." not in out and "[ui-card]" not in out


@pytest.mark.asyncio
async def test_preamble_keeps_user_facts_when_bloated_by_assistant_output():
    """A user fact stated early must survive even when many large assistant turns
    follow — user turns are never dropped, old assistant turns are."""
    big = "X" * 5000  # bloated assistant output
    messages = [history_row("user", "my name is ada lovelace")]
    for i in range(12):
        messages.append(history_row("assistant", f"{big} deck {i}"))
        messages.append(history_row("user", f"make slide {i}"))
    messages.append(history_row("user", "what is my name"))  # current turn
    messages.append(history_row("assistant", "Thinking..."))

    p_sess, p_repo = history_patches(messages)
    config, ctx = cfg_ctx()
    with p_sess, p_repo:
        out = await LightAgentService()._conversation_preamble(
            config, ctx, "g1", lambda *_: None
        )
    # The early name fact is retained despite the bloat...
    assert "User: my name is ada lovelace" in out
    # ...all the intermediate user instructions are retained too...
    assert "User: make slide 0" in out
    assert "User: make slide 11" in out
    # ...the current turn is excluded...
    assert "what is my name" not in out
    # ...and the output stays within the character budget (assistant bloat
    # trimmed) — except for the MOST RECENT answer, which is kept whole and sits
    # outside the budget (it is what a follow-up refers to).
    last_answer = f"{big} deck 11"
    assert last_answer in out
    assert "X" * 300 + " deck 10" not in out  # older answers are still stubs
    assert len(out) - len(last_answer) <= 6000 + 400  # budget + header allowance


@pytest.mark.asyncio
async def test_preamble_empty_without_session_id():
    config, ctx = cfg_ctx(session_id=None)
    out = await LightAgentService()._conversation_preamble(
        config, ctx, "g1", lambda *_: None
    )
    assert out == ""


@pytest.mark.asyncio
async def test_preamble_best_effort_on_repo_failure():
    """A history-fetch failure never breaks the chat — returns ''."""

    @asynccontextmanager
    async def _fake_session():
        yield MagicMock()

    repo = MagicMock()
    repo.get_by_session_and_group = AsyncMock(side_effect=RuntimeError("db down"))
    config, ctx = cfg_ctx()
    with (
        patch("src.db.session.routed_scoped_session", _fake_session),
        patch(
            "src.repositories.chat_history_repository.ChatHistoryRepository",
            MagicMock(return_value=repo),
        ),
    ):
        out = await LightAgentService()._conversation_preamble(
            config, ctx, "g1", lambda *_: None
        )
    assert out == ""


@pytest.mark.asyncio
async def test_preamble_empty_when_no_prior_turns():
    """First message of a session → only the current user row exists → no preamble."""
    messages = [
        history_row("user", "my name is ada lovelace"),
        history_row("assistant", "Thinking..."),
    ]
    p_sess, p_repo = history_patches(messages)
    config, ctx = cfg_ctx()
    with p_sess, p_repo:
        out = await LightAgentService()._conversation_preamble(
            config, ctx, "g1", lambda *_: None
        )
    assert out == ""


@pytest.mark.asyncio
async def test_transcript_survives_a_failing_summary_lookup():
    messages = [
        history_row("user", "my name is ada lovelace"),
        history_row("assistant", "Hello Ada!"),
        history_row("user", "who am i"),  # current turn
    ]
    p_sess, p_repo = history_patches(messages)

    broken = MagicMock()
    broken.get_by_id_and_group = AsyncMock(side_effect=RuntimeError("session row gone"))
    p_session_repo = patch(
        "src.repositories.chat_session_repository.ChatSessionRepository",
        MagicMock(return_value=broken),
    )

    config, ctx = cfg_ctx()
    with p_sess, p_repo, p_session_repo:
        out = await LightAgentService()._conversation_preamble(
            config, ctx, "g1", lambda *_: None
        )

    assert "User: my name is ada lovelace" in out
    assert "Assistant: Hello Ada!" in out


@pytest.mark.asyncio
async def test_summary_is_applied_when_the_lookup_succeeds():
    """The enhancement still works: turns at/before summary_upto are dropped in
    favour of the summary block."""
    import datetime as _dt

    old = _dt.datetime(2020, 1, 1)
    new = _dt.datetime(2030, 1, 1)

    def _stamped(mtype, content, ts):
        m = history_row(mtype, content)
        m.timestamp = ts
        return m

    messages = [
        _stamped("user", "ancient turn about pears", old),
        _stamped("user", "my name is ada lovelace", new),
        _stamped("assistant", "Hello Ada!", new),
        _stamped("user", "who am i", new),  # current turn
    ]
    p_sess, p_repo = history_patches(messages)

    record = SimpleNamespace(
        context_summary="Earlier: fruit talk.", context_summary_upto=old
    )
    repo = MagicMock()
    repo.get_by_id_and_group = AsyncMock(return_value=record)
    p_session_repo = patch(
        "src.repositories.chat_session_repository.ChatSessionRepository",
        MagicMock(return_value=repo),
    )

    config, ctx = cfg_ctx()
    with p_sess, p_repo, p_session_repo:
        out = await LightAgentService()._conversation_preamble(
            config, ctx, "g1", lambda *_: None
        )

    assert "pears" not in out  # represented by the summary, not verbatim
    assert "User: my name is ada lovelace" in out
