"""run_light_agent: the terminal status it writes, its guards and the slide contract."""

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.models.execution_status import ExecutionStatus
from src.services.chat.service import run_light_agent

from .support import fake_session, make_config, make_group_context


@pytest.mark.asyncio
async def test_run_light_agent_success_writes_completed_with_raw_answer():
    """Runs ONE agent via Agent.kickoff_async and writes COMPLETED with the
    agent's .raw answer through the shared ExecutionStatusService."""
    exec_id = f"light-{uuid.uuid4()}"
    config = make_config(
        agents_yaml={
            "agent_a1": {
                "id": "agent_a1",
                "role": "Assistant",
                "goal": "g",
                "backstory": "b",
                "tools": [],
                "tool_configs": {"k": 1},
            }
        },
        tasks_yaml={
            "task_t1": {
                "id": "task_t1",
                "description": "Answer: hello",
                "expected_output": "a reply",
            }
        },
    )
    ctx = make_group_context(["g1"])

    mock_agent = AsyncMock()
    mock_agent.kickoff_async = AsyncMock(
        return_value=SimpleNamespace(raw="Hello there!")
    )

    update_mock = AsyncMock(return_value=True)
    with (
        patch("src.db.session.routed_scoped_session", return_value=fake_session()),
        patch("src.utils.user_context.UserContext"),
        patch("src.services.settings.api_keys.ApiKeysService"),
        patch(
            "src.services.tools.tool_factory.ToolFactory.create",
            new_callable=AsyncMock,
            return_value=MagicMock(),
        ),
        patch(
            "src.services.execution.kernel.agent_tools.build_agent_with_tools",
            new_callable=AsyncMock,
            return_value=mock_agent,
        ),
        patch(
            "src.services.execution.status.ExecutionStatusService.update_status",
            update_mock,
        ),
    ):
        result = await run_light_agent(exec_id, config, group_context=ctx)

    assert result["status"] == ExecutionStatus.COMPLETED.value
    mock_agent.kickoff_async.assert_awaited_once()
    # The grounded task description (+ expected output) is the kickoff prompt.
    prompt_arg = mock_agent.kickoff_async.call_args.args[0]
    assert "Answer: hello" in prompt_arg
    assert "a reply" in prompt_arg
    # Status written COMPLETED with the agent's raw answer as the result.
    completed = [
        c
        for c in update_mock.call_args_list
        if c.kwargs.get("status") == ExecutionStatus.COMPLETED.value
    ]
    assert completed and completed[-1].kwargs.get("result") == "Hello there!"


@pytest.mark.asyncio
async def test_run_light_agent_failure_marks_failed():
    """If the single-agent build/kickoff raises, the run is marked FAILED (never
    left hanging) via ExecutionStatusService."""
    exec_id = f"light-{uuid.uuid4()}"
    config = make_config(
        agents_yaml={
            "agent_a1": {
                "id": "agent_a1",
                "role": "r",
                "goal": "g",
                "backstory": "b",
                "tool_configs": {"k": 1},
            }
        },
        tasks_yaml={"task_t1": {"id": "task_t1", "description": "do it"}},
    )
    ctx = make_group_context(["g1"])

    update_mock = AsyncMock(return_value=True)
    with (
        patch("src.db.session.routed_scoped_session", return_value=fake_session()),
        patch("src.utils.user_context.UserContext"),
        patch("src.services.settings.api_keys.ApiKeysService"),
        patch(
            "src.services.tools.tool_factory.ToolFactory.create",
            new_callable=AsyncMock,
            return_value=MagicMock(),
        ),
        patch(
            "src.services.execution.kernel.agent_tools.build_agent_with_tools",
            new_callable=AsyncMock,
            side_effect=RuntimeError("boom"),
        ),
        patch(
            "src.services.execution.status.ExecutionStatusService.update_status",
            update_mock,
        ),
    ):
        result = await run_light_agent(exec_id, config, group_context=ctx)

    assert result["status"] == ExecutionStatus.FAILED.value
    assert result["error"] == "boom"
    failed = [
        c
        for c in update_mock.call_args_list
        if c.kwargs.get("status") == ExecutionStatus.FAILED.value
    ]
    assert failed, "expected a FAILED status write"


@pytest.mark.asyncio
async def test_run_light_agent_requires_an_agent():
    """A config with no agent can't run a light agent — it fails cleanly."""
    exec_id = f"light-{uuid.uuid4()}"
    config = make_config(tasks_yaml={"task_t1": {"id": "task_t1", "description": "d"}})

    update_mock = AsyncMock(return_value=True)
    with (
        patch("src.utils.user_context.UserContext"),
        patch(
            "src.services.execution.status.ExecutionStatusService.update_status",
            update_mock,
        ),
    ):
        result = await run_light_agent(exec_id, config, group_context=None)

    assert result["status"] == ExecutionStatus.FAILED.value


@pytest.mark.asyncio
async def test_run_light_agent_requires_a_prompt():
    """An agent but no task description (and no inputs) → fails cleanly rather
    than kicking off an empty prompt."""
    exec_id = f"light-{uuid.uuid4()}"
    config = make_config(
        agents_yaml={
            "agent_a1": {
                "id": "agent_a1",
                "role": "r",
                "goal": "g",
                "backstory": "b",
                "tool_configs": {"k": 1},
            }
        },
    )

    update_mock = AsyncMock(return_value=True)
    with (
        patch("src.db.session.routed_scoped_session", return_value=fake_session()),
        patch("src.utils.user_context.UserContext"),
        patch(
            "src.services.execution.status.ExecutionStatusService.update_status",
            update_mock,
        ),
    ):
        result = await run_light_agent(exec_id, config, group_context=None)

    assert result["status"] == ExecutionStatus.FAILED.value


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer,valid",
    [
        ('<section class="slide">Revised</section>', True),
        ("Research unavailable", False),
        (
            '<section class="slide">One</section><section class="slide">Two</section>',
            False,
        ),
    ],
)
@pytest.mark.parametrize("needs_finalization", [False, True])
async def test_slide_contract_uses_agent_and_only_persists_one_slide(
    answer, valid, needs_finalization
):
    config = make_config(
        agents_yaml={
            "editor": {
                "role": "Slide editor",
                "goal": "Edit",
                "backstory": "One slide",
                "tools": [],
                "memory": False,
            }
        },
        tasks_yaml={
            "edit": {
                "description": "Search online then improve the slide",
                "expected_output": "One slide",
            }
        },
    )
    config.output_contract = "slide"
    agent = AsyncMock()
    agent.kickoff_async.return_value = SimpleNamespace(raw=answer)
    if needs_finalization:
        agent.kickoff_async.side_effect = [
            SimpleNamespace(
                raw="Now I'll create the improved slide with research-backed content:"
            ),
            SimpleNamespace(raw=answer),
        ]
    update = AsyncMock(return_value=True)
    with (
        patch("src.db.session.routed_scoped_session", return_value=fake_session()),
        patch("src.utils.user_context.UserContext"),
        patch("src.services.settings.api_keys.ApiKeysService"),
        patch(
            "src.services.tools.tool_factory.ToolFactory.create",
            new_callable=AsyncMock,
            return_value=MagicMock(),
        ),
        patch(
            "src.services.execution.kernel.agent_tools.build_agent_with_tools",
            new_callable=AsyncMock,
            return_value=agent,
        ),
        patch(
            "src.services.execution.status.ExecutionStatusService.update_status", update
        ),
        patch(
            "src.services.chat.diagram_directive.apply_diagram_directive"
        ) as deck_directive,
        patch(
            "src.services.a2ui.runner.compose_surface", new_callable=AsyncMock
        ) as compose,
    ):
        result = await run_light_agent(
            f"slide-{uuid.uuid4()}", config, group_context=make_group_context()
        )
    assert agent.kickoff_async.await_count == (
        1 if valid and not needs_finalization else 2
    )
    deck_directive.assert_not_called()
    compose.assert_not_awaited()
    assert result["status"] == ("COMPLETED" if valid else "FAILED")
    if valid:
        completed = [
            c for c in update.call_args_list if c.kwargs.get("status") == "COMPLETED"
        ]
        assert completed[-1].kwargs["result"] == {"section": answer, "model": "gpt-4"}
