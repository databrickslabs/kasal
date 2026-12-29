"""AgentService: group-checked updates and deletes."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from .support import make_agent, make_service, patch_isolated_session


@pytest.mark.asyncio
async def test_update_with_group_check_not_found():
    svc = make_service()
    group_ctx = MagicMock()
    with patch.object(
        svc, "get_with_group_check", new_callable=AsyncMock, return_value=None
    ):
        obj_in = MagicMock()
        obj_in.model_dump.return_value = {"name": "new"}
        result = await svc.update_with_group_check("a1", obj_in, group_ctx)
    assert result is None


@pytest.mark.asyncio
async def test_update_with_group_check_no_data():
    svc = make_service()
    agent = make_agent()
    group_ctx = MagicMock()
    with patch.object(
        svc, "get_with_group_check", new_callable=AsyncMock, return_value=agent
    ):
        obj_in = MagicMock()
        obj_in.model_dump.return_value = {}  # Empty update
        result = await svc.update_with_group_check("a1", obj_in, group_ctx)
    assert result is agent


@pytest.mark.asyncio
async def test_update_with_group_check_with_tool_configs():
    svc = make_service()
    agent = make_agent()
    group_ctx = MagicMock()
    svc.repository.update = AsyncMock(return_value=agent)

    with patch.object(
        svc, "get_with_group_check", new_callable=AsyncMock, return_value=agent
    ):
        obj_in = MagicMock()
        obj_in.model_dump.return_value = {"tool_configs": {"key": "plain"}}
        result = await svc.update_with_group_check("a1", obj_in, group_ctx)
    assert result is agent
    svc.repository.update.assert_awaited_once_with(
        "a1", {"tool_configs": {"key": "plain"}}
    )


@pytest.mark.asyncio
async def test_update_limited_with_group_check_not_found():
    svc = make_service()
    group_ctx = MagicMock()
    with patch.object(
        svc, "get_with_group_check", new_callable=AsyncMock, return_value=None
    ):
        obj_in = MagicMock()
        obj_in.model_dump.return_value = {"name": "new"}
        result = await svc.update_limited_with_group_check("a1", obj_in, group_ctx)
    assert result is None


@pytest.mark.asyncio
async def test_update_limited_with_group_check_empty_update():
    svc = make_service()
    agent = make_agent()
    group_ctx = MagicMock()
    with patch.object(
        svc, "get_with_group_check", new_callable=AsyncMock, return_value=agent
    ):
        obj_in = MagicMock()
        obj_in.model_dump.return_value = {}
        result = await svc.update_limited_with_group_check("a1", obj_in, group_ctx)
    assert result is agent


@pytest.mark.asyncio
async def test_update_limited_with_group_check_with_tool_configs():
    svc = make_service()
    agent = make_agent()
    group_ctx = MagicMock()
    svc.repository.update = AsyncMock(return_value=agent)

    with patch.object(
        svc, "get_with_group_check", new_callable=AsyncMock, return_value=agent
    ):
        obj_in = MagicMock()
        obj_in.model_dump.return_value = {"tool_configs": {"key": "plain"}}
        result = await svc.update_limited_with_group_check("a1", obj_in, group_ctx)
    assert result is agent
    svc.repository.update.assert_awaited_once_with(
        "a1", {"tool_configs": {"key": "plain"}}
    )


@pytest.mark.asyncio
async def test_delete_with_group_check_not_found():
    svc = make_service()
    group_ctx = MagicMock()
    with patch.object(
        svc, "get_with_group_check", new_callable=AsyncMock, return_value=None
    ):
        result = await svc.delete_with_group_check("a1", group_ctx)
    assert result is False


@pytest.mark.asyncio
async def test_delete_with_group_check_success():
    svc = make_service()
    agent = make_agent()
    group_ctx = MagicMock()
    iso_session = AsyncMock()
    with (
        patch.object(
            svc, "get_with_group_check", new_callable=AsyncMock, return_value=agent
        ),
        patch_isolated_session(iso_session),
    ):
        result = await svc.delete_with_group_check("a1", group_ctx)
    assert result is True
    # Two deletes (tasks then agent) committed on the private connection
    assert iso_session.execute.await_count == 2
    iso_session.commit.assert_awaited_once()


@pytest.mark.asyncio
async def test_delete_all_for_group_no_context():
    svc = make_service()
    await svc.delete_all_for_group(None)  # Should return early


@pytest.mark.asyncio
async def test_delete_all_for_group_no_group_ids():
    svc = make_service()
    group_ctx = MagicMock()
    group_ctx.group_ids = None
    await svc.delete_all_for_group(group_ctx)


@pytest.mark.asyncio
async def test_delete_all_for_group_with_agents():
    svc = make_service()
    group_ctx = MagicMock()
    group_ctx.group_ids = ["g1"]

    agent1 = make_agent("a1")
    agent2 = make_agent("a2")
    iso_session = AsyncMock()

    with (
        patch.object(
            svc, "find_by_group", new_callable=AsyncMock, return_value=[agent1, agent2]
        ),
        patch_isolated_session(iso_session),
    ):
        await svc.delete_all_for_group(group_ctx)

    # Two deletes (tasks then agents) committed on the private connection
    assert iso_session.execute.await_count == 2
    iso_session.commit.assert_awaited_once()


@pytest.mark.asyncio
async def test_update_with_group_check_keeps_an_explicit_null_override():
    """`max_tokens: null` means "stop overriding, use the model's value", and
    exclude_none used to drop it with the unset fields — the old override
    stayed in place and nothing said why."""
    svc = make_service()
    agent = make_agent()
    group_ctx = MagicMock()
    obj_in = MagicMock()
    obj_in.model_dump.side_effect = lambda **kw: (
        {"name": "n", "max_tokens": None, "temperature": None, "execution_effort": None}
        if kw.get("exclude_unset")
        else {"name": "n"}
    )
    svc.repository.update = AsyncMock(return_value=agent)
    with patch.object(
        svc, "get_with_group_check", new_callable=AsyncMock, return_value=agent
    ):
        await svc.update_with_group_check("a1", obj_in, group_ctx)
    svc.repository.update.assert_awaited_once_with(
        "a1",
        {
            "name": "n",
            "max_tokens": None,
            "temperature": None,
            "execution_effort": None,
        },
    )


@pytest.mark.asyncio
async def test_update_with_group_check_leaves_unsent_overrides_alone():
    svc = make_service()
    agent = make_agent()
    group_ctx = MagicMock()
    obj_in = MagicMock()
    obj_in.model_dump.side_effect = lambda **kw: {"name": "n"}
    svc.repository.update = AsyncMock(return_value=agent)
    with patch.object(
        svc, "get_with_group_check", new_callable=AsyncMock, return_value=agent
    ):
        await svc.update_with_group_check("a1", obj_in, group_ctx)
    svc.repository.update.assert_awaited_once_with("a1", {"name": "n"})
