"""The shared ApiKeysService session is never queried from a foreign event loop.

Regression for a chat turn on Lakebase that answered and then ended FAILED with
asyncpg "cannot perform operation: another operation is in progress". The chat
builds its tools on one routed session, handed to ToolFactory inside
ApiKeysService. The sync tool builders read their key through _get_api_key,
which runs _get_api_key_async on a throwaway loop in a worker thread. That
query hit the shared session's connection from the wrong loop, left it busy,
and the chat's closing commit failed after the answer.

The fake below models that asyncpg behaviour: a connection bound to the loop
that opened it, marked busy when used from another loop, so the owner's next
operation (the commit) raises.
"""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.tools.tool_factory import ToolFactory


class _InterfaceError(Exception):
    """Stands in for asyncpg.exceptions.InterfaceError."""


class _LoopBoundConnection:
    """An asyncpg-like connection: usable only from the loop that owns it."""

    def __init__(self) -> None:
        self.loop = asyncio.get_running_loop()
        self.busy = False
        self.foreign_calls = 0

    async def query(self) -> None:
        if asyncio.get_running_loop() is not self.loop:
            # The protocol marks itself busy before awaiting a reply that the
            # owner loop never delivers to this loop.
            self.busy = True
            self.foreign_calls += 1
            raise RuntimeError("Future attached to a different loop")
        if self.busy:
            raise _InterfaceError(
                "cannot perform operation: another operation is in progress"
            )


class _SharedApiKeysService:
    """ApiKeysService on the chat's session, backed by the loop-bound connection."""

    def __init__(self, connection: _LoopBoundConnection) -> None:
        self.connection = connection
        self.group_id = "group-1"

    async def find_by_name(self, key_name: str):
        await self.connection.query()
        key = MagicMock()
        key.encrypted_value = f"enc-{key_name}"
        return key


async def _factory_on(service: _SharedApiKeysService) -> ToolFactory:
    with patch.object(ToolFactory, "initialize", AsyncMock()):
        return await ToolFactory.create(
            config={"group_id": "group-1"}, api_keys_service=service
        )


@pytest.mark.asyncio
async def test_sync_key_read_leaves_the_shared_session_usable():
    """The owner's commit after a sync key read must not fail."""
    connection = _LoopBoundConnection()
    factory = await _factory_on(_SharedApiKeysService(connection))

    with patch(
        "src.utils.asyncio_utils.execute_db_operation_smart",
        new_callable=AsyncMock,
        return_value="key-from-own-session",
    ) as own_session:
        # What PerplexitySearchTool / SerperDevTool construction does, inside
        # the chat's running loop.
        key = factory._get_api_key("SERPER_API_KEY")

    assert key == "key-from-own-session"
    own_session.assert_awaited_once()
    assert connection.foreign_calls == 0
    # The chat's closing commit on the owner loop.
    await connection.query()


@pytest.mark.asyncio
async def test_key_read_on_the_owner_loop_uses_the_shared_service():
    """On the loop the session belongs to, the shared service is used."""
    connection = _LoopBoundConnection()
    factory = await _factory_on(_SharedApiKeysService(connection))

    with (
        patch(
            "src.services.tools.tool_factory.EncryptionUtils.decrypt_value",
            side_effect=lambda value: f"plain-{value}",
        ),
        patch(
            "src.utils.asyncio_utils.execute_db_operation_smart",
            new_callable=AsyncMock,
        ) as own_session,
    ):
        key = await factory._get_api_key_async("PERPLEXITY_API_KEY")

    assert key == "plain-enc-PERPLEXITY_API_KEY"
    own_session.assert_not_awaited()
    await connection.query()


def test_factory_built_without_create_keeps_using_its_service():
    """No recorded owner loop (plain constructor): the service is used as before."""
    service = MagicMock()
    service.find_by_name = AsyncMock(return_value=MagicMock(encrypted_value="enc"))
    factory = ToolFactory({"group_id": "group-1"}, api_keys_service=service)

    with (
        patch(
            "src.services.tools.tool_factory.EncryptionUtils.decrypt_value",
            return_value="plain",
        ),
        patch(
            "src.utils.asyncio_utils.execute_db_operation_smart",
            new_callable=AsyncMock,
        ) as own_session,
    ):
        assert factory._get_api_key("SERPER_API_KEY") == "plain"
    service.find_by_name.assert_awaited_once()
    own_session.assert_not_awaited()
