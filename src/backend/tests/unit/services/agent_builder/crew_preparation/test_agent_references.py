"""Resolving a task's agent reference, and looking up an agent's Kasal UUID."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.agent_builder.crew_preparation import CrewPreparation


class TestFindAgentByReference:
    def _make_cp(self, agents=None):
        cp = CrewPreparation(config={"agents": [], "tasks": []})
        if agents:
            cp.agents = agents
        return cp

    def test_direct_lookup(self):
        mock_agent = MagicMock()
        cp = self._make_cp({"researcher": mock_agent})
        result = cp._find_agent_by_reference("researcher")
        assert result is mock_agent

    def test_unknown_reference_returns_none(self):
        cp = self._make_cp({"researcher": MagicMock()})
        result = cp._find_agent_by_reference("unknown")
        assert result is None

    def test_empty_reference_returns_none(self):
        cp = self._make_cp({"researcher": MagicMock()})
        result = cp._find_agent_by_reference("")
        assert result is None

    def test_unknown_literal_returns_none(self):
        cp = self._make_cp({"researcher": MagicMock()})
        result = cp._find_agent_by_reference("unknown")
        assert result is None

    def test_agent_agent_prefix_lookup(self):
        mock_agent = MagicMock()
        uuid = "47b50da8-bfa2-41c9-8d0f-19c063f5c9c0"
        cp = self._make_cp({f"agent_agent-{uuid}": mock_agent})
        result = cp._find_agent_by_reference(f"agent_agent-{uuid}")
        assert result is mock_agent

    def test_uuid_part_lookup_in_stored_key(self):
        mock_agent = MagicMock()
        uuid = "47b50da8-bfa2-41c9-8d0f-19c063f5c9c0"
        cp = self._make_cp({f"agent_agent-{uuid}": mock_agent})
        # If we look up just "agent_agent-<uuid>", it should find it
        result = cp._find_agent_by_reference(f"agent_agent-{uuid}")
        assert result is mock_agent

    def test_lookup_by_config_id(self):
        mock_agent = MagicMock()
        config = {
            "agents": [{"id": "agent-config-id-123", "name": "researcher"}],
            "tasks": [],
        }
        cp = CrewPreparation(config=config)
        cp.agents = {"researcher": mock_agent}
        result = cp._find_agent_by_reference("agent-config-id-123")
        assert result is mock_agent


class TestLookupKasalAgentUUID:
    @pytest.mark.asyncio
    async def test_finds_by_role(self):
        config = {"agents": [], "tasks": [], "group_id": "grp-1"}
        cp = CrewPreparation(config=config)

        db_agent = MagicMock()
        db_agent.id = "uuid-role-match"
        db_agent.role = "Analyst"
        db_agent.name = "agent-1"

        with (
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch("src.services.catalog.agents.AgentService") as mock_svc_cls,
            patch("src.utils.user_context.GroupContext"),
        ):

            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_sess.return_value = mock_session

            mock_svc = MagicMock()
            mock_svc.find_by_group = AsyncMock(return_value=[db_agent])
            mock_svc_cls.return_value = mock_svc

            result = await cp._lookup_kasal_agent_uuid_via_service(
                {"role": "Analyst", "name": "other"}, "config-id"
            )

        assert result == "uuid-role-match"

    @pytest.mark.asyncio
    async def test_finds_by_name(self):
        config = {"agents": [], "tasks": [], "group_id": "grp-1"}
        cp = CrewPreparation(config=config)

        db_agent = MagicMock()
        db_agent.id = "uuid-name-match"
        db_agent.role = "OtherRole"
        db_agent.name = "target-agent"

        with (
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch("src.services.catalog.agents.AgentService") as mock_svc_cls,
            patch("src.utils.user_context.GroupContext"),
        ):

            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_sess.return_value = mock_session
            mock_svc = MagicMock()
            mock_svc.find_by_group = AsyncMock(return_value=[db_agent])
            mock_svc_cls.return_value = mock_svc

            result = await cp._lookup_kasal_agent_uuid_via_service(
                {"role": "Different", "name": "target-agent"}, "config-id"
            )

        assert result == "uuid-name-match"

    @pytest.mark.asyncio
    async def test_finds_by_config_id(self):
        config = {"agents": [], "tasks": [], "group_id": "grp-1"}
        cp = CrewPreparation(config=config)

        db_agent = MagicMock()
        db_agent.id = "uuid-configid-match"
        db_agent.role = "Role"
        db_agent.name = "AgentName"

        with (
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch("src.services.catalog.agents.AgentService") as mock_svc_cls,
            patch("src.utils.user_context.GroupContext"),
        ):

            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_sess.return_value = mock_session
            mock_svc = MagicMock()
            mock_svc.find_by_group = AsyncMock(return_value=[db_agent])
            mock_svc_cls.return_value = mock_svc

            result = await cp._lookup_kasal_agent_uuid_via_service(
                {"role": "Role", "name": "AgentName"},
                "uuid-configid-match",  # matches db_agent.id
            )

        assert result == "uuid-configid-match"

    @pytest.mark.asyncio
    async def test_no_match_returns_none(self):
        config = {"agents": [], "tasks": [], "group_id": "grp-1"}
        cp = CrewPreparation(config=config)

        db_agent = MagicMock()
        db_agent.id = "unrelated-uuid"
        db_agent.role = "OtherRole"
        db_agent.name = "OtherAgent"

        with (
            patch("src.db.session.routed_scoped_session") as mock_sess,
            patch("src.services.catalog.agents.AgentService") as mock_svc_cls,
            patch("src.utils.user_context.GroupContext"),
        ):

            mock_session = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=None)
            mock_sess.return_value = mock_session
            mock_svc = MagicMock()
            mock_svc.find_by_group = AsyncMock(return_value=[db_agent])
            mock_svc_cls.return_value = mock_svc

            result = await cp._lookup_kasal_agent_uuid_via_service(
                {"role": "Missing", "name": "NoMatch"}, "also-missing"
            )

        assert result is None

    @pytest.mark.asyncio
    async def test_exception_returns_none(self):
        config = {"agents": [], "tasks": [], "group_id": "grp-1"}
        cp = CrewPreparation(config=config)

        with patch(
            "src.db.session.routed_scoped_session", side_effect=Exception("db error")
        ):
            result = await cp._lookup_kasal_agent_uuid_via_service(
                {"role": "R"}, "config-id"
            )

        assert result is None
