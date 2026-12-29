"""CrewPreparation.prepare: which failing step makes it return False."""

from unittest.mock import AsyncMock, patch

import pytest

from src.services.agent_builder.crew_preparation import CrewPreparation


class TestCrewPreparationPrepare:
    def _make_cp(self, config=None):
        if config is None:
            config = {
                "agents": [{"role": "R", "goal": "G", "backstory": "B", "name": "a1"}],
                "tasks": [{"description": "T", "expected_output": "O", "agent": "a1"}],
                "group_id": "grp-1",
            }
        return CrewPreparation(config=config)

    @pytest.mark.asyncio
    async def test_prepare_invalid_config_returns_false(self):
        cp = CrewPreparation(config={"agents": [], "tasks": []})
        result = await cp.prepare()
        assert result is False

    @pytest.mark.asyncio
    async def test_prepare_create_agents_failure_returns_false(self):
        config = {
            "agents": [{"role": "R", "goal": "G", "backstory": "B"}],
            "tasks": [{"description": "T", "expected_output": "O"}],
        }
        cp = CrewPreparation(config=config)

        with patch.object(cp, "_create_agents", new_callable=AsyncMock) as mock_ca:
            mock_ca.return_value = False
            result = await cp.prepare()

        assert result is False

    @pytest.mark.asyncio
    async def test_prepare_create_tasks_failure_returns_false(self):
        config = {
            "agents": [{"role": "R", "goal": "G", "backstory": "B"}],
            "tasks": [{"description": "T", "expected_output": "O"}],
        }
        cp = CrewPreparation(config=config)

        with (
            patch.object(cp, "_create_agents", new_callable=AsyncMock) as mock_ca,
            patch.object(cp, "_create_tasks", new_callable=AsyncMock) as mock_ct,
        ):
            mock_ca.return_value = True
            mock_ct.return_value = False
            result = await cp.prepare()

        assert result is False

    @pytest.mark.asyncio
    async def test_prepare_create_crew_failure_returns_false(self):
        config = {
            "agents": [{"role": "R", "goal": "G", "backstory": "B"}],
            "tasks": [{"description": "T", "expected_output": "O"}],
        }
        cp = CrewPreparation(config=config)

        with (
            patch.object(cp, "_create_agents", new_callable=AsyncMock) as mock_ca,
            patch.object(cp, "_create_tasks", new_callable=AsyncMock) as mock_ct,
            patch.object(cp, "_create_crew", new_callable=AsyncMock) as mock_cc,
        ):
            mock_ca.return_value = True
            mock_ct.return_value = True
            mock_cc.return_value = False
            result = await cp.prepare()

        assert result is False

    @pytest.mark.asyncio
    async def test_prepare_success_returns_true(self):
        config = {
            "agents": [{"role": "R", "goal": "G", "backstory": "B"}],
            "tasks": [{"description": "T", "expected_output": "O"}],
        }
        cp = CrewPreparation(config=config)

        with (
            patch.object(cp, "_create_agents", new_callable=AsyncMock) as mock_ca,
            patch.object(cp, "_create_tasks", new_callable=AsyncMock) as mock_ct,
            patch.object(cp, "_create_crew", new_callable=AsyncMock) as mock_cc,
        ):
            mock_ca.return_value = True
            mock_ct.return_value = True
            mock_cc.return_value = True
            result = await cp.prepare()

        assert result is True

    @pytest.mark.asyncio
    async def test_prepare_exception_returns_false(self):
        config = {
            "agents": [{"role": "R", "goal": "G", "backstory": "B"}],
            "tasks": [{"description": "T", "expected_output": "O"}],
        }
        cp = CrewPreparation(config=config)

        with patch.object(cp, "_create_agents", new_callable=AsyncMock) as mock_ca:
            mock_ca.side_effect = Exception("unexpected")
            result = await cp.prepare()

        assert result is False
