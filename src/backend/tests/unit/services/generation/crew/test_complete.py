"""create_crew_complete (crew/complete.py): one LLM call builds the whole crew."""

import os
from unittest.mock import AsyncMock, Mock, patch

import pytest

from .support import build_service, crew_complete_patches, memory_backends


class TestCreateCrewComplete:
    def setup_method(self):
        self.service, self.session, self.log_svc, self.crew_repo = build_service()
        self.log_svc.create_log = AsyncMock()

    def _make_request(self, prompt="build a crew", model=None, tools=None):
        req = Mock()
        req.prompt = prompt
        req.model = model
        req.tools = tools if tools is not None else []
        return req

    @pytest.mark.asyncio
    async def test_happy_path(self):
        req = self._make_request(model="test-model", tools=["ToolA"])
        gc = Mock()
        gc.primary_group_id = "grp1"

        tool_detail = {"name": "ToolA", "id": "id-a", "title": "ToolA"}

        with (
            patch("src.services.generation.crew.complete.ToolService"),
            patch.object(
                self.service, "_get_tool_details", new_callable=AsyncMock
            ) as gtd,
            patch.object(
                self.service, "_prepare_prompt_template", new_callable=AsyncMock
            ) as ppt,
            patch("src.services.generation.crew.complete.LLMManager") as lm,
            patch("src.services.generation.crew.complete.robust_json_parser") as rjp,
            patch.object(self.service, "_process_crew_setup") as pcs,
        ):
            gtd.return_value = [tool_detail]
            ppt.return_value = "system prompt"
            lm.completion = AsyncMock(return_value='{"agents":[],"tasks":[]}')
            rjp.return_value = {
                "agents": [
                    {
                        "name": "A1",
                        "role": "r",
                        "goal": "g",
                        "backstory": "b",
                        "tools": ["ToolA"],
                    }
                ],
                "tasks": [
                    {
                        "name": "T1",
                        "description": "d",
                        "agent": "A1",
                        "tools": ["ToolA"],
                    }
                ],
            }
            pcs.return_value = {
                "agents": [{"name": "A1", "role": "r", "tools": ["id-a"]}],
                "tasks": [{"name": "T1", "agent": "A1", "tools": ["id-a"]}],
            }
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )

            with memory_backends(found=[]):
                result = await self.service.create_crew_complete(req, group_context=gc)
            assert result == {"agents": [], "tasks": []}
            # ToolA is not the knowledge tool, so no backend check removes it.
            assert ppt.call_args.args[0] == [tool_detail]

    @pytest.mark.asyncio
    async def test_no_group_context_skips_filtering(self):
        req = self._make_request(model="m")

        with crew_complete_patches(self.service):
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            result = await self.service.create_crew_complete(req, group_context=None)
            assert "agents" in result

    @pytest.mark.asyncio
    async def test_model_from_env_var(self):
        req = self._make_request(model=None)

        with (
            crew_complete_patches(self.service) as m,
            patch.dict(os.environ, {"CREW_MODEL": "env-model"}),
        ):
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            await self.service.create_crew_complete(req)
            m["lm"].completion.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_model_default_fallback(self):
        req = self._make_request(model=None)

        with crew_complete_patches(self.service) as m:
            os.environ.pop("CREW_MODEL", None)
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            await self.service.create_crew_complete(req)
            m["lm"].completion.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_llm_call_exception_raises_valueerror(self):
        req = self._make_request(model="m")

        with (
            patch("src.services.generation.crew.complete.ToolService"),
            patch.object(
                self.service, "_get_tool_details", new_callable=AsyncMock
            ) as gtd,
            patch.object(
                self.service, "_prepare_prompt_template", new_callable=AsyncMock
            ) as ppt,
            patch("src.services.generation.crew.complete.LLMManager") as lm,
        ):
            gtd.return_value = []
            ppt.return_value = "sys"
            lm.completion = AsyncMock(side_effect=RuntimeError("api error"))

            with pytest.raises(ValueError, match="Error generating crew"):
                await self.service.create_crew_complete(req)

    @pytest.mark.asyncio
    async def test_outer_exception_reraises(self):
        req = self._make_request()
        with patch(
            "src.services.generation.crew.complete.ToolService",
            side_effect=RuntimeError("outer"),
        ):
            with pytest.raises(RuntimeError, match="outer"):
                await self.service.create_crew_complete(req)

    @pytest.mark.asyncio
    async def test_task_with_agent_field_logging(self):
        req = self._make_request(model="m")

        with crew_complete_patches(
            self.service,
            pcs_return={
                "agents": [{"name": "A"}],
                "tasks": [{"name": "T", "agent": "A"}],
            },
        ):
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            result = await self.service.create_crew_complete(req)
            assert "agents" in result

    @pytest.mark.asyncio
    async def test_task_with_assigned_agent_fallback(self):
        req = self._make_request(model="m")

        with crew_complete_patches(
            self.service,
            pcs_return={
                "agents": [{"name": "A"}],
                "tasks": [{"name": "T", "assigned_agent": "A"}],
            },
        ):
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            result = await self.service.create_crew_complete(req)
            assert "agents" in result

    @pytest.mark.asyncio
    async def test_task_no_agent_warning(self):
        req = self._make_request(model="m")

        with crew_complete_patches(
            self.service,
            pcs_return={"agents": [{"name": "A"}], "tasks": [{"name": "T"}]},
        ):
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            result = await self.service.create_crew_complete(req)
            assert "agents" in result

    @pytest.mark.asyncio
    async def test_agent_as_pydantic_model(self):
        req = self._make_request(model="m")
        mock_agent = Mock()
        mock_agent.model_dump = Mock(return_value={"name": "A"})
        mock_agent.get = Mock(side_effect=lambda k, d=None: {"name": "A"}.get(k, d))

        with crew_complete_patches(
            self.service,
            pcs_return={"agents": [mock_agent], "tasks": [{"name": "T", "agent": "A"}]},
        ):
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            await self.service.create_crew_complete(req)
            mock_agent.model_dump.assert_called_once()

    @pytest.mark.asyncio
    async def test_agent_as_dict(self):
        req = self._make_request(model="m")

        with crew_complete_patches(
            self.service,
            pcs_return={
                "agents": [{"name": "A", "role": "r"}],
                "tasks": [{"name": "T"}],
            },
        ):
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            result = await self.service.create_crew_complete(req)
            assert "agents" in result

    @pytest.mark.asyncio
    async def test_agent_as_non_dict_non_pydantic(self):
        """Agent that has no model_dump and is not a dict -> uses agent as-is."""
        req = self._make_request(model="m")

        # Create object that has no model_dump attribute and is not a dict,
        # but can handle .get() calls from the logging code
        class PlainObj:
            def __init__(self):
                self.name = "A"
                self.role = "r"
                self.tools = []

            def get(self, key, default=None):
                return getattr(self, key, default)

        plain_agent = PlainObj()
        # Explicitly remove model_dump if mock adds it
        if hasattr(plain_agent, "model_dump"):
            delattr(plain_agent, "model_dump")

        with crew_complete_patches(
            self.service,
            pcs_return={"agents": [plain_agent], "tasks": [{"name": "T"}]},
        ):
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            result = await self.service.create_crew_complete(req)
            assert "agents" in result

    @pytest.mark.asyncio
    async def test_task_as_pydantic_model(self):
        req = self._make_request(model="m")
        mock_task = Mock()
        mock_task.model_dump = Mock(return_value={"name": "T"})
        mock_task.get = Mock(
            side_effect=lambda k, d=None: {"name": "T", "agent": "A"}.get(k, d)
        )

        with crew_complete_patches(
            self.service,
            pcs_return={"agents": [{"name": "A"}], "tasks": [mock_task]},
        ):
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            await self.service.create_crew_complete(req)
            mock_task.model_dump.assert_called_once()

    @pytest.mark.asyncio
    async def test_task_as_non_dict_non_pydantic(self):
        """Task that has no model_dump and is not a dict -> uses as-is.
        The task_dict must support item assignment for the agent preservation code."""
        req = self._make_request(model="m")

        # Use a dict subclass that pretends not to be a dict by removing model_dump
        # but still supports item assignment

        class FakeTask:
            """Not a dict, no model_dump, but supports .get() and item assignment."""

            def __init__(self):
                self._data = {"name": "T"}

            def get(self, key, default=None):
                # Used in task.get('agent') / task.get('assigned_agent') lookups
                return {"name": "T"}.get(key, default)

        ft = FakeTask()
        # ft has no model_dump and is not a dict, so it goes to the else branch
        # task_dict = ft (the object itself)
        # Then task_dict.get('name', 'Unknown') is called, plus task_dict['agent'] = agent_name
        # Since task.get('agent') returns None and task.get('assigned_agent') returns None,
        # the code takes the else branch (no agent assignment), so no item assignment happens.

        with crew_complete_patches(
            self.service,
            pcs_return={"agents": [{"name": "A"}], "tasks": [ft]},
        ):
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            result = await self.service.create_crew_complete(req)
            assert "agents" in result

    @pytest.mark.asyncio
    async def test_databricks_tool_filtering_with_backends_present(self):
        req = self._make_request(model="m", tools=["DatabricksKnowledgeSearchTool"])
        gc = Mock()
        gc.primary_group_id = "grp1"
        dk_tool = {
            "name": "DatabricksKnowledgeSearchTool",
            "id": "dk-id",
            "title": "DatabricksKnowledgeSearchTool",
        }

        with crew_complete_patches(self.service, gtd_return=[dk_tool]) as m:
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            with memory_backends(found=[Mock()]):
                await self.service.create_crew_complete(req, group_context=gc)
            # The workspace has Databricks memory, so the knowledge tool stays.
            assert m["ppt"].call_args.args[0] == [dk_tool]

    @pytest.mark.asyncio
    async def test_databricks_tool_filtering_without_backends(self):
        req = self._make_request(model="m", tools=["DatabricksKnowledgeSearchTool"])
        gc = Mock()
        gc.primary_group_id = "grp1"
        dk_tool = {
            "name": "DatabricksKnowledgeSearchTool",
            "id": "dk-id",
            "title": "DatabricksKnowledgeSearchTool",
        }

        with crew_complete_patches(self.service, gtd_return=[dk_tool]) as m:
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            with memory_backends(found=[]):
                await self.service.create_crew_complete(req, group_context=gc)
            # No Databricks memory for the workspace: the knowledge tool goes.
            assert m["ppt"].call_args.args[0] == []

    @pytest.mark.asyncio
    async def test_tool_filtering_exception_warning(self):
        """A failed backend lookup skips the filter; the run goes on."""
        req = self._make_request(model="m")
        gc = Mock()
        gc.primary_group_id = "grp1"
        dk_tool = {"name": "DatabricksKnowledgeSearchTool", "id": "dk-id"}

        with crew_complete_patches(self.service, gtd_return=[dk_tool]) as m:
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            with memory_backends(error=RuntimeError("backend lookup failed")):
                result = await self.service.create_crew_complete(req, group_context=gc)
            assert "agents" in result
            assert m["ppt"].call_args.args[0] == [dk_tool]

    @pytest.mark.asyncio
    async def test_process_crew_setup_called_with_model(self):
        req = self._make_request(model="my-model")

        with crew_complete_patches(self.service) as m:
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            await self.service.create_crew_complete(req)
            m["pcs"].assert_called_once()
            # Verify model= kwarg was passed
            assert m["pcs"].call_args.kwargs.get("model") == "my-model"

    @pytest.mark.asyncio
    async def test_databricks_filtering_with_title_field(self):
        req = self._make_request(model="m")
        gc = Mock()
        gc.primary_group_id = "grp1"
        dk_tool = {"title": "DatabricksKnowledgeSearchTool", "id": "dk-id"}

        with crew_complete_patches(self.service, gtd_return=[dk_tool]) as m:
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            with memory_backends(found=[]):
                await self.service.create_crew_complete(req, group_context=gc)
            # Matched on "title" when there is no "name".
            assert m["ppt"].call_args.args[0] == []

    @pytest.mark.asyncio
    async def test_request_tools_none_handled(self):
        req = Mock()
        req.prompt = "build a crew"
        req.model = "m"
        req.tools = None

        with crew_complete_patches(self.service) as m:
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            await self.service.create_crew_complete(req)
            # _get_tool_details should be called with [] (not None)
            m["gtd"].assert_awaited_once()
            first_arg = m["gtd"].call_args[0][0]
            assert first_arg == []

    @pytest.mark.asyncio
    async def test_group_context_no_primary_group_id(self):
        """Group context present but primary_group_id is None -> skip filtering."""
        req = self._make_request(model="m")
        gc = Mock()
        gc.primary_group_id = None

        with crew_complete_patches(self.service):
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            result = await self.service.create_crew_complete(req, group_context=gc)
            assert "agents" in result

    @pytest.mark.asyncio
    async def test_databricks_filtering_count_unchanged(self):
        """When before_count == after_count, the log message is not emitted."""
        req = self._make_request(model="m")
        gc = Mock()
        gc.primary_group_id = "grp1"
        # Tool that is NOT DatabricksKnowledgeSearchTool
        normal_tool = {"name": "NormalTool", "id": "n-id"}

        with crew_complete_patches(self.service, gtd_return=[normal_tool]) as m:
            self.crew_repo.create_crew_entities = AsyncMock(
                return_value={"agents": [], "tasks": []}
            )
            with memory_backends(found=[]):
                await self.service.create_crew_complete(req, group_context=gc)
            assert m["ppt"].call_args.args[0] == [normal_tool]
