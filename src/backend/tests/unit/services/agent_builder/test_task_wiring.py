"""The per-task steps CrewPreparation applies before and after building a Task."""

from unittest.mock import MagicMock, patch

import pytest

from src.services.agent_builder import task_wiring
from src.services.agent_builder.crew_preparation import CrewPreparation


class TestKnowledgeTool:
    def test_found_by_name_in_the_task(self):
        assert task_wiring.has_knowledge_tool(["DatabricksKnowledgeSearchTool"], [])

    def test_found_by_the_seed_id_as_int_or_str(self):
        assert task_wiring.has_knowledge_tool([36], [])
        assert task_wiring.has_knowledge_tool(["36"], [])

    def test_found_through_a_duplicate_rows_resolved_name(self):
        assert task_wiring.has_knowledge_tool(["83"], ["DatabricksKnowledgeSearchTool"])

    def test_absent(self):
        assert not task_wiring.has_knowledge_tool(["12"], ["PerplexityTool"])


class TestToolRefs:
    def test_reads_tools_then_original_tools(self):
        assert task_wiring.task_tool_refs({"tools": ["a", 3]}) == ["a", 3]
        assert task_wiring.task_tool_refs({"tools": [], "_original_tools": [36]}) == [
            36
        ]

    def test_drops_what_is_not_an_id_or_a_name(self):
        assert task_wiring.task_tool_refs({"tools": ["a", {"name": "x"}, None]}) == [
            "a"
        ]
        assert task_wiring.task_tool_refs({"tools": "a"}) == []
        assert task_wiring.task_tool_refs({}) == []


class TestKnowledgeFiles:
    AGENTS = [
        {
            "id": "a1",
            "role": "Researcher",
            "knowledge_sources": [
                {"fileInfo": {"filename": "one.pdf"}},
                {"metadata": {"filename": "two.pdf"}},
                {"fileInfo": None, "metadata": {"filename": "three.pdf"}},
                {"fileInfo": {}},
                "not-a-source",
            ],
        },
        {
            "id": "a2",
            "role": "Writer",
            "knowledge_sources": [{"fileInfo": {"filename": "w.pdf"}}],
        },
    ]

    def test_matches_the_agent_by_id_or_role(self):
        assert task_wiring.knowledge_files(self.AGENTS, "a2") == ["w.pdf"]
        assert task_wiring.knowledge_files(self.AGENTS, "Writer") == ["w.pdf"]

    def test_reads_fileinfo_then_metadata_and_skips_malformed_sources(self):
        assert task_wiring.knowledge_files(self.AGENTS, "a1") == [
            "one.pdf",
            "two.pdf",
            "three.pdf",
        ]

    def test_falls_back_to_the_first_agent(self):
        assert task_wiring.knowledge_files(self.AGENTS, "nobody")[0] == "one.pdf"

    def test_no_agents_and_no_sources_mean_no_files(self):
        assert task_wiring.knowledge_files([], "a1") == []
        assert (
            task_wiring.knowledge_files([{"id": "a1", "knowledge_sources": None}], "a1")
            == []
        )


class TestNudge:
    def test_lists_the_files_when_there_are_any(self):
        assert "  - one.pdf" in task_wiring.knowledge_nudge(["one.pdf"])
        assert "Available Knowledge Files" not in task_wiring.knowledge_nudge([])

    def test_prepends_once(self):
        config = {"description": "Summarise the report."}
        assert task_wiring.prepend_knowledge_nudge(config, [])
        assert config["description"].endswith("Summarise the report.")
        assert config["description"].startswith("**CRITICAL INSTRUCTION**")
        once = config["description"]
        assert not task_wiring.prepend_knowledge_nudge(config, [])
        assert config["description"] == once

    def test_a_missing_description_still_gets_the_nudge(self):
        config = {"description": None}
        assert task_wiring.prepend_knowledge_nudge(config, [])
        assert config["description"].startswith("**CRITICAL INSTRUCTION**")


class TestContextRefs:
    @pytest.mark.parametrize(
        "value, refs",
        [
            (["a", 2], ["a", "2"]),
            ("a", ["a"]),
            ({"task_ids": ["a", 3]}, ["a", "3"]),
            ({"task_ids": "a"}, ["a"]),
            ([], None),
            ("  ", None),
            ({}, None),
            ({"task_ids": []}, None),
            (None, None),
        ],
    )
    def test_every_shape_the_ui_sends(self, value, refs):
        assert task_wiring.context_refs(value) == refs

    def test_take_context_keeps_refs_for_a_multi_task_crew(self):
        config = {"context": ["a"]}
        assert task_wiring.take_context(config, multi_task=True) == ["a"]
        assert config == {"_context_refs": ["a"]}

    def test_take_context_drops_it_for_a_single_task(self):
        config = {"context": ["a"]}
        assert task_wiring.take_context(config, multi_task=False) is None
        assert config == {}

    def test_take_context_without_context_changes_nothing(self):
        config = {"name": "t"}
        assert task_wiring.take_context(config, multi_task=True) is None
        assert config == {"name": "t"}


class TestSavedContextRefs:
    def test_absent_means_none_and_malformed_means_empty(self):
        assert task_wiring.saved_context_refs({}) is None
        assert task_wiring.saved_context_refs({"_context_refs": None}) is None
        assert task_wiring.saved_context_refs({"_context_refs": "a"}) == []
        assert task_wiring.saved_context_refs({"_context_refs": ["a", 1]}) == ["a", "1"]


class TestProcessAndNames:
    def test_crew_process(self):
        assert task_wiring.crew_process({"crew": {"process": "Parallel"}}) == "parallel"
        assert task_wiring.crew_process({"crew": None}) == ""
        assert task_wiring.crew_process({}) == ""

    def test_only_a_context_free_task_in_a_parallel_crew_runs_async(self):
        assert task_wiring.runs_async({}, "parallel")
        assert not task_wiring.runs_async({"_context_refs": ["a"]}, "parallel")
        assert not task_wiring.runs_async({"async_execution": True}, "sequential")

    def test_execution_name_prefers_the_run_name(self):
        assert task_wiring.execution_name({"run_name": "r", "execution_id": "e"}) == "r"
        assert (
            task_wiring.execution_name(
                {"inputs": {"run_name": "i"}, "execution_id": "e"}
            )
            == "i"
        )
        assert task_wiring.execution_name({"inputs": None, "execution_id": "e"}) == "e"

    def test_find_task_strips_the_ui_prefix(self):
        tasks = {"abc": "A"}
        assert task_wiring.find_task("abc", tasks) == "A"
        assert task_wiring.find_task("task_abc", tasks) == "A"
        assert task_wiring.find_task("task_zzz", tasks) is None


def _preparation(tasks):
    prep = CrewPreparation(
        {"agents": [{"id": "a", "role": "A"}], "tasks": tasks},
        tool_service=None,
        tool_factory=None,
    )
    prep.agents = {"a": MagicMock()}
    return prep


def _built(count):
    built = []
    for _ in range(count):
        task = MagicMock()
        task.async_execution = False
        task.context = None
        built.append(task)
    return built


class TestCreateTasksWiring:
    """Regressions found while splitting ``_create_tasks`` into named steps."""

    @pytest.mark.asyncio
    async def test_a_task_with_no_id_or_name_still_gets_its_context(self):
        # The second pass used to look tasks up by config.get("id", config.get("name")),
        # which is None here, while the first pass stored it as "task_1": the
        # context was silently never set.
        first, second = _built(2)
        prep = _preparation(
            [
                {"id": "first", "description": "d", "agent": "a"},
                {"description": "d", "agent": "a", "context": ["first"]},
            ]
        )
        with patch(
            "src.services.agent_builder.task_adapter.create_task",
            side_effect=[first, second],
        ):
            assert await prep._create_tasks() is True
        assert second.context == [first]

    @pytest.mark.asyncio
    async def test_a_dict_context_naming_an_int_id_resolves(self):
        first, second = _built(2)
        prep = _preparation(
            [
                {"id": 7, "name": "first", "description": "d", "agent": "a"},
                {
                    "id": 8,
                    "name": "second",
                    "description": "d",
                    "agent": "a",
                    "context": {"task_ids": [7]},
                },
            ]
        )
        with patch(
            "src.services.agent_builder.task_adapter.create_task",
            side_effect=[first, second],
        ):
            assert await prep._create_tasks() is True
        assert second.context == [first]

    @pytest.mark.asyncio
    async def test_the_nudge_is_added_only_to_a_first_task_with_the_tool(self):
        prep = _preparation(
            [
                {
                    "id": "t1",
                    "description": "First.",
                    "agent": "a",
                    "tools": ["DatabricksKnowledgeSearchTool"],
                },
                {
                    "id": "t2",
                    "description": "Second.",
                    "agent": "a",
                    "tools": ["DatabricksKnowledgeSearchTool"],
                },
            ]
        )
        with patch(
            "src.services.agent_builder.task_adapter.create_task", side_effect=_built(2)
        ):
            assert await prep._create_tasks() is True
        first, second = prep.config["tasks"]
        assert first["description"].startswith("**CRITICAL INSTRUCTION**")
        assert second["description"] == "Second."
        # The tool was already listed; it is not added a second time.
        assert first["tools"] == ["DatabricksKnowledgeSearchTool"]

    @pytest.mark.asyncio
    async def test_a_parallel_crew_gets_one_join_task(self):
        tasks = _built(2)
        for task in tasks:
            task.async_execution = True
        prep = _preparation(
            [
                {"id": "t1", "description": "d", "agent": "a"},
                {"id": "t2", "description": "d", "agent": "a"},
            ]
        )
        prep.config["crew"] = {"process": "parallel"}
        join = MagicMock()
        harness = MagicMock()
        harness.build_task.return_value = join
        with (
            patch(
                "src.services.agent_builder.task_adapter.create_task", side_effect=tasks
            ),
            patch(
                "src.services.agent_builder.crew_preparation.active_harness",
                return_value=harness,
            ),
        ):
            assert await prep._create_tasks() is True
        assert prep.tasks == [*tasks, join]
        assert harness.build_task.call_args.kwargs["context"] == tasks
        assert harness.build_task.call_args.kwargs["async_execution"] is False
        assert all(cfg["async_execution"] is True for cfg in prep.config["tasks"])
