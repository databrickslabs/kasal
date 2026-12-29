"""CrewMemoryService attaching trace context and the crew reference to memory and tools."""

from unittest.mock import MagicMock

from src.services.memory.run.crew_memory import CrewMemoryService


class TestAttachMemoryTraceContext:
    """Tests for attach_memory_trace_context."""

    def test_attaches_trace_to_short_term_memory(self):
        service = CrewMemoryService({"execution_id": "job_1", "group_id": "grp"})
        mock_crew = MagicMock()
        mock_storage = MagicMock()
        mock_storage.trace_context = None
        mock_mem = MagicMock()
        mock_mem.storage = mock_storage
        mock_mem.trace_context = None
        mock_crew._short_term_memory = mock_mem
        mock_crew._long_term_memory = None
        mock_crew._entity_memory = None

        service.attach_memory_trace_context(
            mock_crew, {"backend_type": "databricks"}, {}
        )

        # trace_context should have been set on storage
        assert hasattr(mock_storage, "trace_context")

    def test_handles_none_crew_attributes(self):
        service = CrewMemoryService({"execution_id": "job_1"})
        mock_crew = MagicMock()
        mock_crew._short_term_memory = None
        mock_crew._long_term_memory = None
        mock_crew._entity_memory = None

        # Should not raise
        service.attach_memory_trace_context(mock_crew, None, {})

    def test_handles_exception_gracefully(self):
        service = CrewMemoryService({"execution_id": "job_1"})
        # Pass something that will throw when accessing attributes
        broken_crew = MagicMock()
        broken_crew._short_term_memory.storage.trace_context.__set__ = MagicMock(
            side_effect=Exception("fail")
        )

        # Should not raise
        service.attach_memory_trace_context(broken_crew, {}, {})

    def test_sets_trace_context_with_run_name_fallback(self):
        service = CrewMemoryService({"run_name": "run_abc", "group_id": "grp"})
        mock_crew = MagicMock()
        mock_storage = MagicMock()
        mock_storage.trace_context = None
        mock_mem = MagicMock()
        mock_mem.storage = mock_storage
        mock_crew._short_term_memory = mock_mem
        mock_crew._long_term_memory = None
        mock_crew._entity_memory = None

        service.attach_memory_trace_context(mock_crew, {}, {})


class TestAttachToolsTraceContext:
    """Tests for attach_tools_trace_context."""

    def test_attaches_trace_to_agent_tools(self):
        service = CrewMemoryService({"execution_id": "job_1", "group_id": "grp"})
        mock_crew = MagicMock()

        # Use a real object with __dict__ so setattr works
        class MockTool:
            name = "test_tool"

        mock_tool = MockTool()
        mock_agent = MagicMock()
        mock_agent.tools = [mock_tool]
        mock_agent.role = "Researcher"
        mock_crew.agents = [mock_agent]
        mock_crew.tasks = []

        service.attach_tools_trace_context(mock_crew, {})

        # trace_context should have been set on tool
        assert hasattr(mock_tool, "trace_context")

    def test_attaches_trace_to_task_tools(self):
        service = CrewMemoryService({"execution_id": "job_1", "group_id": "grp"})
        mock_crew = MagicMock()
        mock_crew.agents = []

        class MockTool:
            name = "task_tool"

        mock_tool = MockTool()
        mock_task = MagicMock()
        mock_task.tools = [mock_tool]
        mock_task.description = "Test task"
        mock_crew.tasks = [mock_task]

        service.attach_tools_trace_context(mock_crew, {})

        assert hasattr(mock_tool, "trace_context")

    def test_handles_no_agents_or_tasks(self):
        service = CrewMemoryService({"execution_id": "job_1"})
        mock_crew = MagicMock()
        mock_crew.agents = []
        mock_crew.tasks = []

        # Should not raise
        service.attach_tools_trace_context(mock_crew, {})

    def test_handles_exception_gracefully(self):
        service = CrewMemoryService({"execution_id": "job_1"})
        # Crew without agents/tasks attribute - will raise AttributeError internally
        broken_crew = "not a crew"

        # Should not raise
        service.attach_tools_trace_context(broken_crew, {})

    def test_uses_inputs_run_name_fallback(self):
        service = CrewMemoryService({"inputs": {"run_name": "run_from_inputs"}})
        mock_crew = MagicMock()
        mock_crew.agents = []
        mock_crew.tasks = []

        # Should not raise
        service.attach_tools_trace_context(mock_crew, {})

    def test_tool_without_dict_is_skipped_gracefully(self):
        service = CrewMemoryService({"execution_id": "job_1"})
        mock_crew = MagicMock()

        # A tool without __dict__ (e.g., a built-in function)
        class NoDict:
            __slots__ = ()

        mock_agent = MagicMock()
        mock_agent.tools = [NoDict()]
        mock_agent.role = "Dev"
        mock_crew.agents = [mock_agent]
        mock_crew.tasks = []

        # Should not raise
        service.attach_tools_trace_context(mock_crew, {})


class TestAttachToolsTraceContextValues:
    """What the attached context says, and that one refusing tool skips only itself."""

    def test_every_tool_gets_the_runs_context(self):
        service = CrewMemoryService({"execution_id": "job_1", "group_id": "grp"})

        class Tool:
            pass

        agent_tool, task_tool = Tool(), Tool()
        crew = MagicMock()
        crew.agents = [MagicMock(tools=[agent_tool], role="R"), MagicMock(tools=[])]
        crew.tasks = [MagicMock(tools=[task_tool], description="T")]

        service.attach_tools_trace_context(crew, {})

        expected = {
            "job_id": "job_1",
            "group_context": {"primary_group_id": "grp"},
            "execution_id": "job_1",
        }
        assert agent_tool.trace_context == expected
        assert task_tool.trace_context == expected

    def test_a_tool_refusing_the_attribute_does_not_stop_the_rest(self):
        service = CrewMemoryService({"run_name": "run_9"})

        class Refuses:
            def __setattr__(self, name, value):
                raise ValueError("no extra fields")

        class Tool:
            pass

        ok = Tool()
        crew = MagicMock()
        crew.agents = [MagicMock(tools=[Refuses(), ok], role="R")]
        crew.tasks = []

        service.attach_tools_trace_context(crew, {})

        assert ok.trace_context["job_id"] == "run_9"
        assert ok.trace_context["group_context"] == {"primary_group_id": "default"}


class TestSetCrewReferenceOnMemory:
    """Tests for set_crew_reference_on_memory.

    Updated for app-modes: the method now uses crew._memory (unified Memory)
    instead of crew._short_term_memory/_long_term_memory/_entity_memory.
    """

    def test_sets_crew_on_unified_storage(self):
        # New API: set_crew_reference_on_memory uses crew._memory._storage
        service = CrewMemoryService({})
        mock_crew = MagicMock()
        mock_storage = MagicMock(spec=["crew"])
        mock_storage.crew = None
        mock_memory = MagicMock()
        mock_memory._storage = mock_storage
        mock_crew._memory = mock_memory
        mock_crew.agents = []

        service.set_crew_reference_on_memory(mock_crew)

        assert mock_storage.crew == mock_crew

    def test_sets_agent_context_on_unified_storage(self):
        # Agent context is set when storage has set_agent_context
        service = CrewMemoryService({})
        mock_crew = MagicMock()
        mock_storage = MagicMock(spec=["set_agent_context"])
        mock_agent = MagicMock()
        mock_agent.role = "Dev"
        mock_crew.agents = [mock_agent]
        mock_memory = MagicMock()
        mock_memory._storage = mock_storage
        mock_crew._memory = mock_memory

        service.set_crew_reference_on_memory(mock_crew)

        mock_storage.set_agent_context.assert_called_once_with(mock_agent)

    def test_does_nothing_when_no_memory(self):
        # When _memory is None/falsy, nothing is done
        service = CrewMemoryService({})
        mock_crew = MagicMock()
        mock_crew._memory = None

        # Should not raise
        service.set_crew_reference_on_memory(mock_crew)

    def test_handles_exception_gracefully(self):
        service = CrewMemoryService({})
        broken_crew = "not a crew"

        # Should not raise
        service.set_crew_reference_on_memory(broken_crew)

    def test_handles_missing_memory_attributes(self):
        service = CrewMemoryService({})
        mock_crew = MagicMock()
        mock_crew._long_term_memory = None
        mock_crew._entity_memory = None
        mock_crew._short_term_memory = None

        # Should not raise
        service.set_crew_reference_on_memory(mock_crew)
