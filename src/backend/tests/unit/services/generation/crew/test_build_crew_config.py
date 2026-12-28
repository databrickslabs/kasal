"""build_crew_config_from_generated: the ChatMode auto-execute crew config."""

from src.services.generation.crews import CrewGenerationService


class TestBuildCrewConfigFromGenerated:
    """build_crew_config_from_generated mirrors the frontend builder for the
    ChatMode auto-execute path (AgentBuilder never calls it)."""

    @staticmethod
    def _req(**kw):
        from src.schemas.crew import CrewStreamingRequest

        return CrewStreamingRequest(prompt="p", **kw)

    def test_current_message_id_survives_dispatch_to_execution_config(self):
        from src.schemas.dispatcher import DispatcherRequest
        from src.schemas.execution import CrewConfig
        from src.services.chat.streaming_request import streaming_request_for

        request = DispatcherRequest(
            message="Make the LLM presentation nicer",
            session_id="chat-1",
            user_message_id="redesign-1",
            auto_execute=True,
        )
        streaming = streaming_request_for(request, None, [])
        config = CrewGenerationService.build_crew_config_from_generated(
            streaming, [], []
        )
        parsed = CrewConfig(**config)
        assert parsed.session_id == "chat-1"
        assert parsed.inputs["chat_user_message_id"] == "redesign-1"

    def test_keys_links_and_top_level(self):
        req = self._req(
            original_prompt="find swiss poets",
            model="m1",
            session_id="s1",
            memory_workspace_scope=False,
        )
        agents = [
            {
                "id": "a1",
                "role": "Researcher",
                "goal": "g",
                "backstory": "b",
                "tools": ["x"],
            }
        ]
        tasks = [
            {
                "id": "t1",
                "description": "do it",
                "expected_output": "out",
                "agent_id": "a1",
                "context": ["t0"],
                "tools": [],
            }
        ]
        cfg = CrewGenerationService.build_crew_config_from_generated(req, agents, tasks)
        # agent_<id> / task_<id> keys, role copied, task→agent + task→task links resolved
        assert cfg["agents_yaml"]["agent_a1"]["role"] == "Researcher"
        assert cfg["tasks_yaml"]["task_t1"]["agent"] == "agent_a1"
        assert cfg["tasks_yaml"]["task_t1"]["context"] == ["task_t0"]
        # description grounded with the user request
        assert "find swiss poets" in cfg["tasks_yaml"]["task_t1"]["description"]
        # top-level execution config. Default answer mode is 'chat' → a single
        # light agent (execution_type='agent'), no reasoning budget; the removed
        # planner must not reappear as a config key.
        assert cfg["model"] == "m1" and cfg["execution_type"] == "agent"
        assert cfg["reasoning"] is False
        assert "planning" not in cfg and "planning_llm" not in cfg
        assert cfg["session_id"] == "s1" and cfg["memory_workspace_scope"] is False

    def test_request_model_applied_as_agent_llm_when_absent(self):
        """The chat/generation model picker must reach the agent's LLM, so the
        light-agent path doesn't silently fall back to the engine default
        (maverick), which can't reliably tool-call MCP servers."""
        agents = [{"id": "a1", "role": "r", "goal": "g", "backstory": "b", "tools": []}]
        tasks = [{"id": "t1", "description": "d", "agent_id": "a1"}]
        cfg = CrewGenerationService.build_crew_config_from_generated(
            self._req(model="databricks-claude-sonnet-4-5"), agents, tasks
        )
        assert cfg["agents_yaml"]["agent_a1"]["llm"] == "databricks-claude-sonnet-4-5"

    def test_explicit_agent_llm_not_overridden_by_request_model(self):
        """A per-agent model (from generation) wins over the request model."""
        agents = [
            {
                "id": "a1",
                "role": "r",
                "goal": "g",
                "backstory": "b",
                "tools": [],
                "llm": "databricks-gpt-5",
            }
        ]
        tasks = [{"id": "t1", "description": "d", "agent_id": "a1"}]
        cfg = CrewGenerationService.build_crew_config_from_generated(
            self._req(model="databricks-claude-sonnet-4-5"), agents, tasks
        )
        assert cfg["agents_yaml"]["agent_a1"]["llm"] == "databricks-gpt-5"

    def test_no_request_model_leaves_agent_llm_unset(self):
        """Without a picked model, the agent carries no llm (engine default applies)."""
        agents = [{"id": "a1", "role": "r", "goal": "g", "backstory": "b", "tools": []}]
        tasks = [{"id": "t1", "description": "d", "agent_id": "a1"}]
        cfg = CrewGenerationService.build_crew_config_from_generated(
            self._req(), agents, tasks
        )
        assert "llm" not in cfg["agents_yaml"]["agent_a1"]

    def test_chat_mode_type_drives_reasoning_budget_and_execution_type(
        self, monkeypatch
    ):
        """The ChatMode answer mode maps to a MODEL reasoning budget (thinking
        effort) + execution_type: chat → single light agent, no extra thinking;
        research → crew at medium effort; deep → crew at high effort. The old
        `planning` / `planning_llm` flags are gone (the prose planner was a no-op
        and was removed), so they must never appear in the config."""
        # The old local-model reasoning kill switch is gone; assert it stays gone.
        monkeypatch.setenv("LOCAL_LLM_BASE_URL", "http://localhost:8081/v1")
        agents = [{"id": "a1", "role": "r", "goal": "g", "backstory": "b", "tools": []}]
        tasks = [{"id": "t1", "description": "d", "agent_id": "a1"}]

        chat = CrewGenerationService.build_crew_config_from_generated(
            self._req(chat_mode_type="chat", model="m1"), agents, tasks
        )
        assert chat["execution_type"] == "agent"
        assert chat["reasoning"] is False
        assert "reasoning_config" not in chat["inputs"]
        assert "planning" not in chat and "planning_llm" not in chat["inputs"]

        research = CrewGenerationService.build_crew_config_from_generated(
            self._req(chat_mode_type="research", model="m1"), agents, tasks
        )
        assert research["execution_type"] == "crew"
        assert research["reasoning"] is True
        assert research["inputs"]["reasoning_config"] == {"reasoning_effort": "medium"}
        assert "planning" not in research and "planning_llm" not in research["inputs"]

        deep = CrewGenerationService.build_crew_config_from_generated(
            self._req(chat_mode_type="deep", model="m1"), agents, tasks
        )
        assert deep["execution_type"] == "crew"
        assert deep["reasoning"] is True
        assert deep["inputs"]["reasoning_config"] == {"reasoning_effort": "high"}
        assert "planning" not in deep and "planning_llm" not in deep["inputs"]

    def test_local_llm_no_longer_disables_reasoning(self, monkeypatch):
        """The blanket LOCAL_LLM_BASE_URL kill switch was CrewAI-specific (its
        StepObservation reasoning broke on OpenAI-compatible endpoints). A native
        `reasoning_effort` parameter has no such problem, and unsupported models are
        already dropped by the per-model capability gate — so a local reasoning-capable
        model must now be allowed to use its budget."""
        monkeypatch.setenv("LOCAL_LLM_BASE_URL", "http://localhost:8081/v1")
        cfg = CrewGenerationService.build_crew_config_from_generated(
            self._req(chat_mode_type="deep", model="m1"),
            [{"id": "a1", "role": "r"}],
            [{"id": "t1", "description": "d", "agent_id": "a1"}],
        )
        assert cfg["reasoning"] is True
        assert cfg["inputs"]["reasoning_config"] == {"reasoning_effort": "high"}

    def test_mcp_servers_injected_into_agents_and_tasks(self):
        req = self._req(mcp_servers=["Databricks Genie: Sales"])
        cfg = CrewGenerationService.build_crew_config_from_generated(
            req,
            [{"id": "a1", "role": "r", "tools": []}],
            [{"id": "t1", "description": "d", "agent_id": "a1"}],
        )
        servers = {"servers": ["Databricks Genie: Sales"]}
        assert cfg["agents_yaml"]["agent_a1"]["tool_configs"]["MCP_SERVERS"] == servers
        assert cfg["tasks_yaml"]["task_t1"]["tool_configs"]["MCP_SERVERS"] == servers
        assert "Databricks Genie: Sales" in cfg["tasks_yaml"]["task_t1"]["description"]

    def test_skills_attached_to_every_agent(self):
        """Skills picked in the chat "+" menu attach to every agent (skills are
        agent-level; the kernel builder reads spec["skills"]). Not put on tasks —
        inject_skills reads the AGENT spec."""
        req = self._req(skills=["databricks-sql", "writing-agent-tasks"])
        cfg = CrewGenerationService.build_crew_config_from_generated(
            req,
            [
                {"id": "a1", "role": "r", "tools": []},
                {"id": "a2", "role": "r2", "tools": []},
            ],
            [{"id": "t1", "description": "d", "agent_id": "a1"}],
        )
        picked = ["databricks-sql", "writing-agent-tasks"]
        assert cfg["agents_yaml"]["agent_a1"]["skills"] == picked
        assert cfg["agents_yaml"]["agent_a2"]["skills"] == picked
        # Skills are agent-level — never leak onto the task entry.
        assert "skills" not in cfg["tasks_yaml"]["task_t1"]

    def test_skills_union_with_generated_agent_skills(self):
        """A chat-turn pick ADDS to (never replaces) skills the generator already
        put on an agent, deduplicated and order-preserving."""
        req = self._req(skills=["shared", "picked"])
        cfg = CrewGenerationService.build_crew_config_from_generated(
            req,
            [{"id": "a1", "role": "r", "tools": [], "skills": ["generated", "shared"]}],
            [{"id": "t1", "description": "d", "agent_id": "a1"}],
        )
        assert cfg["agents_yaml"]["agent_a1"]["skills"] == [
            "generated",
            "shared",
            "picked",
        ]

    def test_generated_agent_skills_kept_when_none_picked(self):
        """With no chat-turn pick, an agent's own generated skills survive via
        the OPTIONAL_AGENT_FIELDS copy loop."""
        cfg = CrewGenerationService.build_crew_config_from_generated(
            self._req(),
            [{"id": "a1", "role": "r", "tools": [], "skills": ["generated"]}],
            [{"id": "t1", "description": "d", "agent_id": "a1"}],
        )
        assert cfg["agents_yaml"]["agent_a1"]["skills"] == ["generated"]

    def test_no_skills_leaves_no_skills_key(self):
        cfg = CrewGenerationService.build_crew_config_from_generated(
            self._req(),
            [{"id": "a1", "role": "r", "tools": []}],
            [{"id": "t1", "description": "d", "agent_id": "a1"}],
        )
        assert "skills" not in cfg["agents_yaml"]["agent_a1"]

    def test_knowledge_file_paths_injected_into_agents_and_tasks(self):
        """A chat turn with attached files threads knowledge_file_paths into the
        DatabricksKnowledgeSearchTool tool_configs on BOTH the agent and the task
        — the light agent reads the AGENT's tool_configs, so this is what scopes
        the knowledge search to the uploaded file instead of group-wide."""
        paths = ["uploads/g/e/Kindeswohlgefährdung Schule Oberrieden.pdf"]
        req = self._req(knowledge_file_paths=paths)
        cfg = CrewGenerationService.build_crew_config_from_generated(
            req,
            [{"id": "a1", "role": "r", "tools": ["DatabricksKnowledgeSearchTool"]}],
            [
                {
                    "id": "t1",
                    "description": "d",
                    "agent_id": "a1",
                    "tools": ["DatabricksKnowledgeSearchTool"],
                }
            ],
        )
        scope = {"file_paths": paths}
        assert (
            cfg["agents_yaml"]["agent_a1"]["tool_configs"][
                "DatabricksKnowledgeSearchTool"
            ]
            == scope
        )
        assert (
            cfg["tasks_yaml"]["task_t1"]["tool_configs"][
                "DatabricksKnowledgeSearchTool"
            ]
            == scope
        )

    def test_no_knowledge_file_paths_no_scoping_injected(self):
        """Without attached files, no DatabricksKnowledgeSearchTool scoping is
        added (the tool, if present, searches group-wide)."""
        req = self._req()  # knowledge_file_paths defaults to []
        cfg = CrewGenerationService.build_crew_config_from_generated(
            req,
            [{"id": "a1", "role": "r", "tools": ["DatabricksKnowledgeSearchTool"]}],
            [{"id": "t1", "description": "d", "agent_id": "a1"}],
        )
        assert "DatabricksKnowledgeSearchTool" not in (
            cfg["agents_yaml"]["agent_a1"].get("tool_configs", {})
        )

    def test_disable_memory_forces_agent_memory_false(self):
        req = self._req(disable_memory=True)
        cfg = CrewGenerationService.build_crew_config_from_generated(
            req, [{"id": "a1", "role": "r"}], []
        )
        assert cfg["agents_yaml"]["agent_a1"]["memory"] is False

    def test_no_mcp_leaves_no_tool_configs(self):
        req = self._req()  # prompt="p" → grounds with the user request, no MCP
        cfg = CrewGenerationService.build_crew_config_from_generated(
            req,
            [{"id": "a1", "role": "r"}],
            [{"id": "t1", "description": "d", "agent_id": "a1"}],
        )
        assert "tool_configs" not in cfg["agents_yaml"]["agent_a1"]
        assert "tool_configs" not in cfg["tasks_yaml"]["task_t1"]
        desc = cfg["tasks_yaml"]["task_t1"]["description"]
        assert desc.startswith("d") and "USER REQUEST" in desc
        assert "MCP data sources" not in desc

    def test_agentbricks_endpoint_injected_into_agents_and_tasks(self):
        # Endpoint picked in the chat "+" — equip + configure the AgentBricksTool
        # (seed id 71) on every agent and task so the auto-executed ChatMode run
        # reaches the endpoint (regression: this path injected MCP but not AgentBricks,
        # so the tool ran unconfigured → "endpoint name is not configured").
        req = self._req(agentbricks_endpoints=["mas-9f2-endpoint"])
        cfg = CrewGenerationService.build_crew_config_from_generated(
            req,
            [{"id": "a1", "role": "r", "tools": []}],
            [{"id": "t1", "description": "d", "agent_id": "a1", "tools": ["71"]}],
        )
        endpoint_cfg = {"endpointName": ["mas-9f2-endpoint"]}
        agent = cfg["agents_yaml"]["agent_a1"]
        task = cfg["tasks_yaml"]["task_t1"]
        # Tool equipped on both (agent had none → appended; task already listed it → kept once)
        assert "71" in agent["tools"]
        assert task["tools"].count("71") == 1
        assert agent["tool_configs"]["AgentBricksTool"] == endpoint_cfg
        assert task["tool_configs"]["AgentBricksTool"] == endpoint_cfg
        assert "Agent Bricks agent is assigned" in task["description"]

    def test_agentbricks_tool_stripped_when_no_endpoint(self):
        # The generator/LLM may equip AgentBricksTool (71 / "AgentBricksTool") on its
        # own when the prompt mentions agentbricks. With NO endpoint picked, strip it
        # so an unconfigured tool never reaches — and aborts — the run.
        req = self._req()
        cfg = CrewGenerationService.build_crew_config_from_generated(
            req,
            [{"id": "a1", "role": "r", "tools": ["71"]}],
            [
                {
                    "id": "t1",
                    "description": "d",
                    "agent_id": "a1",
                    "tools": ["71", "AgentBricksTool"],
                }
            ],
        )
        assert cfg["agents_yaml"]["agent_a1"]["tools"] == []
        assert cfg["tasks_yaml"]["task_t1"]["tools"] == []
        assert "tool_configs" not in cfg["tasks_yaml"]["task_t1"]
        assert (
            "Agent Bricks agent is assigned"
            not in cfg["tasks_yaml"]["task_t1"]["description"]
        )

    def test_agentbricks_filter_preserves_other_tools(self):
        # The equip/strip helper must touch ONLY the AgentBricksTool reference
        # (id 71 / "AgentBricksTool") — every other tool passes through untouched,
        # whether an endpoint is picked or not.
        with_ep = CrewGenerationService.build_crew_config_from_generated(
            self._req(agentbricks_endpoints=["mas-1"]),
            [{"id": "a1", "role": "r", "tools": ["35", "SerperDevTool"]}],
            [{"id": "t1", "description": "d", "agent_id": "a1", "tools": ["35"]}],
        )
        # Other tools kept; AgentBricksTool appended.
        assert with_ep["agents_yaml"]["agent_a1"]["tools"] == [
            "35",
            "SerperDevTool",
            "71",
        ]
        assert with_ep["tasks_yaml"]["task_t1"]["tools"] == ["35", "71"]

        without_ep = CrewGenerationService.build_crew_config_from_generated(
            self._req(),
            [{"id": "a1", "role": "r", "tools": ["35", "SerperDevTool"]}],
            [{"id": "t1", "description": "d", "agent_id": "a1", "tools": ["35", "71"]}],
        )
        # Other tools kept; only AgentBricksTool (71) stripped.
        assert without_ep["agents_yaml"]["agent_a1"]["tools"] == ["35", "SerperDevTool"]
        assert without_ep["tasks_yaml"]["task_t1"]["tools"] == ["35"]
