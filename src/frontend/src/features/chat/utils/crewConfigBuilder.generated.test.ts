/**
 * buildCrewConfigFromGenerated: turning a generated crew (agents + tasks from
 * the crew generator) into the crew execution config — tools and their
 * configs, MCP / Agent Bricks selections, task grounding and memory.
 */
import { describe, it, expect } from 'vitest';
import { buildCrewConfigFromGenerated } from './crewConfigBuilder';

describe('buildCrewConfigFromGenerated — agents', () => {
  it('builds agents with applicable tool_configs and optional fields', () => {
    const config = buildCrewConfigFromGenerated(
      [
        {
          id: 'a1',
          role: 'Role',
          goal: 'Goal',
          backstory: 'Story',
          tools: ['GenieTool', 'OtherTool'],
          llm: 'gpt-4',
          verbose: true,
          memory: null, // skipped
          allow_delegation: undefined, // skipped
        },
      ],
      [],
      { model: 'model-x', toolConfigs: { GenieTool: { spaceId: '123' } } }, // only GenieTool applies
    );

    const agent = config.agents_yaml.agent_a1;
    expect(agent.role).toBe('Role');
    expect(agent.tools).toEqual(['GenieTool', 'OtherTool']);
    expect(agent.tool_configs).toEqual({ GenieTool: { spaceId: '123' } });
    expect(agent.llm).toBe('gpt-4');
    expect(agent.verbose).toBe(true);
    expect(agent).not.toHaveProperty('memory');
    expect(agent).not.toHaveProperty('allow_delegation');
  });

  it('builds agents without toolConfigs and with missing id (empty string key)', () => {
    const config = buildCrewConfigFromGenerated([{ tools: [] }], []);
    // id missing -> '' -> key 'agent_'
    expect(config.agents_yaml).toHaveProperty('agent_');
    expect(config.agents_yaml.agent_.role).toBe('');
  });
});

describe('buildCrewConfigFromGenerated — tool_configs by tool name', () => {
  it('resolves a tool referenced by id to its name when attaching tool_configs', () => {
    // The generated crew lists GenieTool by id ('5'); toolConfigs is keyed by
    // the canonical name. The toolNameMap resolves id → name so the override
    // attaches under "GenieTool" (what the backend looks up). Without this the
    // Genie space never reaches the tool.
    const config = buildCrewConfigFromGenerated(
      [{ id: 'a1', tools: ['5'] }],
      [{ id: 't1', tools: ['5'], agent_id: 'a1' }],
      {
        toolConfigs: { GenieTool: { spaceId: 'space-1' } },
        toolNameMap: { '5': 'GenieTool' }, // id → name
      },
    );
    expect(config.agents_yaml.agent_a1.tool_configs).toEqual({ GenieTool: { spaceId: 'space-1' } });
    expect(config.tasks_yaml.task_t1.tool_configs).toEqual({ GenieTool: { spaceId: 'space-1' } });
  });

  it('does not add tool_configs when no tools match and handles non-array tools', () => {
    const config = buildCrewConfigFromGenerated(
      [
        { id: 'a2', tools: ['NoMatchTool'] },
        { id: 'a3', tools: 'not-array' },
      ],
      [],
      { toolConfigs: { SomeOtherTool: { x: 1 } } },
    );

    expect(config.agents_yaml.agent_a2).not.toHaveProperty('tool_configs');
    expect(config.agents_yaml.agent_a2.tools).toEqual(['NoMatchTool']);
    expect(config.agents_yaml.agent_a3.tools).toEqual([]);
    expect(config.agents_yaml.agent_a3).not.toHaveProperty('tool_configs');
    expect(config.model).toBeUndefined();
  });
});

describe('buildCrewConfigFromGenerated — MCP servers', () => {
  it('injects the chat-selected MCP servers into EVERY agent AND task (tool_configs.MCP_SERVERS)', () => {
    const config = buildCrewConfigFromGenerated(
      [
        { id: 'a1', role: 'R1', tools: ['GenieTool'] },
        { id: 'a2', role: 'R2' }, // no tools / no other tool_configs
      ],
      [
        // A task WITH its own tools: in CrewAI those replace the agent's
        // tools, so the MCP selection must ride on the task too or the run
        // never sees the MCP tools.
        { id: 't1', tools: ['31'], agent_id: 'a1' },
        { id: 't2', agent_id: 'a2' }, // and one without tools
      ],
      {
        toolConfigs: { GenieTool: { spaceId: 's' } },
        toolNameMap: {},
        sessionId: null,
        mcpServers: ['Databricks Genie: Sales', 'My MCP'],
      },
    );

    expect(config.agents_yaml.agent_a1.tool_configs).toEqual({
      GenieTool: { spaceId: 's' },
      MCP_SERVERS: { servers: ['Databricks Genie: Sales', 'My MCP'] },
    });
    // Agents without other overrides still get the MCP selection.
    expect(config.agents_yaml.agent_a2.tool_configs).toEqual({
      MCP_SERVERS: { servers: ['Databricks Genie: Sales', 'My MCP'] },
    });
    // Tasks get it too — with and without their own tools.
    expect(config.tasks_yaml.task_t1.tool_configs).toEqual({
      MCP_SERVERS: { servers: ['Databricks Genie: Sales', 'My MCP'] },
    });
    expect(config.tasks_yaml.task_t2.tool_configs).toEqual({
      MCP_SERVERS: { servers: ['Databricks Genie: Sales', 'My MCP'] },
    });
  });

  it('adds no MCP_SERVERS when nothing is selected (default)', () => {
    const config = buildCrewConfigFromGenerated(
      [{ id: 'a1', role: 'R1' }],
      [{ id: 't1', agent_id: 'a1' }],
    );
    expect(config.agents_yaml.agent_a1).not.toHaveProperty('tool_configs');
    expect(config.tasks_yaml.task_t1).not.toHaveProperty('tool_configs');
  });
});

describe('buildCrewConfigFromGenerated — Agent Bricks tool', () => {
  it('equips AgentBricksTool (by catalog id) + endpoint config on every agent AND task when endpoints are picked', () => {
    const config = buildCrewConfigFromGenerated(
      [{ id: 'a1', role: 'R1', tools: ['5'] }],
      [{ id: 't1', tools: ['31'], agent_id: 'a1' }],
      {
        toolNameMap: { '71': 'AgentBricksTool', '5': 'SomeTool' }, // id -> name
        sessionId: null,
        mcpServers: [],
        agentBricksEndpoints: ['mas-81a3c6bb-endpoint'],
      },
    );

    // AgentBricksTool (id 71) added to the agent's tools, configured for the endpoint.
    expect(config.agents_yaml.agent_a1.tools).toContain('71');
    expect((config.agents_yaml.agent_a1.tool_configs as Record<string, unknown>).AgentBricksTool)
      .toEqual({ endpointName: ['mas-81a3c6bb-endpoint'] });
    // Tasks (which override agent tools in CrewAI) get it too.
    expect(config.tasks_yaml.task_t1.tools).toContain('71');
    expect((config.tasks_yaml.task_t1.tool_configs as Record<string, unknown>).AgentBricksTool)
      .toEqual({ endpointName: ['mas-81a3c6bb-endpoint'] });
  });

  it('does NOT add AgentBricksTool when no endpoints are picked', () => {
    const config = buildCrewConfigFromGenerated(
      [{ id: 'a1', role: 'R1', tools: ['5'] }],
      [{ id: 't1', agent_id: 'a1' }],
      { toolNameMap: { '71': 'AgentBricksTool' }, mcpServers: [], agentBricksEndpoints: [] }, // no endpoints
    );
    expect(config.agents_yaml.agent_a1.tools).not.toContain('71');
    expect(config.agents_yaml.agent_a1).not.toHaveProperty('tool_configs');
  });

  it('STRIPS an LLM/generator-added AgentBricksTool when no endpoint is picked (avoids "not configured" abort)', () => {
    // The generator/LLM may add AgentBricksTool on its own because it is an
    // enabled workspace tool. Without a selected endpoint it would abort the
    // run, so it must be removed (by id AND by name) from agents and tasks.
    const config = buildCrewConfigFromGenerated(
      [{ id: 'a1', role: 'R1', tools: ['5', '71'] }],
      [{ id: 't1', agent_id: 'a1', tools: ['AgentBricksTool'] }],
      {
        toolNameMap: { '71': 'AgentBricksTool', '5': 'SomeTool' },
        agentBricksEndpoints: [], // no endpoints picked
      },
    );
    expect(config.agents_yaml.agent_a1.tools).toEqual(['5']);
    expect(config.tasks_yaml.task_t1.tools).toEqual([]);
  });
});

describe('buildCrewConfigFromGenerated — task grounding', () => {
  it('appends the originating user request to every task description', () => {
    const config = buildCrewConfigFromGenerated(
      [{ id: 'a1' }],
      [
        { id: 't1', description: 'Generic mission', agent_id: 'a1' },
        { id: 't2', agent_id: 'a1' }, // no description
      ],
      { mcpServers: [], userRequest: 'what are my top customers?' },
    );
    expect(config.tasks_yaml.task_t1.description).toBe(
      'Generic mission\n\nUSER REQUEST — this run exists to answer it:\nwhat are my top customers?',
    );
    expect(config.tasks_yaml.task_t2.description).toBe(
      '\n\nUSER REQUEST — this run exists to answer it:\nwhat are my top customers?',
    );
  });

  it('names the attached MCP data sources in the task grounding', () => {
    const config = buildCrewConfigFromGenerated(
      [{ id: 'a1' }],
      [{ id: 't1', description: 'Generic mission', agent_id: 'a1' }],
      { mcpServers: ['Databricks Genie: Sales'], userRequest: 'top customers?' },
    );
    expect(config.tasks_yaml.task_t1.description).toBe(
      'Generic mission\n\n' +
      'USER REQUEST — this run exists to answer it:\ntop customers?\n\n' +
      'MCP data sources attached — query them for data questions: Databricks Genie: Sales',
    );
  });
});

describe('buildCrewConfigFromGenerated — Agent Bricks grounding', () => {
  it('appends the Agent Bricks grounding instruction to the task description when an endpoint is picked', () => {
    const withEndpoint = buildCrewConfigFromGenerated(
      [{ id: 'a1' }],
      [{ id: 't1', description: 'Generic mission', agent_id: 'a1' }],
      {
        toolNameMap: { '71': 'AgentBricksTool' },
        mcpServers: [], // no MCP
        userRequest: 'top customers?',
        agentBricksEndpoints: ['mas-81a3c6bb-endpoint'],
      },
    );
    const groundedDesc = withEndpoint.tasks_yaml.task_t1.description as string;
    expect(groundedDesc).toContain('An Agent Bricks agent is assigned');
    expect(groundedDesc).toContain('mas-81a3c6bb-endpoint');

    // With no endpoint picked, the grounding text is absent.
    const noEndpoint = buildCrewConfigFromGenerated(
      [{ id: 'a1' }],
      [{ id: 't1', description: 'Generic mission', agent_id: 'a1' }],
      {
        toolNameMap: { '71': 'AgentBricksTool' },
        userRequest: 'top customers?',
        agentBricksEndpoints: [], // no endpoints
      },
    );
    expect(noEndpoint.tasks_yaml.task_t1.description as string)
      .not.toContain('An Agent Bricks agent is assigned');
  });
});

describe('buildCrewConfigFromGenerated — tasks', () => {
  it('builds tasks with context as string, object, and other types; resolves agent_id', () => {
    const config = buildCrewConfigFromGenerated(
      [{ id: 'agentX', tools: [] }],
      [
        {
          id: 't1',
          description: 'Task one',
          expected_output: 'Out',
          tools: ['GenieTool'],
          async_execution: true,
          agent_id: 'agentX',
          context: ['dep1', { id: 'dep2' }, 42, { noId: true }, null],
          output_file: 'custom.md',
        },
      ],
      { toolConfigs: { GenieTool: { spaceId: 'x' } } },
    );

    const task = config.tasks_yaml.task_t1;
    expect(task.id).toBe('t1');
    expect(task.description).toBe('Task one');
    expect(task.expected_output).toBe('Out');
    expect(task.tools).toEqual(['GenieTool']);
    expect(task.async_execution).toBe(true);
    expect(task.agent).toBe('agent_agentX');
    expect(task.output_file).toBe('custom.md');
    expect(task.tool_configs).toEqual({ GenieTool: { spaceId: 'x' } });
    // context: 'dep1' -> task_dep1; {id:dep2} -> task_dep2; 42 -> '' filtered;
    // {noId} -> '' filtered; null -> '' filtered
    expect(task.context).toEqual(['task_dep1', 'task_dep2']);
  });

  it('resolves agent via task.agent fallback and unknown agent yields null', () => {
    const config = buildCrewConfigFromGenerated(
      [{ id: 'known', tools: [] }],
      [
        { id: 'tA', agent: 'known' }, // uses task.agent fallback
        { id: 'tB', agent_id: 'unknown' }, // not in map -> null
        { id: 'tC' }, // no agent at all -> '' -> null
      ],
    );

    expect(config.tasks_yaml.task_tA.agent).toBe('agent_known');
    expect(config.tasks_yaml.task_tB.agent).toBeNull();
    expect(config.tasks_yaml.task_tC.agent).toBeNull();
  });
});

describe('buildCrewConfigFromGenerated — task defaults', () => {
  it('uses default output_file and empty context when not provided, non-array context', () => {
    const config = buildCrewConfigFromGenerated(
      [],
      [
        { id: 'tD', context: 'not-an-array' },
        { id: 'tE' },
      ],
    );

    expect(config.tasks_yaml.task_tD.context).toEqual([]);
    expect(config.tasks_yaml.task_tD.output_file).toBe('output/tD.md');
    expect(config.tasks_yaml.task_tE.output_file).toBe('output/tE.md');
    expect(config.tasks_yaml.task_tE.id).toBe('tE');
  });

  it('does not add task tool_configs when no matching tools, and handles missing toolConfigs', () => {
    const config = buildCrewConfigFromGenerated(
      [],
      [{ id: 'tF', tools: ['Unmatched'] }],
      { toolConfigs: { Other: { a: 1 } } },
    );
    expect(config.tasks_yaml.task_tF).not.toHaveProperty('tool_configs');

    const config2 = buildCrewConfigFromGenerated([], [{ id: 'tG', tools: ['Any'] }]);
    expect(config2.tasks_yaml.task_tG).not.toHaveProperty('tool_configs');
  });

  it('task with missing id uses empty string id and default output file', () => {
    const config = buildCrewConfigFromGenerated([], [{ description: 'no id' }]);
    expect(config.tasks_yaml).toHaveProperty('task_');
    expect(config.tasks_yaml.task_.id).toBe('');
    expect(config.tasks_yaml.task_.output_file).toBe('output/.md');
  });
});

describe('buildCrewConfigFromGenerated — model and inputs', () => {
  it('passes model and inputs through, with crew execution defaults', () => {
    const config = buildCrewConfigFromGenerated([], [], {
      model: 'model-z',
      inputs: { topic: 'AI' },
    });
    expect(config.model).toBe('model-z');
    expect(config.inputs).toEqual({ topic: 'AI' });
    expect(config).not.toHaveProperty('planning');
    expect(config.reasoning).toBe(false);
    expect(config.execution_type).toBe('crew');
    expect(config.schema_detection_enabled).toBe(true);

    const noInputs = buildCrewConfigFromGenerated([], []);
    expect(noInputs.inputs).toEqual({});
  });
});

describe('buildCrewConfigFromGenerated — memory', () => {
  it('sets memory_workspace_scope from workspaceMemory and leaves agent memory alone when memory is enabled', () => {
    const agents = [{ id: 'a1', role: 'R', goal: 'G', backstory: 'B', tools: [] }];
    const ws = buildCrewConfigFromGenerated(agents, [], {
      model: 'm', toolNameMap: {}, sessionId: 's1', workspaceMemory: true, memoryEnabled: true,
    });
    expect(ws.memory_workspace_scope).toBe(true);
    expect(ws.agents_yaml.agent_a1).not.toHaveProperty('memory');

    const session = buildCrewConfigFromGenerated(agents, [], {
      model: 'm', toolNameMap: {}, sessionId: 's1', workspaceMemory: false, memoryEnabled: true,
    });
    expect(session.memory_workspace_scope).toBe(false);
    expect(session.agents_yaml.agent_a1).not.toHaveProperty('memory');
  });

  it('forces every agent to memory:false when memoryEnabled is false ("No memory")', () => {
    const agents = [
      { id: 'a1', role: 'R1', goal: 'G1', backstory: 'B1', tools: [] },
      { id: 'a2', role: 'R2', goal: 'G2', backstory: 'B2', tools: [], memory: true },
    ];
    const config = buildCrewConfigFromGenerated(agents, [], {
      model: 'm', toolNameMap: {}, sessionId: 's1', workspaceMemory: true, memoryEnabled: false,
    });
    expect(config.agents_yaml.agent_a1.memory).toBe(false);
    expect(config.agents_yaml.agent_a2.memory).toBe(false);
  });
});

describe('buildCrewConfigFromGenerated — run options', () => {
  it('passes reasoning, chat mode and the session id through', () => {
    const config = buildCrewConfigFromGenerated([], [], {
      reasoning: true,
      chatModeType: 'chat',
      sessionId: 'session-9',
    });
    expect(config.reasoning).toBe(true);
    expect(config.chat_mode_type).toBe('chat');
    expect(config.session_id).toBe('session-9');
    expect(config.memory_workspace_scope).toBe(true);
  });

  it('drops a null session id and leaves chat mode unset by default', () => {
    const config = buildCrewConfigFromGenerated([], [], { sessionId: null });
    expect(config.session_id).toBeUndefined();
    expect(config.chat_mode_type).toBeUndefined();
  });
});

describe('buildCrewConfigFromGenerated — agent lookup', () => {
  // Regression: the agent id → key lookup was a plain object, so a task naming
  // an inherited Object property ("constructor", "toString") as its agent got
  // that property — a function — as its agent instead of null.
  it('gives a task naming an inherited Object property as its agent no agent', () => {
    const config = buildCrewConfigFromGenerated(
      [{ id: 'a1' }],
      [{ id: 't1', agent_id: 'constructor' }, { id: 't2', agent: 'toString' }],
    );
    expect(config.tasks_yaml.task_t1.agent).toBeNull();
    expect(config.tasks_yaml.task_t2.agent).toBeNull();
  });

  it('still resolves an agent whose id is "__proto__"', () => {
    const config = buildCrewConfigFromGenerated(
      [{ id: '__proto__' }],
      [{ id: 't1', agent_id: '__proto__' }],
    );
    expect(config.tasks_yaml.task_t1.agent).toBe('agent___proto__');
  });
});

describe('buildCrewConfigFromGenerated — guardrails', () => {
  it('carries the generator-written llm_guardrail onto the task, and adds none otherwise', () => {
    const guardrail = { instructions: 'matches expected_output' };
    const config = buildCrewConfigFromGenerated([], [
      { id: 't1', llm_guardrail: guardrail },
      { id: 't2' },
    ]);
    expect(config.tasks_yaml.task_t1.llm_guardrail).toBe(guardrail);
    expect(config.tasks_yaml.task_t2).not.toHaveProperty('llm_guardrail');
  });
});

describe('buildCrewConfigFromGenerated — Agent Bricks tool already listed', () => {
  it('does not list the tool twice when the generator already equipped it', () => {
    const config = buildCrewConfigFromGenerated(
      [{ id: 'a1', tools: ['71'] }],
      [],
      { agentBricksEndpoints: ['ep'] },
    );
    expect(config.agents_yaml.agent_a1.tools).toEqual(['71']);
  });
});
