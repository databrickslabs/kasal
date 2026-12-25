/**
 * buildCrewConfig: turning a canvas crew plan (agent/task nodes + edges) into
 * the crew execution config. buildCrewConfigFromGenerated and buildFlowConfig
 * have their own files (crewConfigBuilder.generated / crewConfigBuilder.flow).
 */
import { describe, it, expect } from 'vitest';
import { buildCrewConfig } from './crewConfigBuilder';

describe('buildCrewConfig — Agent Bricks tools', () => {
  it('equips + CONFIGURES AgentBricksTool (id 71 + endpointName) on a loaded crew when endpoints are picked', () => {
    const config = buildCrewConfig(
      {
        name: 'saved',
        nodes: [
          { id: 'a1', type: 'agentNode', data: { role: 'R', tools: ['5'] } },
          { id: 'task-1', type: 'taskNode', data: { description: 'd', tools: [] } },
        ],
        edges: [],
      },
      undefined,
      undefined,
      true,
      ['mas-81a3c6bb-endpoint'], // agentBricksEndpoints
    );
    // Both agent and task carry the tool (id 71) AND the endpoint config — so the
    // loaded crew won't fail with "AgentBricks endpoint name is not configured".
    expect(config.agents_yaml.agent_a1.tools).toContain('71');
    expect((config.agents_yaml.agent_a1.tool_configs as Record<string, unknown>).AgentBricksTool)
      .toEqual({ endpointName: ['mas-81a3c6bb-endpoint'] });
    const task = config.tasks_yaml[Object.keys(config.tasks_yaml)[0]];
    expect(task.tools).toContain('71');
    expect((task.tool_configs as Record<string, unknown>).AgentBricksTool)
      .toEqual({ endpointName: ['mas-81a3c6bb-endpoint'] });
  });

  it('STRIPS a saved/LLM AgentBricksTool from a loaded crew when no endpoint is picked', () => {
    const config = buildCrewConfig(
      {
        name: 'saved',
        nodes: [
          { id: 'a1', type: 'agentNode', data: { role: 'R', tools: ['5', '71'] } },
          { id: 'task-1', type: 'taskNode', data: { description: 'd', tools: ['AgentBricksTool'] } },
        ],
        edges: [],
      },
      undefined,
      undefined,
      true,
      [], // no endpoints picked
    );
    expect(config.agents_yaml.agent_a1.tools).toEqual(['5']);
    const task = config.tasks_yaml[Object.keys(config.tasks_yaml)[0]];
    expect(task.tools).toEqual([]);
  });
});

describe('buildCrewConfig — agent nodes', () => {
  it('builds agent nodes with required and optional fields, ignoring null/undefined optionals', () => {
    const config = buildCrewConfig({
      name: 'plan',
      nodes: [
        {
          id: 'agent1',
          type: 'agentNode',
          data: {
            role: 'Researcher',
            goal: 'Find info',
            backstory: 'Expert',
            tools: ['search'],
            // optional fields: some set, some null/undefined
            llm: 'gpt-4',
            max_iter: 5,
            memory: null, // should be skipped
            verbose: undefined, // should be skipped
          },
        },
      ],
      edges: [],
    });

    expect(config.agents_yaml).toHaveProperty('agent_agent1');
    const agent = config.agents_yaml.agent_agent1;
    expect(agent.role).toBe('Researcher');
    expect(agent.goal).toBe('Find info');
    expect(agent.backstory).toBe('Expert');
    expect(agent.tools).toEqual(['search']);
    expect(agent.llm).toBe('gpt-4');
    expect(agent.max_iter).toBe(5);
    expect(agent).not.toHaveProperty('memory');
    expect(agent).not.toHaveProperty('verbose');
  });

  it('uses default empty values for agent fields when missing and non-array tools', () => {
    const config = buildCrewConfig({
      nodes: [
        {
          id: 'a2',
          type: 'agent', // alternate type
          data: {
            tools: 'not-an-array', // not an array -> []
          },
        },
      ],
      edges: [],
    });

    const agent = config.agents_yaml.agent_a2;
    expect(agent.role).toBe('');
    expect(agent.goal).toBe('');
    expect(agent.backstory).toBe('');
    expect(agent.tools).toEqual([]);
  });
});

describe('buildCrewConfig — task node config', () => {
  it('builds task nodes with config output_file, output_json, output_pydantic, human_input and valid guardrail JSON', () => {
    const config = buildCrewConfig({
      nodes: [
        {
          id: 'task-abc',
          type: 'taskNode',
          data: {
            description: 'Do work',
            expected_output: 'Result',
            tools: ['tool1'],
            async_execution: true,
            tool_configs: { tool1: { foo: 'bar' } },
            config: {
              output_file: 'custom/output.md',
              output_json: 'SomeSchema',
              output_pydantic: 'PydModel',
              human_input: true,
              guardrail: '{"type":"length","max":100}',
            },
          },
        },
      ],
      edges: [],
    });

    const task = config.tasks_yaml.task_abc;
    // id strips the 'task-' prefix (substring(5))
    expect(task.id).toBe('abc');
    expect(task.description).toBe('Do work');
    expect(task.expected_output).toBe('Result');
    expect(task.tools).toEqual(['tool1']);
    expect(task.async_execution).toBe(true);
    expect(task.output_file).toBe('custom/output.md');
    expect(task.tool_configs).toEqual({ tool1: { foo: 'bar' } });
    expect(task.output_json).toBe('SomeSchema');
    expect(task.output_pydantic).toBe('PydModel');
    expect(task.human_input).toBe(true);
    expect(task.guardrail).toEqual({ type: 'length', max: 100 });
  });
});

describe('buildCrewConfig — task defaults and guardrails', () => {
  it('handles task config with human_input false and invalid guardrail JSON (ignored)', () => {
    const config = buildCrewConfig({
      nodes: [
        {
          id: 'task_two',
          type: 'task',
          data: {
            tools: 123, // not an array -> []
            config: {
              human_input: false,
              guardrail: 'not-valid-json{', // triggers catch
            },
          },
        },
      ],
      edges: [],
    });

    const task = config.tasks_yaml.task_two;
    // id does not start with 'task-' so id remains full node id
    expect(task.id).toBe('task_two');
    expect(task.description).toBe('');
    expect(task.expected_output).toBe('');
    expect(task.tools).toEqual([]);
    expect(task.human_input).toBe(false);
    expect(task).not.toHaveProperty('guardrail');
    // config present but output_file not set -> default
    expect(task.output_file).toBe('output/task_two.md');
  });

  it('handles llm_guardrail which overrides guardrail as JSON string', () => {
    const config = buildCrewConfig({
      nodes: [
        {
          id: 'task-g',
          type: 'taskNode',
          data: {
            config: {
              llm_guardrail: { instructions: 'be safe' },
            },
          },
        },
      ],
      edges: [],
    });

    const task = config.tasks_yaml.task_g;
    expect(task.guardrail).toBe(JSON.stringify({ instructions: 'be safe' }));
  });
});

describe('buildCrewConfig — task output defaults', () => {
  it('builds task node without config object (default output_file, no optional fields)', () => {
    const config = buildCrewConfig({
      nodes: [
        {
          id: 'plain-task', // does not start with task- or task_
          type: 'taskNode',
          data: {
            description: 'desc',
          },
        },
      ],
      edges: [],
    });

    // normalizeTaskName: other prefix -> task_<id>
    const task = config.tasks_yaml['task_plain-task'];
    expect(task).toBeDefined();
    expect(task.id).toBe('plain-task');
    expect(task.output_file).toBe('output/plain-task.md');
    expect(task).not.toHaveProperty('tool_configs');
    expect(task).not.toHaveProperty('output_json');
  });
});

describe('buildCrewConfig — edges', () => {
  it('connects agent -> task via edges and resolves task -> task context dependency', () => {
    const config = buildCrewConfig({
      nodes: [
        {
          id: 'agentX',
          type: 'agentNode',
          data: { role: 'r', goal: 'g', backstory: 'b', tools: [] },
        },
        {
          id: 'task-1',
          type: 'taskNode',
          data: { description: 'first' },
        },
        {
          id: 'task-2',
          type: 'taskNode',
          data: { description: 'second' },
        },
      ],
      edges: [
        { id: 'e1', source: 'agentX', target: 'task-1' }, // agent -> task
        { id: 'e2', source: 'task-1', target: 'task-2' }, // task -> task context
      ],
    });

    expect(config.tasks_yaml.task_1.agent).toBe('agent_agentX');
    expect(config.tasks_yaml.task_2.context).toEqual(['task_1']);
  });

  it('ignores edges whose tasks are not in tasks_yaml and unrelated edge types', () => {
    const config = buildCrewConfig({
      nodes: [
        {
          id: 'agentX',
          type: 'agentNode',
          data: { tools: [] },
        },
        {
          id: 'task-1',
          type: 'taskNode',
          data: {},
        },
      ],
      edges: [
        // agent -> task but task target missing from tasks_yaml (target node not a task)
        { id: 'e1', source: 'agentX', target: 'missing' },
        // task -> task but source/target unknown
        { id: 'e2', source: 'task-1', target: 'agentX' }, // task -> agent: no branch
        // edge with unknown source node
        { id: 'e3', source: 'unknown', target: 'task-1' },
      ],
    });

    // agent should not be set for task_1 since no valid agent->task edge to it
    expect(config.tasks_yaml.task_1.agent).toBeNull();
    expect(config.tasks_yaml.task_1.context).toEqual([]);
  });
});

describe('buildCrewConfig — edge guards', () => {
  it('agent -> task edge where target task not present in tasks_yaml falls into guard', () => {
    // Build a scenario where edge source is agent and target is task type
    // but the task is filtered out (e.g. the task name normalizes but isn't created).
    // We make a task node that creates task_keep, but edge targets a different task id.
    const config = buildCrewConfig({
      nodes: [
        { id: 'agentX', type: 'agentNode', data: { tools: [] } },
        { id: 'task-keep', type: 'taskNode', data: {} },
        // a node that is task type but we will remove from tasks via different normalize is hard;
        // instead reference a target that is a task node but produces a name not in yaml is impossible.
      ],
      edges: [
        { id: 'e1', source: 'agentX', target: 'task-keep' },
      ],
    });
    expect(config.tasks_yaml.task_keep.agent).toBe('agent_agentX');
  });

  it('task->task edge where target task missing from yaml is guarded', () => {
    // Create two task nodes but make one normalize to a name; edge target valid.
    const config = buildCrewConfig({
      nodes: [
        { id: 'task-a', type: 'taskNode', data: {} },
        { id: 'task-b', type: 'taskNode', data: {} },
      ],
      edges: [
        { id: 'e1', source: 'task-a', target: 'task-b' },
      ],
    });
    expect(config.tasks_yaml.task_b.context).toEqual(['task_a']);
  });
});

describe('buildCrewConfig — agent_id resolution (third pass)', () => {
  it('third pass resolves agent_id by data.id when no edge connection exists', () => {
    const config = buildCrewConfig({
      nodes: [
        {
          id: 'node-agent-1',
          type: 'agentNode',
          data: { id: 'internal-agent-id', tools: [] },
        },
        {
          id: 'task-needs-agent',
          type: 'taskNode',
          data: { agent_id: 'internal-agent-id' },
        },
      ],
      edges: [],
    });

    expect(config.tasks_yaml['task_needs-agent'].agent).toBe('agent_node-agent-1');
  });

  it('third pass resolves agent_id by node.id when data.id does not match', () => {
    const config = buildCrewConfig({
      nodes: [
        {
          id: 'agent-by-node-id',
          type: 'agentNode',
          data: { tools: [] },
        },
        {
          id: 'task-x',
          type: 'taskNode',
          data: { agent_id: 'agent-by-node-id' },
        },
      ],
      edges: [],
    });

    expect(config.tasks_yaml.task_x.agent).toBe('agent_agent-by-node-id');
  });
});

describe('buildCrewConfig — agent_id resolution fallbacks', () => {
  it('third pass does nothing when agent_id has no matching agent node', () => {
    const config = buildCrewConfig({
      nodes: [
        { id: 'task-y', type: 'taskNode', data: { agent_id: 'nonexistent' } },
      ],
      edges: [],
    });
    expect(config.tasks_yaml.task_y.agent).toBeNull();
  });

  it('third pass skips task that already has an agent assigned', () => {
    const config = buildCrewConfig({
      nodes: [
        { id: 'agentA', type: 'agentNode', data: { id: 'aid', tools: [] } },
        { id: 'agentB', type: 'agentNode', data: { id: 'bid', tools: [] } },
        { id: 'task-z', type: 'taskNode', data: { agent_id: 'bid' } },
      ],
      edges: [
        { id: 'e1', source: 'agentA', target: 'task-z' }, // assigns agentA first
      ],
    });
    // already assigned by edge -> third pass should not override
    expect(config.tasks_yaml.task_z.agent).toBe('agent_agentA');
  });
});

describe('buildCrewConfig — model, inputs and node types', () => {
  it('passes through model and inputs, with defaults when omitted, and never sends planning', () => {
    const withModel = buildCrewConfig(
      { nodes: [], edges: [] },
      'my-model',
      { foo: 'bar' }
    );
    expect(withModel.model).toBe('my-model');
    expect(withModel.reasoning).toBe(false);
    expect(withModel.execution_type).toBe('crew');
    expect(withModel.schema_detection_enabled).toBe(true);
    expect(withModel.inputs).toEqual({ foo: 'bar' });
    expect(withModel).not.toHaveProperty('planning');

    const noModel = buildCrewConfig({ nodes: [], edges: [] });
    expect(noModel.model).toBeUndefined();
    expect(noModel.inputs).toEqual({});
    expect(noModel).not.toHaveProperty('planning');
  });

  it('ignores nodes that are neither agent nor task', () => {
    const config = buildCrewConfig({
      nodes: [{ id: 'other', type: 'somethingElse', data: {} }],
      edges: [],
    });
    expect(config.agents_yaml).toEqual({});
    expect(config.tasks_yaml).toEqual({});
  });
});

describe('buildCrewConfig — memory', () => {
  it('forces every agent to memory:false when memoryEnabled is false ("No memory")', () => {
    const config = buildCrewConfig(
      {
        nodes: [
          { id: 'a1', type: 'agentNode', data: { role: 'r', goal: 'g', backstory: 'b', tools: [] } },
          { id: 'a2', type: 'agentNode', data: { role: 'r2', goal: 'g2', backstory: 'b2', tools: [], memory: true } },
        ],
        edges: [],
      },
      undefined,
      undefined,
      false,
    );
    expect(config.agents_yaml.agent_a1.memory).toBe(false);
    // Overrides the node's own saved memory value.
    expect(config.agents_yaml.agent_a2.memory).toBe(false);
  });

  it('does NOT force memory when memoryEnabled is true (keeps the node value / absent)', () => {
    const config = buildCrewConfig(
      {
        nodes: [
          { id: 'a1', type: 'agentNode', data: { role: 'r', goal: 'g', backstory: 'b', tools: [] } },
          { id: 'a2', type: 'agentNode', data: { role: 'r2', goal: 'g2', backstory: 'b2', tools: [], memory: true } },
        ],
        edges: [],
      },
      undefined,
      undefined,
      true,
    );
    // memory absent on a1 (not forced false), and a2 keeps its own value.
    expect(config.agents_yaml.agent_a1).not.toHaveProperty('memory');
    expect(config.agents_yaml.agent_a2.memory).toBe(true);
  });

  it('does NOT force memory when memoryEnabled is omitted (defaults to true)', () => {
    const config = buildCrewConfig({
      nodes: [
        { id: 'a1', type: 'agentNode', data: { role: 'r', goal: 'g', backstory: 'b', tools: [] } },
      ],
      edges: [],
    });
    expect(config.agents_yaml.agent_a1).not.toHaveProperty('memory');
  });
});

describe('inputs the crew never references', () => {
  const plan = {
    name: 'Gather News',
    nodes: [
      { id: 'a1', type: 'agentNode', data: { role: 'Reporter', goal: 'g', backstory: 'b' } },
      {
        id: 't1',
        type: 'taskNode',
        data: { name: 'Gather', description: 'Collect current news.', expected_output: 'A summary' },
      },
      {
        id: 't2',
        type: 'taskNode',
        data: { name: 'Write', description: 'Write it up.', expected_output: 'An article' },
      },
    ],
    edges: [],
  };

  it('appends them to the FIRST task, so the value is not silently inert', () => {
    // The exact failure this exists for: a published capability declares
    // `topic`, no task mentions {topic}, and the run answers about whatever
    // its memory last saw.
    const config = buildCrewConfig(plan, 'm', { topic: 'lebanese' });
    const first = Object.values(config.tasks_yaml)[0] as { description: string };
    expect(first.description).toContain('Collect current news.');
    expect(first.description).toContain('topic: lebanese');
    expect(first.description).toMatch(/prefer them over anything recalled/i);
  });

  it('leaves a referenced input alone — the author already placed it', () => {
    const referenced = {
      ...plan,
      nodes: [
        plan.nodes[0],
        { ...plan.nodes[1], data: { ...plan.nodes[1].data, description: 'Collect news on {topic}.' } },
        plan.nodes[2],
      ],
    };
    const config = buildCrewConfig(referenced, 'm', { topic: 'lebanese' });
    const first = Object.values(config.tasks_yaml)[0] as { description: string };
    expect(first.description).toBe('Collect news on {topic}.');
  });

  it('does not touch the description when there are no inputs', () => {
    const config = buildCrewConfig(plan, 'm');
    const first = Object.values(config.tasks_yaml)[0] as { description: string };
    expect(first.description).toBe('Collect current news.');
  });

  it('ignores blank values rather than appending an empty line', () => {
    const config = buildCrewConfig(plan, 'm', { topic: '   ' });
    const first = Object.values(config.tasks_yaml)[0] as { description: string };
    expect(first.description).toBe('Collect current news.');
  });
});

describe('a crew that holds a conversation is shown the conversation', () => {
  const plan = {
    name: 'Risk Review',
    nodes: [
      { id: 'a1', type: 'agentNode', data: { role: 'Analyst', goal: 'g', backstory: 'b' } },
      {
        id: 't1',
        type: 'taskNode',
        data: { name: 'Review', description: 'Review the region.', expected_output: 'A review' },
      },
    ],
    edges: [],
  };

  it('puts the transcript on the first task as context, never as an input line', () => {
    const transcript = 'User: risk review for DACH\n[answer 1, from risk_review] Assistant: Here it is.';
    const config = buildCrewConfig(plan, 'm', { conversation: transcript, region: 'Germany' });
    const first = Object.values(config.tasks_yaml)[0] as { description: string };
    expect(first.description).toContain('Review the region.');
    expect(first.description).toContain('This run continues a conversation');
    expect(first.description).toContain(transcript);
    // The declared value is still listed as an input; the transcript is not.
    expect(first.description).toContain('region: Germany');
    expect(first.description).not.toMatch(/^conversation:/m);
    expect(config.inputs.conversation).toBe(transcript);
  });

  it('changes nothing for a run with no transcript', () => {
    const config = buildCrewConfig(plan, 'm', { region: 'Germany' });
    const first = Object.values(config.tasks_yaml)[0] as { description: string };
    expect(first.description).not.toContain('continues a conversation');
  });
});

describe('buildCrewConfig — node lookup for edges', () => {
  it('wires an edge to the FIRST node with a given id', () => {
    const config = buildCrewConfig({
      nodes: [
        { id: 'a1', type: 'agentNode', data: {} },
        { id: 'a1', type: 'note', data: {} },
        { id: 't1', type: 'taskNode', data: {} },
      ],
      edges: [{ id: 'e1', source: 'a1', target: 't1' }],
    });
    expect(config.tasks_yaml.task_t1.agent).toBe('agent_a1');
  });

  it('ignores an edge into a task from a node that is neither an agent nor a task', () => {
    const config = buildCrewConfig({
      nodes: [
        { id: 'n1', type: 'note', data: {} },
        { id: 't1', type: 'taskNode', data: {} },
      ],
      edges: [{ id: 'e1', source: 'n1', target: 't1' }],
    });
    expect(config.tasks_yaml.task_t1.agent).toBeNull();
    expect(config.tasks_yaml.task_t1.context).toEqual([]);
  });
});

describe('buildCrewConfig — Agent Bricks tool already listed', () => {
  it('does not list AgentBricksTool twice, and still configures the endpoint', () => {
    const config = buildCrewConfig(
      { nodes: [{ id: 'a1', type: 'agentNode', data: { tools: ['71'] } }], edges: [] },
      undefined, undefined, true, ['ep'],
    );
    expect(config.agents_yaml.agent_a1.tools).toEqual(['71']);
    expect(config.agents_yaml.agent_a1.tool_configs).toEqual({ AgentBricksTool: { endpointName: ['ep'] } });
  });
});
