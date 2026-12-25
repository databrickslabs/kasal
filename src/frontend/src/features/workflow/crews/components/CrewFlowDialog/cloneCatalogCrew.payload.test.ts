/**
 * The rows "Open as copy" creates. The defaults differ on purpose: `||` treats
 * an empty or zero value as unset, `??` keeps an explicit false, so a copied
 * agent with memory switched off stays off while max_iter 0 becomes 25.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { Edge, Node } from 'reactflow';
import { cloneCatalogCrew } from './cloneCatalogCrew';
import { AgentService } from '../../../../../api/workflow/AgentService';
import { TaskService } from '../../../../../api/workflow/TaskService';
import { getDefaultModel } from '../../../../../config/defaultModel';
import type { CrewResponse } from '../../../../../types/workflow/crew';

vi.mock('../../../../../api/workflow/AgentService', () => ({ AgentService: { createAgent: vi.fn() } }));
vi.mock('../../../../../api/workflow/TaskService', () => ({ TaskService: { createTask: vi.fn() } }));

const position = { x: 0, y: 0 };
const crewOf = (nodes: unknown[], edges: Edge[] = []) => ({ nodes, edges }) as unknown as CrewResponse;
const agentPayload = () => vi.mocked(AgentService.createAgent).mock.calls[0][0];
const taskPayload = () => vi.mocked(TaskService.createTask).mock.calls[0][0];

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(AgentService.createAgent).mockResolvedValue({ id: 'new-a' } as never);
  vi.mocked(TaskService.createTask).mockResolvedValue({ id: 'new-t' } as never);
});

describe('agent copy', () => {
  it('fills an empty agent node with the AgentForm defaults', async () => {
    await cloneCatalogCrew(crewOf([{ id: 'a', type: 'agentNode', position, data: { label: 'Writer' } }]));

    expect(agentPayload()).toEqual({
      name: 'Writer', role: '', goal: '', backstory: '', llm: getDefaultModel(), tools: [],
      function_calling_llm: undefined, max_iter: 25, max_rpm: undefined, max_execution_time: 300,
      memory: true, verbose: false, allow_delegation: false, cache: true,
      system_template: undefined, prompt_template: undefined, response_template: undefined,
      allow_code_execution: false, code_execution_mode: 'safe', max_retry_limit: 3,
      use_system_prompt: true, respect_context_window: true, embedder_config: undefined, knowledge_sources: [],
    });
  });

  it('keeps an explicit false on the ?? switches and resets a zero limit', async () => {
    const data = { name: 'Writer', memory: false, cache: false, use_system_prompt: false, respect_context_window: false, max_iter: 0 };
    await cloneCatalogCrew(crewOf([{ id: 'a', type: 'agentNode', position, data }]));

    expect(agentPayload()).toMatchObject({ memory: false, cache: false, use_system_prompt: false, respect_context_window: false, max_iter: 25 });
  });

  it('names the agent in the error when the create returns no row', async () => {
    vi.mocked(AgentService.createAgent).mockResolvedValue(null);

    await expect(cloneCatalogCrew(crewOf([{ id: 'a', type: 'agentNode', position, data: { name: 'Writer' } }])))
      .rejects.toThrow('Failed to create agent: Failed to create agent: Writer');
  });
});

describe('task copy', () => {
  it('fills an empty task node with the TaskForm defaults and no agent', async () => {
    await cloneCatalogCrew(crewOf([{ id: 't', type: 'taskNode', position, data: {} }]));

    expect(taskPayload()).toEqual({
      name: '', description: '', expected_output: '', tools: [], agent_id: null, async_execution: false, context: [],
      config: {
        cache_response: false, cache_ttl: 3600, retry_on_fail: false, max_retries: 3, timeout: null, priority: 1,
        error_handling: 'default', output_file: null, output_json: null, output_pydantic: null, callback: null,
        human_input: false, condition: undefined, guardrail: null, llm_guardrail: null, markdown: false,
      },
    });
  });

  it('reads the guardrail from the task row only when the node config never set one', async () => {
    const fallback = { description: 'check it' };
    await cloneCatalogCrew(crewOf([
      { id: 't1', type: 'taskNode', position, data: { config: {}, task: { config: { llm_guardrail: fallback } } } },
      { id: 't2', type: 'taskNode', position, data: { config: { llm_guardrail: null }, task: { config: { llm_guardrail: fallback } } } },
    ]));

    const calls = vi.mocked(TaskService.createTask).mock.calls;
    expect(calls[0][0].config?.llm_guardrail).toEqual(fallback);
    expect(calls[1][0].config?.llm_guardrail).toBeNull();
  });

  it('accepts markdown as a string and keeps the one supported condition', async () => {
    await cloneCatalogCrew(crewOf([
      { id: 't', type: 'taskNode', position, data: { markdown: 'true', config: { condition: 'is_data_missing', timeout: '30' } } },
    ]));

    expect(taskPayload().config).toMatchObject({ markdown: true, condition: 'is_data_missing', timeout: 30 });
  });

  it('binds the task to the last connected agent copy', async () => {
    vi.mocked(AgentService.createAgent)
      .mockResolvedValueOnce({ id: 'new-a1' } as never)
      .mockResolvedValueOnce({ id: 'new-a2' } as never);
    const nodes = [
      { id: 'a1', type: 'agentNode', position, data: { name: 'One' } },
      { id: 'a2', type: 'agentNode', position, data: { name: 'Two' } },
      { id: 't', type: 'taskNode', position, data: {} },
    ];
    const edges = [{ id: 'e1', source: 'a1', target: 't' }, { id: 'e2', source: 'a2', target: 't' }] as Edge[];

    await cloneCatalogCrew(crewOf(nodes as Node[], edges));

    expect(taskPayload().agent_id).toBe('new-a2');
  });
});
