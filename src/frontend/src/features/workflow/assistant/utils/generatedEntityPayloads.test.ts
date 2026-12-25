import type { Edge, Node } from 'reactflow';
import { describe, expect, it } from 'vitest';
import {
  buildAgentPayload,
  buildTaskPayload,
  normalizeTaskTools,
  pickAssignedAgentId,
  saveErrorDetail,
} from './generatedEntityPayloads';

const position = { x: 0, y: 0 };
const base = { name: 'A', role: 'r', goal: 'g', backstory: 'b' };

describe('buildAgentPayload', () => {
  it('fills every default when the generator sent no advanced config', () => {
    expect(buildAgentPayload(base, 'model-x')).toEqual({
      ...base,
      llm: 'model-x',
      tools: [],
      max_iter: 25,
      max_rpm: 10,
      max_execution_time: undefined,
      max_retry_limit: 2,
      verbose: false,
      allow_delegation: false,
      cache: true,
      allow_code_execution: false,
      code_execution_mode: 'safe',
      use_system_prompt: true,
      respect_context_window: true,
      memory: true,
      system_template: undefined,
      prompt_template: undefined,
      response_template: undefined,
      function_calling_llm: undefined,
      embedder_config: undefined,
      knowledge_sources: [],
    });
  });

  it('keeps an explicit false for the switches that default on, but not a zero limit', () => {
    const payload = buildAgentPayload(
      { ...base, advanced_config: { llm: 'own', cache: false, memory: false, max_rpm: 0, max_iter: 3 } },
      'model-x',
    );
    expect(payload).toEqual(expect.objectContaining({ llm: 'own', cache: false, memory: false, max_rpm: 10, max_iter: 3 }));
  });

  it('defaults the embedder provider and model, the generated config winning', () => {
    expect(buildAgentPayload({ ...base, advanced_config: { embedder_config: { provider: 'openai' } } }, 'm').embedder_config)
      .toEqual({ provider: 'openai', config: { model: 'databricks-gte-large-en' } });
    expect(buildAgentPayload({ ...base, advanced_config: { embedder_config: { config: { model: 'm1', dims: 3 } } } }, 'm').embedder_config)
      .toEqual({ provider: 'databricks', config: { model: 'm1', dims: 3 } });
  });
});

describe('normalizeTaskTools', () => {
  it('takes names from strings and { name } objects and drops the rest', () => {
    const tools = ['a', { name: 'b' }, { nope: 1 }, '', null] as unknown as string[];
    expect(normalizeTaskTools(tools)).toEqual(['a', 'b']);
    expect(normalizeTaskTools(undefined)).toEqual([]);
  });
});

describe('buildTaskPayload', () => {
  it('assigns the agent and leaves the guardrail out of the config', () => {
    const payload = buildTaskPayload(
      { name: 'T', description: 'd', expected_output: 'o', advanced_config: { output_json: { a: 1 }, markdown: 'yes', human_input: 1 } },
      'agent-7',
    );
    expect(payload).toEqual(expect.objectContaining({ agent_id: 'agent-7', markdown: true, async_execution: false, context: [] }));
    expect(payload.config).toEqual(expect.objectContaining({ output_json: '{"a":1}', human_input: true, markdown: true, timeout: null }));
    expect(payload.config).not.toHaveProperty('llm_guardrail');
  });

  it('keeps a string output_json as it is, and none as null', () => {
    const withString = buildTaskPayload({ name: 'T', description: 'd', expected_output: 'o', advanced_config: { output_json: '{"x":1}' } }, '');
    expect(withString.config.output_json).toBe('{"x":1}');
    expect(buildTaskPayload({ name: 'T', description: 'd', expected_output: 'o' }, '').config.output_json).toBeNull();
  });
});

describe('pickAssignedAgentId', () => {
  const agent = (id: string, agentId?: string): Node => ({ id, type: 'agentNode', position, data: { agentId } });
  const task: Node = { id: 'task-1', type: 'taskNode', position, data: {} };
  const toTask: Edge = { id: 'e', source: 'agent-1', target: 'task-1' };

  it('prefers the first agent that has no task yet', () => {
    expect(pickAssignedAgentId([agent('agent-1', 'a1'), agent('agent-2', 'a2'), task], [toTask])).toBe('a2');
  });

  it('falls back to the first agent when every agent has a task', () => {
    expect(pickAssignedAgentId([agent('agent-1', 'a1'), task], [toTask])).toBe('a1');
  });

  it('is empty without an agent, or when the agent has no saved id', () => {
    expect(pickAssignedAgentId([task], [])).toBe('');
    expect(pickAssignedAgentId([agent('agent-1')], [])).toBe('');
  });
});

describe('saveErrorDetail', () => {
  it.each([
    ['an Error', new Error('boom'), ': boom'],
    ['an API detail', { response: { data: { detail: 'bad', message: 'm' } } }, ': bad'],
    ['an API message', { response: { data: { message: 'msg' } } }, ': msg'],
    ['an object without either', {}, ''],
    ['a string', 'plain', ''],
    ['null', null, ''],
  ])('reads %s', (_label, error, expected) => {
    expect(saveErrorDetail(error)).toBe(expected);
  });
});
