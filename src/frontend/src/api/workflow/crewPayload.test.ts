import { describe, expect, it, vi, beforeEach } from 'vitest';
import type { Node } from 'reactflow';
import {
  buildCrewPayload,
  cleanCrewEdges,
  cleanCrewNode,
  collectCrewTasks,
  convertBooleansToStrings,
  crewExecutionFields,
  extractEntityIds,
  toSavedCrew,
} from './crewPayload';

const node = (id: string, type: string, data?: Record<string, unknown>): Node =>
  ({ id, type, position: { x: 1, y: 2 }, data }) as Node;

let logSpy: ReturnType<typeof vi.spyOn>;
beforeEach(() => {
  logSpy = vi.spyOn(console, 'log').mockImplementation(() => undefined);
  vi.spyOn(console, 'warn').mockImplementation(() => undefined);
});

describe('convertBooleansToStrings', () => {
  it('stringifies booleans at every depth, in objects and arrays', () => {
    expect(convertBooleansToStrings({ a: true, b: { c: [false, { d: true }] }, n: 1, s: 'x', z: null }))
      .toEqual({ a: 'true', b: { c: ['false', { d: 'true' }] }, n: 1, s: 'x', z: null });
    expect(convertBooleansToStrings(true)).toBe('true');
    expect(convertBooleansToStrings(null)).toBeNull();
  });

  it('keeps tool_configs untouched and stringifies the id fields', () => {
    const tool_configs = { Genie: { enabled: true } };
    const out = convertBooleansToStrings({ tool_configs, taskId: 42, agentId: 'a' }) as Record<string, unknown>;
    expect(out.tool_configs).toBe(tool_configs);
    expect(out).toMatchObject({ taskId: '42', agentId: 'a' });
  });

  it('converts object knowledge sources and leaves the other entries as they are', () => {
    const out = convertBooleansToStrings({ knowledge_sources: [{ fileInfo: { exists: true } }, true, 'path'] });
    expect(out).toEqual({ knowledge_sources: [{ fileInfo: { exists: 'true' } }, true, 'path'] });
  });

  // Regression: String(undefined) used to store the id as the text "undefined",
  // which the next save read back as a real agent/task id.
  it('leaves an unset agentId/taskId unset instead of storing "undefined"', () => {
    const out = convertBooleansToStrings({ agentId: undefined, taskId: null }) as Record<string, unknown>;
    expect(out.agentId).toBeUndefined();
    expect(out.taskId).toBeNull();
    expect(JSON.stringify(out)).not.toContain('undefined');
  });
});

describe('extractEntityIds', () => {
  it('prefers data ids, strips the node prefix, and skips nodes without any id', () => {
    const nodes = [
      node('agent-a1', 'agentNode', { agentId: 'real' }),
      node('agent-b2', 'agentNode', {}),
      node('plain', 'agentNode'),
      node('', 'agentNode', {}),
      node('task-t1', 'taskNode', { taskId: 7 }),
      node('task-t2', 'taskNode', {}),
      node('note', 'noteNode', {}),
    ];
    expect(extractEntityIds(nodes, 'agentNode')).toEqual(['real', 'b2', 'plain']);
    expect(extractEntityIds(nodes, 'taskNode')).toEqual(['7', 't2']);
    expect(console.warn).toHaveBeenCalledWith('Cannot extract valid ID from agent node ', expect.anything());
  });
});

describe('cleanCrewNode', () => {
  it('fills the required fields without touching the canvas node', () => {
    const data = Object.freeze({ label: 5, tools: 'x', async_execution: true });
    const source = node('agent-1', 'agentNode', data);
    expect(cleanCrewNode(source)).toEqual({
      id: 'agent-1', type: 'agentNode', position: { x: 1, y: 2 },
      data: { label: 'agent-1', tools: [], context: [], async_execution: 'true' },
    });
    expect(cleanCrewNode(node('t', 'taskNode')).data).toEqual({ label: 't', tools: [], context: [], async_execution: 'false' });
  });

  it('logs the knowledge sources it carries for an agent', () => {
    cleanCrewNode(node('agent-1', 'agentNode', { label: 'A', knowledge_sources: [{ path: 'p' }] }));
    expect(logSpy).toHaveBeenCalledWith('Preserving knowledge_sources for agent node agent-1:', [{ path: 'p' }]);
  });
});

describe('payload and response', () => {
  it('only carries the execution settings that are set', () => {
    expect(crewExecutionFields({})).toEqual({});
    expect(crewExecutionFields({ reasoning: false, memory: false, verbose: false, max_rpm: 0, reasoning_llm: '' }))
      .toEqual({ reasoning: false, memory: false, verbose: false });
    expect(crewExecutionFields({ process: 'hierarchical', manager_llm: 'm', max_rpm: 5, tool_configs: { a: 1 } }))
      .toEqual({ process: 'hierarchical', manager_llm: 'm', max_rpm: 5, tool_configs: { a: 1 } });
  });

  it('builds the body and falls back to it when the server omits the graph', () => {
    const payload = buildCrewPayload({
      name: 'Crew', process: 'sequential',
      nodes: [node('agent-a', 'agentNode', { label: 'A' }), node('task-b', 'taskNode', { label: 'B' })],
      edges: [{ id: 'e', source: 'agent-a', target: 'task-b', animated: true }],
    });
    expect(payload).toMatchObject({ name: 'Crew', agent_ids: ['a'], task_ids: ['b'], process: 'sequential' });
    expect(payload.edges).toEqual(cleanCrewEdges([{ id: 'e', source: 'agent-a', target: 'task-b' }]));

    const saved = toSavedCrew({ id: 9 as unknown as string, name: 'Crew', agent_ids: [], task_ids: [], created_at: 'c', updated_at: 'u' }, payload);
    expect(saved.id).toBe('9');
    expect(saved.nodes).toBe(payload.nodes);
    expect(saved.edges).toBe(payload.edges);
  });
});

describe('collectCrewTasks', () => {
  it('reads task nodes and the tasks array, and drops agent ids', () => {
    const crew = {
      nodes: [
        { id: 'n1', type: 'taskNode', data: { label: 'Write', taskId: 't1', tools: ['x'], config: { markdown: 'true' } } },
        { id: 'n2', type: 'other', data: { taskId: 't2', name: 'Named' } },
        { id: 'n3', type: 'taskNode', data: null },
        { id: 'agent-1', type: 'agentNode', data: { label: 'A' } },
      ],
      tasks: [
        { id: 't3', data: { name: 'Three', label: 'L', context: ['c'], config: { markdown: true } } },
        { id: 'agent-2', data: { name: 'Agent' } },
        { id: 't4' },
      ],
    };
    expect(collectCrewTasks(crew, 'crew-1')).toEqual([
      { id: 't1', name: 'Write', description: '', expected_output: '', agent_id: 'crew-1', tools: ['x'], context: [], markdown: true },
      { id: 't2', name: 'Named', description: '', expected_output: '', agent_id: 'crew-1', tools: [], context: [], markdown: false },
      { id: 't3', name: 'Three', description: '', expected_output: '', agent_id: 'crew-1', tools: [], context: ['c'], markdown: true },
    ]);
    expect(collectCrewTasks({ nodes: 'x', tasks: {} }, 'c')).toEqual([]);
  });
});
