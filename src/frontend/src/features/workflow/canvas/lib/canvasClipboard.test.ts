import type { Edge, Node } from 'reactflow';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { copySelection, pasteClip } from './canvasClipboard';

const api = vi.hoisted(() => ({ getAgent: vi.fn(), createAgent: vi.fn(), getTask: vi.fn(), createTask: vi.fn() }));
vi.mock('../../../../api/workflow/AgentService', () => ({ AgentService: { getAgent: api.getAgent, createAgent: api.createAgent } }));
vi.mock('../../../../api/workflow/TaskService', () => ({ TaskService: { getTask: api.getTask, createTask: api.createTask } }));

const at = { x: 0, y: 0 };
const agent: Node = { id: 'agent-1', type: 'agentNode', position: at, selected: true, data: { label: 'Writer', agentId: '1', isActive: true } };
const task = (id: string, selected = true): Node =>
  ({ id: `task-${id}`, type: 'taskNode', position: at, selected, data: { label: `Task ${id}`, taskId: id } });
const link = (source: string, target: string, data?: object): Edge => ({ id: `${source}-${target}`, source, target, data });

beforeEach(() => {
  vi.clearAllMocks();
  let next = 100;
  const create = async () => ({ id: String(next++) });
  api.createAgent.mockImplementation(create);
  api.createTask.mockImplementation(create);
  api.getAgent.mockResolvedValue({ id: '1', name: 'Writer', skills: ['pdf'], temperature: 30, created_at: 'then' });
  api.getTask.mockImplementation(async (id: string) =>
    ({ id, name: `Task ${id}`, tool_configs: { GenieTool: { spaceId: 's' } }, agent_id: '1', context: id === '3' ? ['2', '9'] : [] }));
});

describe('copying agents and tasks', () => {
  it('takes the selection and only the edges inside it', () => {
    const manager: Node = { id: 'manager', type: 'managerNode', position: at, selected: true, data: {} };
    const clip = copySelection('crew', 'g', [agent, task('2'), task('3', false), manager], [
      link('agent-1', 'task-2'), link('agent-1', 'task-3'), link('manager', 'agent-1'),
    ]);
    expect(clip?.nodes.map(node => node.id)).toEqual(['agent-1', 'task-2']);
    expect(clip?.edges.map(edge => edge.id)).toEqual(['agent-1-task-2']);
    expect(copySelection('crew', 'g', [task('3', false)], [])).toBeNull();
  });

  it('gives each copy a row of its own, with everything the saved row has', async () => {
    const clip = copySelection('crew', 'g', [agent, task('2')], [link('agent-1', 'task-2')])!;
    const { nodes, edges } = await pasteClip(clip, [], 1);

    expect(nodes.map(node => node.id)).toEqual(['agent-100', 'task-101']);
    expect(nodes[0]).toMatchObject({ position: { x: 40, y: 40 }, selected: true, data: { agentId: '100', isActive: false } });
    expect(nodes[1].data).toMatchObject({ taskId: '101', label: 'Task 2' });
    expect(edges).toMatchObject([{ source: 'agent-100', target: 'task-101' }]);
    expect(api.createAgent).toHaveBeenCalledWith({ name: 'Writer', skills: ['pdf'], temperature: 30 });
    expect(api.createTask.mock.calls[0][0]).toMatchObject({ tool_configs: { GenieTool: { spaceId: 's' } }, agent_id: null });
  });

  it('keeps a task context that was copied too, and drops one that was not', async () => {
    const clip = copySelection('crew', 'g', [task('2'), task('3')], [])!;
    await pasteClip(clip, [], 1);
    expect(api.createTask.mock.calls[1][0].context).toEqual(['100']);
  });

  it('fails instead of pasting half an agent when its row cannot be read', async () => {
    api.getAgent.mockResolvedValue(null);
    const clip = copySelection('crew', 'g', [agent], [])!;
    await expect(pasteClip(clip, [], 1)).rejects.toThrow('"Writer" could not be read');
    expect(api.createAgent).not.toHaveBeenCalled();
  });
});

describe('copying crews of a flow', () => {
  const crew = (id: string, order: number): Node =>
    ({ id: `crew-${id}`, type: 'crewNode', position: at, selected: true, data: { crewId: id, label: id, order } });
  const merged = { isMerged: true, mergeGroupId: 'g', mergeGroupSize: 3, isLastInGroup: false, listenToTaskIds: ['t'] };

  it('runs the same saved crew under a new node id', async () => {
    const clip = copySelection('flow', 'g', [crew('a', 1)], [])!;
    const { nodes } = await pasteClip(clip, [crew('a', 1), crew('b', 4)], 2);
    expect(nodes[0].id).not.toBe('crew-a');
    expect(nodes[0]).toMatchObject({ position: { x: 80, y: 80 }, data: { crewId: 'a', order: 5 } });
    expect(api.createAgent).not.toHaveBeenCalled();
  });

  it('describes the joined edges that were copied, not the ones left behind', async () => {
    const edges = [link('crew-a', 'crew-c', merged), link('crew-b', 'crew-c', merged)];
    const both = await pasteClip(copySelection('flow', 'g', [crew('a', 1), crew('b', 2), crew('c', 3)], edges)!, [], 1);
    expect(both.edges.map(edge => [edge.data.mergeGroupSize, edge.data.isLastInGroup])).toEqual([[2, false], [2, true]]);
    expect(both.edges[0].data.listenToTaskIds).toEqual(['t']);

    const one = await pasteClip(copySelection('flow', 'g', [crew('a', 1), crew('c', 3)], edges)!, [], 1);
    expect(one.edges[0].data).toMatchObject({ isMerged: false, listenToTaskIds: ['t'] });
  });
});
