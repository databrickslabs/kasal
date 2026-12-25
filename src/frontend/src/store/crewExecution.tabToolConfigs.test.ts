import { beforeEach, expect, it, vi } from 'vitest';
import type { Node } from 'reactflow';
import { useCrewExecutionStore } from './crewExecution';
import { jobExecutionService } from '../api/execution/JobExecutionService';

const { getAgent, getTask } = vi.hoisted(() => ({ getAgent: vi.fn(), getTask: vi.fn() }));

vi.mock('../api/execution/JobExecutionService', () => ({ jobExecutionService: { executeJob: vi.fn().mockResolvedValue({ job_id: 'run' }) } }));
vi.mock('./agent', () => ({ useAgentStore: { getState: () => ({ getAgent }) } }));
vi.mock('../api/workflow/TaskService', () => ({ TaskService: { getTask } }));

const MCP = { MCP_SERVERS: { servers: ['browser'] } };
const node = (id: string, type: string, data: Record<string, unknown>): Node => ({ id, type, data, position: { x: 0, y: 0 } });

beforeEach(() => {
  vi.clearAllMocks();
});

// Regression: the tab run refreshed nodes from the database with a plain spread,
// so a DB row without tool_configs erased MCP servers the canvas node still showed.
it('tab run keeps canvas-only MCP servers when the database row has none', async () => {
  getAgent.mockResolvedValue({ id: 'a', name: 'Writer', tools: [], tool_configs: null });
  getTask.mockResolvedValue({ id: 't', name: 'Research', tools: [], tool_configs: null });
  const nodes = [
    node('agent', 'agentNode', { id: 'a', tool_configs: { ...MCP } }),
    node('task', 'taskNode', { taskId: 't', description: 'Find sources', tool_configs: { ...MCP } }),
  ];

  await useCrewExecutionStore.getState().executeTab('tab-1', nodes, [], 'Tab');

  const ran = vi.mocked(jobExecutionService.executeJob).mock.calls[0][0] as Node[];
  expect(ran.find(n => n.type === 'taskNode')!.data.tool_configs).toEqual(MCP);
  expect(ran.find(n => n.type === 'agentNode')!.data.tool_configs).toEqual(MCP);
});

it('tab run does not resurrect MCP servers the canvas node removed', async () => {
  getAgent.mockResolvedValue({ id: 'a', name: 'Writer', tools: [], tool_configs: { ...MCP } });
  getTask.mockResolvedValue({ id: 't', name: 'Research', tools: [], tool_configs: { ...MCP } });
  const nodes = [
    node('agent', 'agentNode', { id: 'a', tool_configs: {} }),
    node('task', 'taskNode', { taskId: 't', description: 'Find sources', tool_configs: {} }),
  ];

  await useCrewExecutionStore.getState().executeTab('tab-1', nodes, [], 'Tab');

  const ran = vi.mocked(jobExecutionService.executeJob).mock.calls[0][0] as Node[];
  expect(ran.find(n => n.type === 'taskNode')!.data.tool_configs).not.toHaveProperty('MCP_SERVERS');
  expect(ran.find(n => n.type === 'agentNode')!.data.tool_configs).not.toHaveProperty('MCP_SERVERS');
});
