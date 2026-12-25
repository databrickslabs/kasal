/**
 * The handler factories that place a generated agent, task or crew on the
 * canvas, called with their options object.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Edge, Node } from 'reactflow';
import { AgentService } from '../../../../api/workflow/AgentService';
import { TaskService } from '../../../../api/workflow/TaskService';
import { useWorkflowStore } from '../../../../store/workflow';
import { useUILayoutStore } from '../../../../store/uiLayout';
import type { ChatMessage } from '../types/index';
import {
  createAgentGenerationHandler,
  createCrewGenerationHandler,
  createTaskGenerationHandler,
  handleConfigureCrew,
} from './nodeGenerationHandlers';

vi.mock('../../../../api/workflow/AgentService', () => ({ AgentService: { createAgent: vi.fn() } }));
vi.mock('../../../../api/workflow/TaskService', () => ({ TaskService: { createTask: vi.fn() } }));
vi.mock('../../../../store/workflow', () => ({ useWorkflowStore: { getState: vi.fn(() => ({ nodes: [], edges: [] })) } }));
vi.mock('../../../../store/uiLayout', () => ({
  useUILayoutStore: { getState: vi.fn(() => ({ layoutOrientation: 'horizontal' })) },
}));
vi.mock('../../../../config/edgeConfig', () => ({
  EdgeCategory: { AGENT_TO_TASK: 'agent-to-task', TASK_TO_TASK: 'task-to-task' },
  getEdgeStyleConfig: vi.fn(() => ({ stroke: 'currentColor' })),
}));

/** A setState mock that keeps the state its updaters produce. */
function stateMock<T>(initial: T[] = []) {
  const holder = { value: initial };
  const set = vi.fn((arg: T[] | ((prev: T[]) => T[])) => {
    holder.value = typeof arg === 'function' ? arg(holder.value) : arg;
  });
  return { set, holder };
}

const position = { x: 0, y: 0 };
const base = { name: 'Researcher', role: 'r', goal: 'g', backstory: 'b' };

beforeEach(() => {
  vi.useFakeTimers();
  vi.clearAllMocks();
  vi.spyOn(console, 'error').mockImplementation(() => {});
});
afterEach(() => {
  vi.useRealTimers();
});

describe('createAgentGenerationHandler', () => {
  it('saves the agent and hands its node to onNodesGenerated, then refocuses the input', async () => {
    vi.mocked(AgentService.createAgent).mockResolvedValue({ ...base, id: 'a-1', llm: 'm', tools: [] } as never);
    const nodes = stateMock<Node>();
    const onNodesGenerated = vi.fn();
    const focus = vi.fn();
    const handler = createAgentGenerationHandler({
      setNodes: nodes.set, setMessages: vi.fn(), selectedModel: 'model-x', onNodesGenerated,
      inputRef: { current: { focus } as unknown as HTMLInputElement },
    });

    await handler(base);

    expect(AgentService.createAgent).toHaveBeenCalledWith(expect.objectContaining({ name: 'Researcher', llm: 'model-x' }));
    expect(onNodesGenerated).toHaveBeenCalledWith([expect.objectContaining({ id: 'agent-a-1', position: { x: 100, y: 100 } })], []);
    expect(nodes.set).not.toHaveBeenCalled();
    vi.advanceTimersByTime(1200);
    expect(focus).toHaveBeenCalledTimes(5);
  });

  it('reports a failed save in the chat and still places the agent locally', async () => {
    vi.mocked(AgentService.createAgent).mockRejectedValue({ response: { data: { detail: 'quota' } } });
    const nodes = stateMock<Node>();
    const messages = stateMock<ChatMessage>();
    const handler = createAgentGenerationHandler({ setNodes: nodes.set, setMessages: messages.set, selectedModel: 'model-x' });

    await handler(base);

    expect(messages.holder.value[0].content).toBe(
      '❌ Failed to save agent "Researcher": quota. The agent will be created locally but won\'t be persisted.',
    );
    expect(nodes.holder.value).toEqual([expect.objectContaining({ type: 'agentNode', data: expect.objectContaining({ llm: 'model-x' }) })]);
  });
});

describe('createTaskGenerationHandler', () => {
  it('assigns the task to the free agent and adds the agent edge to the canvas', async () => {
    vi.mocked(useWorkflowStore.getState).mockReturnValue({
      nodes: [{ id: 'agent-1', type: 'agentNode', position, data: { agentId: 'a1' } }],
      edges: [],
    } as never);
    vi.mocked(useUILayoutStore.getState).mockReturnValue({ layoutOrientation: 'vertical' } as never);
    vi.mocked(TaskService.createTask).mockResolvedValue({ id: 't-1', name: 'T', description: 'd', expected_output: 'o' } as never);
    const nodes = stateMock<Node>();
    const edges = stateMock<Edge>();
    const handler = createTaskGenerationHandler({ setNodes: nodes.set, setEdges: edges.set, setMessages: vi.fn() });

    await handler({ name: 'T', description: 'd', expected_output: 'o' });

    expect(TaskService.createTask).toHaveBeenCalledWith(expect.objectContaining({ agent_id: 'a1' }));
    expect(nodes.holder.value.map(n => n.id)).toEqual(['task-t-1']);
    expect(edges.holder.value).toEqual([
      expect.objectContaining({ id: 'edge-agent-a1-task-t-1', sourceHandle: 'bottom', targetHandle: 'top' }),
    ]);
  });

  it('adds no edge when the canvas has no agent', async () => {
    vi.mocked(useWorkflowStore.getState).mockReturnValue({ nodes: [], edges: [] } as never);
    vi.mocked(TaskService.createTask).mockResolvedValue({ id: 't-2', name: 'T', description: 'd', expected_output: 'o' } as never);
    const edges = stateMock<Edge>();
    const handler = createTaskGenerationHandler({ setNodes: stateMock<Node>().set, setEdges: edges.set, setMessages: vi.fn() });

    await handler({ name: 'T', description: 'd', expected_output: 'o' });

    expect(edges.set).not.toHaveBeenCalled();
  });
});

describe('createCrewGenerationHandler', () => {
  it('clears the canvas and wires agents to tasks and tasks to earlier context tasks', () => {
    const onNodesGenerated = vi.fn();
    const setLastExecutionJobId = vi.fn();
    const setExecutingJobId = vi.fn();
    const nodes = stateMock<Node>([{ id: 'old', position, data: {} }]);
    const handler = createCrewGenerationHandler({
      setNodes: nodes.set, setEdges: stateMock<Edge>().set, setLastExecutionJobId, setExecutingJobId,
      selectedModel: 'model-x', onNodesGenerated,
    });

    handler({
      agents: [{ ...base, id: 'a1', llm: '', tools: [] } as never],
      tasks: [
        { id: 't1', name: 'T1', description: 'd', expected_output: 'o', agent_id: 'a1' } as never,
        { id: 't2', name: 'T2', description: 'd', expected_output: 'o', context: ['t1', 'later'] } as never,
      ],
    });

    expect(nodes.holder.value).toEqual([]);
    expect(setLastExecutionJobId).toHaveBeenCalledWith(null);
    expect(setExecutingJobId).toHaveBeenCalledWith(null);
    const [placed, wired] = onNodesGenerated.mock.calls[0];
    expect(placed.map((n: Node) => n.id)).toEqual(['agent-a1', 'task-t1', 'task-t2']);
    expect(placed[0].data.llm).toBe('model-x');
    expect(wired.map((e: Edge) => e.id)).toEqual(['edge-agent-a1-task-t1', 'edge-task-t1-task-t2']);
  });
});

describe('handleConfigureCrew', () => {
  it('opens each requested dialog in turn, then refocuses the input', () => {
    const seen: string[] = [];
    const record = (e: Event) => seen.push(e.type);
    ['openLLMDialog', 'openMaxRPMDialog', 'openToolDialog'].forEach(t => window.addEventListener(t, record));
    const focus = vi.fn();

    handleConfigureCrew(
      { type: 'configure_crew', config_type: 'general', message: '', extracted_info: {},
        actions: { open_llm_dialog: true, open_maxr_dialog: false, open_tools_dialog: true } },
      { current: { focus } as unknown as HTMLInputElement },
    );
    vi.advanceTimersByTime(500);

    expect(seen).toEqual(['openLLMDialog', 'openToolDialog']);
    expect(focus).toHaveBeenCalledOnce();
    ['openLLMDialog', 'openMaxRPMDialog', 'openToolDialog'].forEach(t => window.removeEventListener(t, record));
  });
});
