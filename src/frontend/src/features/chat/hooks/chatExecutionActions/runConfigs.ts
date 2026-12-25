/**
 * The request each kind of chat run sends, and the context line the chat shows
 * while it runs (crew name, agents, tasks).
 *
 * Each `prepare*` sets the execution context and returns the config; it is the
 * `prepare` step of launchExecution, so it runs inside the start guard.
 */
import { useChatEffortStore } from '../../../../store/chatEffort';
import { useExecutionStore } from '../../store/executionStore';
import { useAppStore } from '../../store/appStore';
import type { PlanData, FlowData } from '../useDispatcher';
import type { GenerationCompleteData } from '../../types/dispatcher';
import type { ExecutionContext } from '../../types/execution';
import { buildCrewConfig, buildFlowConfig, buildCrewConfigFromGenerated } from '../../utils/crewConfigBuilder';
import { buildRunInputs } from './runInputs';
import type { RunRequest } from './launchExecution';

type Fields = Record<string, unknown>;
type PlanNode = { type: string; data: Fields };

const AGENT_NODE_TYPES = new Set(['agentNode', 'agent']);
const TASK_NODE_TYPES = new Set(['taskNode', 'task']);

/** A task's label: its name, else the start of its description. */
function taskLabel(task: Fields): { name: string } {
  return { name: (task.name as string) || (task.description as string)?.slice(0, 40) || 'Task' };
}

/** The context line for a saved crew: agents named by role, tasks by name. */
export function crewPlanContext(plan: PlanData): ExecutionContext {
  const nodes = (plan.nodes || []) as PlanNode[];
  return {
    crewName: plan.name || 'Crew',
    agents: nodes
      .filter((n) => AGENT_NODE_TYPES.has(n.type))
      .map((n) => ({ name: (n.data.role as string) || (n.data.name as string) || 'Agent' })),
    tasks: nodes.filter((n) => TASK_NODE_TYPES.has(n.type)).map((n) => taskLabel(n.data)),
  };
}

/** The context line for a generated crew: agents named by name, with role. */
export function generatedCrewContext(data: GenerationCompleteData): ExecutionContext {
  return {
    crewName: 'Generated Crew',
    agents: (data.agents || []).map((a) => ({
      name: (a.name as string) || (a.role as string) || 'Agent',
      role: (a.role as string) || undefined,
    })),
    tasks: (data.tasks || []).map(taskLabel),
  };
}

/**
 * Tool configs for a generated crew, by tool NAME.
 *
 * If a Genie space was selected, GenieTool gets the spaceId (the selector only
 * shows when GenieTool is already in the crew's tools). Agent Bricks mirrors
 * the Genie mechanism EXACTLY: buildCrewConfigFromGenerated →
 * applicableToolConfigs attaches it to whichever agent/task already lists the
 * tool (the generator equips AgentBricksTool, just like GenieTool). The backend
 * skips the tool if no endpoint resolves, so an unselected/empty pick never
 * aborts the run. Undefined when there is nothing to configure.
 */
export function generatedToolConfigs(
  spaceId: string | undefined,
  agentBricksEndpoints: string[],
): Record<string, Record<string, unknown>> | undefined {
  const toolConfigs: Record<string, Record<string, unknown>> = {};
  if (spaceId) toolConfigs.GenieTool = { spaceId };
  if (agentBricksEndpoints.length > 0) {
    toolConfigs.AgentBricksTool = { endpointName: agentBricksEndpoints };
  }
  return Object.keys(toolConfigs).length > 0 ? toolConfigs : undefined;
}

export interface CrewRunArgs {
  plan: PlanData;
  model: string | null | undefined;
  inputs?: Record<string, string>;
  /** The prompt that selected this crew; rides along as `user_request`. */
  request?: string;
  /** The earlier answer this run works from; rides along as `referenced_answer`. */
  referencedAnswer?: string | null;
}

export function prepareCrewRun({ plan, model, inputs, request, referencedAnswer }: CrewRunArgs): RunRequest {
  useExecutionStore.getState().setExecutionContext(crewPlanContext(plan));
  const exec = useExecutionStore.getState();
  // Reflect the chat's current memory toggle on the loaded plan, so
  // disabling memory in the chat runs the loaded crew without memory.
  return buildCrewConfig(
    plan,
    model || undefined,
    // The run's own request rides along as `user_request`. It is what
    // memory recall queries on — a saved crew's task description is
    // identical on every run, so without it recall matches the crew's
    // own history rather than what was actually asked for.
    buildRunInputs(inputs, request, referencedAnswer),
    exec.memoryEnabled,
    // Agent Bricks endpoints picked in the "+" menu — equip + configure the
    // tool on this loaded crew so it has the endpoint (else "not configured").
    exec.selectedAgentBricksEndpoints,
  );
}

export interface GeneratedRunArgs {
  data: GenerationCompleteData;
  model: string | null | undefined;
  spaceId?: string;
  inputs?: Record<string, string>;
  originSessionId: string | null;
}

export function prepareGeneratedRun({ data, model, spaceId, inputs, originSessionId }: GeneratedRunArgs): RunRequest {
  useExecutionStore.getState().setExecutionContext(generatedCrewContext(data));
  // Read the store at execution time so every value is the user's current
  // choice (not a stale closure capture).
  const exec = useExecutionStore.getState();
  // NOTE: "Predefined UI" emission is enforced in the BACKEND
  // (crew_preparation → ui_emission) so every channel — chat, Crew mode,
  // API, schedules — behaves the same. No frontend injection here.
  const crewConfig = buildCrewConfigFromGenerated(data.agents, data.tasks, {
    model: model || undefined,
    toolConfigs: generatedToolConfigs(spaceId, exec.selectedAgentBricksEndpoints || []),
    inputs,
    toolNameMap: useAppStore.getState().toolNameMap,
    sessionId: originSessionId,
    // The recall scope.
    workspaceMemory: exec.workspaceMemory,
    // "No memory" mode → agents are built without memory.
    memoryEnabled: exec.memoryEnabled,
    // MCP servers picked via the chat input's "+" menu.
    mcpServers: exec.selectedMcpServers,
    // The chat prompt that asked for this crew — appended to the task
    // descriptions so the run answers it (instead of running a generic
    // mission with no actual question).
    userRequest: data.user_request,
    // Agent Bricks endpoints picked via the chat input's "+" menu.
    agentBricksEndpoints: exec.selectedAgentBricksEndpoints,
    reasoning: false,
    chatModeType: 'chat',
  });
  crewConfig.inputs = { ...crewConfig.inputs, execution_effort: useChatEffortStore.getState().settings };
  return crewConfig;
}

export interface FlowRunArgs {
  flow: FlowData;
  model: string | null | undefined;
  inputs?: Record<string, string>;
  originSessionId: string | null;
  userMessage?: string;
  routedCapability?: string;
}

export function prepareFlowRun({
  flow, model, inputs, originSessionId, userMessage, routedCapability,
}: FlowRunArgs): RunRequest {
  const execStore = useExecutionStore.getState();
  execStore.setExecutionContext({ crewName: flow.name || 'Flow', agents: [], tasks: [] });
  // The session and the user's line make this run a TURN: the backend
  // derives the flow's checkpoint lineage from the session, so a second
  // message continues the first run's state instead of starting over.
  // Recorded for the answer message: the backend router reads it back
  // next turn to know this capability is mid-conversation.
  execStore.setRoutedCapability(routedCapability ?? null);
  return buildFlowConfig(flow, model || undefined, inputs, originSessionId, userMessage);
}
