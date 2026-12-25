import { buildFlowConfiguration } from '../../../utils/flowConfigBuilder';
import { attachRunInputs } from './crewConfigRunInputs';
import {
  copyDefinedFields,
  type CrewExecutionConfig,
  type FlowEdge,
  type FlowExecutionConfig,
  type FlowNode,
  type NodeData,
  type YamlEntries,
} from './crewConfigShared';

/**
 * Converts plan/flow nodes + edges into the CrewConfig format
 * expected by the Kasal backend POST /executions endpoint.
 *
 * This mirrors the logic in the main Kasal frontend's
 * JobExecutionService.executeJob().
 */

export type { CrewExecutionConfig, FlowExecutionConfig } from './crewConfigShared';
export { buildCrewConfigFromGenerated, type GeneratedCrewOptions } from './generatedCrewConfig';

// Agent fields copied through when set. This list is a WHITELIST — a field
// missing from it is dropped silently, which for skills means an agent that
// shows them attached in the form and has none at run time.
const CANVAS_AGENT_OPTIONAL_FIELDS = [
  'llm', 'function_calling_llm', 'max_iter', 'max_rpm',
  'max_execution_time', 'memory', 'verbose', 'allow_delegation',
  'cache', 'system_template', 'prompt_template', 'response_template',
  'allow_code_execution', 'code_execution_mode', 'max_retry_limit',
  'use_system_prompt', 'respect_context_window', 'reasoning',
  'max_reasoning_attempts', 'embedder_config', 'knowledge_sources',
  'tool_configs', 'inject_date', 'date_format',
  // Agent Skills.
  'skills', 'execution_effort', 'reasoning_effort', 'thinking_effort', 'thinking_budget_tokens', 'max_tokens', 'temperature',
] as const;

/** AgentBricksTool's catalog seed id. */
const AGENT_BRICKS_TOOL_ID = '71';

function normalizeTaskName(nodeId: string): string {
  if (nodeId.startsWith('task-') || nodeId.startsWith('task_')) {
    return nodeId.replace('task-', 'task_');
  }
  return `task_${nodeId}`;
}

function isAgentNode(node: FlowNode): boolean {
  return node.type === 'agentNode' || node.type === 'agent';
}

function isTaskNode(node: FlowNode): boolean {
  return node.type === 'taskNode' || node.type === 'task';
}

function buildCanvasAgent(data: NodeData, memoryEnabled: boolean): Record<string, unknown> {
  const agentConfig: Record<string, unknown> = {
    role: data.role || '',
    goal: data.goal || '',
    backstory: data.backstory || '',
    tools: Array.isArray(data.tools) ? data.tools : [],
  };
  copyDefinedFields(agentConfig, data, CANVAS_AGENT_OPTIONAL_FIELDS);
  // "No memory" mode (chat toggle) overrides the loaded crew's saved memory:
  // force every agent without memory so the backend disables crew memory.
  if (!memoryEnabled) {
    agentConfig.memory = false;
  }
  return agentConfig;
}

/** The task node's `config` block: output schema, human input and guardrails. */
function applyTaskNodeConfig(entry: Record<string, unknown>, cfg: Record<string, unknown>): void {
  if (cfg.output_json) entry.output_json = String(cfg.output_json);
  if (cfg.output_pydantic) entry.output_pydantic = String(cfg.output_pydantic);
  if (cfg.human_input !== undefined) entry.human_input = Boolean(cfg.human_input);
  if (cfg.guardrail) {
    try {
      entry.guardrail = JSON.parse(String(cfg.guardrail));
    } catch { /* ignore */ }
  }
  if (cfg.llm_guardrail) {
    entry.guardrail = JSON.stringify(cfg.llm_guardrail);
  }
}

function buildCanvasTask(node: FlowNode): Record<string, unknown> {
  const d = node.data;
  const cfg = d.config as Record<string, unknown> | undefined;
  const entry: Record<string, unknown> = {
    id: node.id.startsWith('task-') ? node.id.substring(5) : node.id,
    description: d.description || '',
    expected_output: d.expected_output || '',
    tools: Array.isArray(d.tools) ? d.tools : [],
    context: [],
    agent: null,
    async_execution: Boolean(d.async_execution),
    output_file: (cfg && cfg.output_file) || `output/${node.id}.md`,
  };
  if (d.tool_configs) entry.tool_configs = d.tool_configs;
  if (cfg) applyTaskNodeConfig(entry, cfg);
  return entry;
}

/** First pass: one agent / task entry per agent / task node. */
function collectCanvasEntries(nodes: FlowNode[], memoryEnabled: boolean): { agents_yaml: YamlEntries; tasks_yaml: YamlEntries } {
  const agents_yaml: YamlEntries = {};
  const tasks_yaml: YamlEntries = {};
  nodes.forEach((node) => {
    if (isAgentNode(node)) {
      agents_yaml[`agent_${node.id}`] = buildCanvasAgent(node.data, memoryEnabled);
    } else if (isTaskNode(node)) {
      tasks_yaml[normalizeTaskName(node.id)] = buildCanvasTask(node);
    }
  });
  return { agents_yaml, tasks_yaml };
}

/** Second pass: an agent → task edge assigns the agent; a task → task edge adds a dependency. */
function wireCanvasEdges(nodes: FlowNode[], edges: FlowEdge[], tasks_yaml: YamlEntries): void {
  // The first node with an id wins, as a find() over the list would.
  const byId = new Map<string, FlowNode>();
  nodes.forEach((n) => { if (!byId.has(n.id)) byId.set(n.id, n); });
  edges.forEach((edge) => {
    const source = byId.get(edge.source);
    const target = byId.get(edge.target);
    if (!source || !target || !isTaskNode(target)) return;
    // A task-typed target always has an entry created in the first pass.
    const task = tasks_yaml[normalizeTaskName(edge.target)];
    if (isAgentNode(source)) {
      task.agent = `agent_${edge.source}`;
    } else if (isTaskNode(source)) {
      (task.context as string[]).push(normalizeTaskName(edge.source));
    }
  });
}

/** Third pass: a task with no agent edge falls back to its `agent_id` field. */
function resolveTaskAgentIds(nodes: FlowNode[], tasks_yaml: YamlEntries): void {
  nodes.forEach((node) => {
    if (!isTaskNode(node) || !node.data.agent_id) return;
    // Every task node has an entry from the first pass.
    const task = tasks_yaml[normalizeTaskName(node.id)];
    if (task.agent) return;
    const agentNode = nodes.find(
      (n) => isAgentNode(n) && (n.data.id === node.data.agent_id || n.id === node.data.agent_id),
    );
    if (agentNode) {
      task.agent = `agent_${agentNode.id}`;
    }
  });
}

const isAgentBricksTool = (t: unknown): boolean =>
  String(t) === AGENT_BRICKS_TOOL_ID || String(t) === 'AgentBricksTool';

/**
 * Agent Bricks endpoints picked in the chat "+" menu: equip + CONFIGURE the
 * AgentBricksTool (catalog id 71) on every agent and task of this loaded/saved
 * crew. Without this the saved crew may carry the tool but not the endpoint,
 * so it fails at runtime with "AgentBricks endpoint name is not configured".
 * When NO endpoint is picked, do the opposite: STRIP any AgentBricksTool the
 * saved crew/LLM carries, since an unconfigured AgentBricksTool aborts the run.
 */
function applyCanvasAgentBricks(entries: Record<string, unknown>[], endpoints: string[]): void {
  // Every entry carries a `tools` array: buildCanvasAgent / buildCanvasTask set one.
  if (endpoints.length === 0) {
    entries.forEach((entry) => {
      entry.tools = (entry.tools as unknown[]).filter((t) => !isAgentBricksTool(t));
    });
    return;
  }
  const config = { endpointName: endpoints };
  entries.forEach((entry) => {
    const tools = entry.tools as unknown[];
    if (!tools.includes(AGENT_BRICKS_TOOL_ID)) entry.tools = [...tools, AGENT_BRICKS_TOOL_ID];
    entry.tool_configs = {
      ...(entry.tool_configs as Record<string, unknown> | undefined),
      AgentBricksTool: config,
    };
  });
}

export function buildCrewConfig(plan: {
  /** The saved crew's id, when the plan is one (catalog load, routed run). */
  id?: string;
  name?: string;
  nodes: unknown[];
  edges: unknown[];
  process?: string;
}, model?: string, inputs?: Record<string, string>, memoryEnabled: boolean = true,
   agentBricksEndpoints: string[] = []): CrewExecutionConfig {
  const nodes = plan.nodes as FlowNode[];
  const { agents_yaml, tasks_yaml } = collectCanvasEntries(nodes, memoryEnabled);
  wireCanvasEdges(nodes, plan.edges as FlowEdge[], tasks_yaml);
  resolveTaskAgentIds(nodes, tasks_yaml);
  applyCanvasAgentBricks([...Object.values(agents_yaml), ...Object.values(tasks_yaml)], agentBricksEndpoints);
  attachRunInputs(tasks_yaml, inputs);

  return {
    agents_yaml,
    tasks_yaml,
    inputs: inputs || {},
    reasoning: false,
    model: model || undefined,
    execution_type: 'crew',
    schema_detection_enabled: true,
    ...(plan.id ? { crew_id: plan.id, trigger_type: 'chat' as const } : {}),
  };
}

type FlowNodes = FlowExecutionConfig['nodes'];
type FlowEdges = FlowExecutionConfig['edges'];
type FlowConfigBuilderArgs = Parameters<typeof buildFlowConfiguration>;

function mapFlowNodes(nodes: FlowNode[]): FlowNodes {
  return nodes.map((node) => ({
    id: node.id,
    type: node.type || 'unknown',
    position: node.position || { x: 0, y: 0 },
    data: node.data || {},
  }));
}

function mapFlowEdges(edges: FlowEdge[]): FlowEdges {
  return edges.map((edge) => ({
    id: edge.id,
    source: edge.source,
    target: edge.target,
    sourceHandle: edge.sourceHandle || undefined,
    targetHandle: edge.targetHandle || undefined,
    data: edge.data || {},
  }));
}

/**
 * REBUILT from the flow's nodes and edges, not passed through as saved.
 *
 * The backend wires a flow from flow_config.listeners / routers /
 * startingPoints. A SAVED config is only as current as the last save, so a
 * flow whose router condition was added after it was last saved reached the
 * backend with no routers at all — and only its starting crew ran. The Flow
 * Builder never had this problem because it rebuilds (JobExecutionService
 * → buildFlowConfiguration); running the same flow from chat quietly did
 * something different, which is the kind of divergence nobody debugs.
 *
 * Same builder, so the two paths cannot drift again. Anything the saved
 * config carries that the builder does not produce is preserved underneath.
 */
function rebuildFlowConfig(
  flow: { name?: string; nodes: unknown[]; edges: unknown[]; flow_config?: Record<string, unknown> },
  mappedNodes: FlowNodes,
  mappedEdges: FlowEdges,
): Record<string, unknown> {
  return {
    ...(flow.flow_config || {}),
    ...buildFlowConfiguration(
      flow.nodes as unknown as FlowConfigBuilderArgs[0],
      flow.edges as unknown as FlowConfigBuilderArgs[1],
      flow.name || 'Flow',
      // The declared half of the state block. Channel NAMES are rederived
      // from the canvas, but reducers and `conversational` are the author's
      // and cannot be inferred — without this, rebuilding would drop them and
      // a conversational flow would forget every turn but its newest.
      (flow.flow_config as { state?: FlowConfigBuilderArgs[3] })?.state,
    ),
    nodes: mappedNodes,
    edges: mappedEdges,
  };
}

export function buildFlowConfig(flow: {
  id?: string;
  name?: string;
  nodes: unknown[];
  edges: unknown[];
  flow_config?: Record<string, unknown>;
}, model?: string, inputs?: Record<string, string>,
   /** The conversation this run belongs to. The backend derives the flow's
    *  checkpoint lineage from it, so a second message continues the first. */
   sessionId?: string | null,
   /** This turn's user line, for a conversational flow. */
   userMessage?: string): FlowExecutionConfig {
  const mappedNodes = mapFlowNodes(flow.nodes as FlowNode[]);
  const mappedEdges = mapFlowEdges(flow.edges as FlowEdge[]);

  return {
    agents_yaml: {},
    tasks_yaml: {},
    // Hardcoded `{}` until now, which is why a flow could not be given a value
    // by anything: the field existed, travelled the whole way, and was always
    // empty. It is the first of five drops in series — see the backend's
    // _kickoff_inputs and _merge_inputs for the rest.
    inputs: inputs || {},
    reasoning: false,
    model: model || undefined,
    execution_type: 'flow',
    schema_detection_enabled: true,
    nodes: mappedNodes,
    edges: mappedEdges,
    flow_id: flow.id,
    session_id: sessionId || undefined,
    user_message: userMessage || undefined,
    flow_config: rebuildFlowConfig(flow, mappedNodes, mappedEdges),
  };
}
