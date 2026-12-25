/**
 * What the chat's execution-config builders (crewConfigBuilder,
 * generatedCrewConfig) share: the canvas node/edge shapes they read, the
 * CrewConfig / FlowConfig payloads the backend POST /executions endpoint
 * takes, and the optional-field copy both builders use.
 */

export interface NodeData {
  [key: string]: unknown;
}

export interface FlowNode {
  id: string;
  type: string;
  data: NodeData;
  position?: { x: number; y: number };
}

export interface FlowEdge {
  id: string;
  source: string;
  target: string;
  sourceHandle?: string;
  targetHandle?: string;
  data?: Record<string, unknown>;
}

/** agents_yaml / tasks_yaml: one entry per agent or task, keyed `agent_<id>` / `task_<id>`. */
export type YamlEntries = Record<string, Record<string, unknown>>;

export interface CrewExecutionConfig {
  agents_yaml: YamlEntries;
  tasks_yaml: YamlEntries;
  inputs: Record<string, unknown>;
  reasoning: boolean;
  model?: string;
  execution_type: string;
  schema_detection_enabled: boolean;
  /**
   * Stable chat-session id that scopes session-only memory recall. The backend
   * keeps its own deterministic `crew_id` for tracing/identity; this is purely
   * the memory partition for the conversation, stable across messages.
   */
  session_id?: string;
  /** Memory READ scope: true = workspace-wide (default), false = this chat session only. */
  memory_workspace_scope?: boolean;
  /** Direct Chat execution; the backend applies its execution defaults. */
  chat_mode_type?: string;
  /**
   * The saved crew this run was built from. The backend records it on the run,
   * which is what completion rules and trigger chains match on. Absent for a
   * generated (unsaved) crew.
   */
  crew_id?: string;
  /**
   * Sent with `crew_id`. A resume rebuilds a saved crew's run from the saved
   * crew, which would drop what the chat applied to this run (memory off,
   * Agent Bricks endpoints, the request added to the first task); a "chat"
   * run resumes from its own stored definition instead.
   */
  trigger_type?: 'chat';
}

export interface FlowExecutionConfig {
  agents_yaml: YamlEntries;
  tasks_yaml: YamlEntries;
  inputs: Record<string, unknown>;
  reasoning: boolean;
  model?: string;
  execution_type: string;
  schema_detection_enabled: boolean;
  nodes: { id: string; type: string; position: { x: number; y: number }; data: NodeData }[];
  edges: { id: string; source: string; target: string; sourceHandle?: string; targetHandle?: string; data?: Record<string, unknown> }[];
  flow_id?: string;
  flow_config?: Record<string, unknown>;
  /**
   * The conversation this run belongs to. The backend derives the flow's
   * checkpoint lineage from it (with the flow id and group), so a second
   * message in the same session continues the first run's state.
   */
  session_id?: string;
  /** This turn's user line, when the flow holds a conversation. */
  user_message?: string;
}

/** Copy each listed field that is set (neither undefined nor null) from `source` onto `target`. */
export function copyDefinedFields(
  target: Record<string, unknown>,
  source: Record<string, unknown>,
  fields: readonly string[],
): void {
  fields.forEach((field) => {
    if (source[field] !== undefined && source[field] !== null) {
      target[field] = source[field];
    }
  });
}
