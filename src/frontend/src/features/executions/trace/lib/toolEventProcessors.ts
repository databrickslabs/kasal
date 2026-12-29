/**
 * Tool rows: a tool call on the crew/flow path (`tool_usage`), its errors, MCP
 * calls, and the chat path's `<tool>_run` result rows.
 */

import type { Trace } from '../../../../types/execution/trace';
import {
  contextToolName,
  extractToolName,
  isFromCache,
  parseTraceMetadata,
} from './traceFields';
import type { EventProcessorRegistry, ProcessedEvent } from './traceEventTypes';
import { isTodoTool, todoPlanRow } from './tracePlanRow';

/** ` [cached]` when the call was answered from an earlier run's recording. */
function cacheSuffix(trace: Trace): string {
  return isFromCache(trace) ? ' [cached]' : '';
}

/** The error text a tool_error row carries in `output.content`. */
function toolErrorMessage(trace: Trace): string {
  return trace.output && typeof trace.output === 'object'
    ? ((trace.output as Record<string, unknown>).content as string) || ''
    : '';
}

export const TOOL_EVENT_PROCESSORS: EventProcessorRegistry = {
  // Tool Usage
  tool_usage: (trace: Trace): ProcessedEvent => {
    const toolName = extractToolName(trace);
    const operation = parseTraceMetadata(trace)?.operation as string | undefined;

    // A `todo` call IS the plan. Rendered as a tool it produced a bare
    // "todo" / "todo (output)" pair that said nothing about the plan it just
    // wrote; as a plan row it says how far along the run is and which step is
    // now running. Adjacent plan rows are collapsed to one downstream, so the
    // engine's own plan_updated event and this call do not both draw a line.
    if (isTodoTool(toolName)) {
      return todoPlanRow(trace);
    }

    if (operation === 'tool_started') {
      return { type: 'tool', description: `${toolName} (input)` };
    }
    if (operation === 'tool_finished') {
      return { type: 'tool_result', description: `${toolName} (output)${cacheSuffix(trace)}` };
    }
    return { type: 'tool', description: `${toolName}${cacheSuffix(trace)}` };
  },

  // Tool Error
  tool_error: (trace: Trace): ProcessedEvent => {
    const toolName = contextToolName(trace) ?? '';
    const errorMsg = toolErrorMessage(trace);

    const description = toolName
      ? `Tool Error: ${toolName}${errorMsg ? ' — ' + errorMsg.substring(0, 100) : ''}`
      : `Tool Error${errorMsg ? ': ' + errorMsg.substring(0, 100) : ''}`;

    return { type: 'tool_error', description };
  },

  // MCP Connection Started
  mcp_connection_started: (trace: Trace): ProcessedEvent => {
    const serverName = parseTraceMetadata(trace)?.server_name as string | undefined;
    const description = serverName ? `MCP Connecting: ${serverName}...` : 'MCP Connecting...';
    return { type: 'mcp_connection', description };
  },

  // MCP Connection Completed
  mcp_connection_completed: (trace: Trace): ProcessedEvent => {
    const metadata = parseTraceMetadata(trace);
    const serverName = metadata?.server_name as string | undefined;
    const duration = metadata?.connection_duration_ms as number | undefined;
    const description = serverName ? `MCP Connected: ${serverName}` : 'MCP Connected';
    return { type: 'mcp_connection', description, durationMs: duration };
  },

  // MCP Tool Started
  mcp_tool_started: (trace: Trace): ProcessedEvent => {
    const mcpToolName = contextToolName(trace) ?? 'MCP Tool';
    return { type: 'mcp_tool', description: `MCP: ${mcpToolName} (calling)` };
  },

  // MCP Tool Completed
  mcp_tool_completed: (trace: Trace): ProcessedEvent => {
    const mcpToolName = contextToolName(trace) ?? 'MCP Tool';
    const execTime = parseTraceMetadata(trace)?.execution_duration_ms as number | undefined;
    return { type: 'mcp_tool_result', description: `MCP: ${mcpToolName} (result)`, durationMs: execTime };
  },
};

/**
 * The row for a light-agent (chat) `<event>_run` trace.
 *
 * The chat path emits tool results as `<tool>_run` and the agent's final answer
 * as `response_run` (the crew/OTel path instead uses tool_usage+operation, which
 * the registry handles). These map to clickable result rows so their output —
 * the tool's answer — is viewable, instead of falling to the generic
 * non-clickable Title-Case row.
 */
export function chatRunEvent(trace: Trace): ProcessedEvent | null {
  if (trace.event_type === 'response_run') {
    // Dropped, not renamed. It is the agent-completion echo of the answer the
    // llm_response row above already carries IN FULL — this copy is a 280-char
    // preview (light_agent_service._on_agent_completed) — and it was labelled
    // "Final Response" while A2UI composition still runs after it, so it was
    // neither final nor the whole answer. The OTel bridge drops the crew
    // path's equivalent (AgentExecutionCompletedEvent) for the same reason,
    // which is why a crew trace ends at "LLM Response" and chat did not.
    //
    // The row stays in the DB: ChatMode's own step list renders `_run` rows
    // live and on refresh, and that is where a one-line preview belongs.
    return null;
  }
  const toolName = extractToolName(trace);
  // `<tool>_run` names the tool in the event type itself — the light-agent
  // path does not always stamp `extra_data.tool_name`, and falling back to
  // the generic "Tool" would hide a plan behind a nameless row.
  const runTool = trace.event_type.replace(/_run$/, '');
  if (isTodoTool(toolName) || isTodoTool(runTool)) {
    return todoPlanRow(trace);
  }
  // The badge belongs here too. These are the CHAT path's tool rows, and
  // chat is where replay pays off most (re-asking the same question), so a
  // branch that could not render "[cached]" made a working feature look
  // broken — the row said nothing while the record behind it said
  // from_cache: true, 0 ms.
  return { type: 'tool_result', description: `${toolName} (output)${cacheSuffix(trace)}` };
}
