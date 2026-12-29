/**
 * Registry-based trace event processing system
 * Replaces 490-line if/else chain with maintainable, extensible registry pattern
 *
 * This module is the entry point: it assembles the registry from one module per
 * event family and decides the row for an event type the registry does not
 * name. The families are LLM (`llmEventProcessors`), tools and MCP
 * (`toolEventProcessors`), memory and knowledge (`memoryEventProcessors`), the
 * run lifecycle (`runEventProcessors`) and plans (`tracePlanRow`); the field
 * readers they share are in `traceFields`.
 */

import type { Trace } from '../../../../types/execution/trace';
import { LLM_EVENT_PROCESSORS } from './llmEventProcessors';
import { MEMORY_EVENT_PROCESSORS } from './memoryEventProcessors';
import { RUN_EVENT_PROCESSORS } from './runEventProcessors';
import { chatRunEvent, TOOL_EVENT_PROCESSORS } from './toolEventProcessors';
import type { EventProcessorRegistry, ProcessedEvent } from './traceEventTypes';
import { PLAN_EVENT_PROCESSORS } from './tracePlanRow';

export {
  extractExtraData,
  extractOutputForDisplay,
  isFromCache,
  parseTraceMetadata,
} from './traceFields';

// ============================================================================
// Event Processors Registry
// ============================================================================

export const EVENT_PROCESSORS: EventProcessorRegistry = {
  ...LLM_EVENT_PROCESSORS,
  ...TOOL_EVENT_PROCESSORS,
  ...MEMORY_EVENT_PROCESSORS,
  ...RUN_EVENT_PROCESSORS,
  ...PLAN_EVENT_PROCESSORS,
};

// ============================================================================
// Process Trace Event Function
// ============================================================================

/**
 * Process a trace event using the registry
 * Returns null if event should be filtered out
 */
export function processTraceEvent(trace: Trace): ProcessedEvent | null {
  const processor = EVENT_PROCESSORS[trace.event_type];
  if (processor) {
    return processor(trace);
  }

  // Light-agent (chat) path: `<tool>_run` and `response_run` rows.
  if (trace.event_type.endsWith('_run')) {
    return chatRunEvent(trace);
  }

  // Default: convert event_type to Title Case
  const readableDesc = trace.event_type
    .replace(/_/g, ' ')
    .replace(/\b\w/g, (l) => l.toUpperCase());

  return { type: trace.event_type, description: readableDesc };
}

// ============================================================================
// Icon Configuration
// ============================================================================

export const CLICKABLE_TYPES = new Set([
  'llm',
  'llm_request',
  'llm_response',
  'agent_complete',
  'agent_output',
  'tool_result',
  'task_complete',
  'memory_operation',
  'memory_write',
  'memory_retrieval',
  'tool_usage',
  'knowledge_operation',
  'agent_execution',
  'guardrail',
  'mcp_tool',
  'mcp_tool_result',
  'hitl_request',
  'hitl_response',
  'tool_error',
  'task_failed',
  'flow_execution_failed',
  'memory_context',
  'memory_backend_error',
  'context_compaction',
  'a2ui_surface',
  'a2ui_skipped',
  // Opens the checklist (TracePlanView). It was NOT clickable before, so the
  // full plan was reachable only through the `todo` tool row's Python-repr
  // arguments — the one place the plan is already clean JSON was the one place
  // you could not open.
  'plan_updated',
]);

/**
 * Determine if an event is clickable
 */
export function isEventClickable(eventType: string, hasOutput: boolean): boolean {
  if (!hasOutput) return false;
  if (CLICKABLE_TYPES.has(eventType)) return true;

  // Also check partial matches for extensibility
  return (
    eventType.includes('memory') ||
    eventType.includes('tool') ||
    eventType.includes('knowledge') ||
    eventType.includes('guardrail')
  );
}
