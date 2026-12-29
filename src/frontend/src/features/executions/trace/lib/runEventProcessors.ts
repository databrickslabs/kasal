/**
 * Run lifecycle rows: agents, tasks, crews and flows, human input, guardrails,
 * and the A2UI surface composed from the answer.
 */

import type { Trace } from '../../../../types/execution/trace';
import { extractExtraData, extractOutputStr, parseTraceMetadata } from './traceFields';
import type { EventProcessorRegistry, ProcessedEvent } from './traceEventTypes';

/** `text` cut to `max` characters, ending in "..." when it was longer. */
function truncate(text: string, max: number): string {
  return text.length > max ? text.substring(0, max - 3) + '...' : text;
}

/** Why a task failed: its recorded error, else the text after "failed:" in its output. */
function taskFailedMessage(trace: Trace): string {
  const metadata = parseTraceMetadata(trace);
  const extra = extractExtraData(trace);
  const error = (metadata?.error as string) || (extra?.error as string);
  if (error) {
    return truncate(error, 120);
  }
  if (!trace.output) {
    return 'Task Failed';
  }
  const outputStr = extractOutputStr(trace);
  const failedPart = outputStr.includes('failed:')
    ? outputStr.split('failed:')[1]?.trim()
    : '';
  return failedPart || 'Task Failed';
}

/** A guardrail row: whether it passed, and which guardrail ran when it is named. */
function guardrailDescription(guardrailName: string, success: unknown): string {
  if (success === true) {
    return guardrailName ? `Guardrail Passed: ${guardrailName}` : 'Guardrail Passed';
  }
  if (success === false) {
    return guardrailName ? `Guardrail Failed: ${guardrailName}` : 'Guardrail Failed';
  }
  return guardrailName ? `Guardrail: ${guardrailName}` : 'LLM Guardrail Check';
}

// Named so the gate is readable at a glance in the timeline; the full
// sentence is on the row's `reason`, in the output dialog.
const A2UI_SKIP_LABEL: Record<string, string> = {
  disabled: 'A2UI disabled for this workspace',
  no_text: 'no answer text to render',
  no_rich_intent: 'no rich surface implied',
  composer_unavailable: 'composer LLM unavailable',
  compose_failed: 'composer failed',
  conversation_fallback: 'composer returned prose',
  no_data_component: 'surface had no data component',
};

/** A composed surface's row: its kind and how many components it has. */
function a2uiComposedDescription(kind: unknown, components: unknown): string {
  let description = kind ? `A2UI Surface — ${kind}` : 'A2UI Surface';
  if (typeof components === 'number') {
    description += ` (${components} component${components === 1 ? '' : 's'})`;
  }
  return description;
}

export const RUN_EVENT_PROCESSORS: EventProcessorRegistry = {
  // Agent Execution — all are instrumentor container spans; real events use specific types
  agent_execution: (): ProcessedEvent | null => null,

  // Agent Step — same as agent_execution, instrumentor container
  agent_step: (): ProcessedEvent | null => null,

  // Task Started - skip.
  // It rendered "Starting: <task description>", which is the task header's own
  // text repeated one line below it, and it carries no output to open. The header
  // already names the task and shows its start offset, so the row was pure
  // duplication. (Same treatment as memory_write_started below.)
  task_started: (): ProcessedEvent | null => null,

  // Task Completed. Labelled without echoing the description — the row sits
  // under the task header that already shows it. Kept (unlike task_started)
  // because this row carries the task OUTPUT and is clickable.
  task_completed: (): ProcessedEvent => {
    return { type: 'task_complete', description: 'Task Completed' };
  },

  // Task Failed
  task_failed: (trace: Trace): ProcessedEvent => {
    return { type: 'task_failed', description: taskFailedMessage(trace) };
  },

  // LLM Guardrail
  llm_guardrail: (trace: Trace): ProcessedEvent => {
    const metadata = parseTraceMetadata(trace);
    const extra = extractExtraData(trace);
    const success = metadata?.success ?? extra?.success;
    const guardrailName = (metadata?.guardrail as string) || (extra?.guardrail as string) || '';
    return { type: 'guardrail', description: guardrailDescription(guardrailName, success) };
  },

  // Guardrail Started - skip
  guardrail_started: (): ProcessedEvent | null => null,

  // Flow Created
  flow_created: (): ProcessedEvent => {
    return { type: 'flow_created', description: 'Flow Created' };
  },

  // HITL Feedback Requested
  hitl_feedback_requested: (trace: Trace): ProcessedEvent => {
    const metadata = parseTraceMetadata(trace);
    const message = metadata?.message as string | undefined;
    const description = message
      ? `Human Input: ${truncate(message, 60)}`
      : 'Human Feedback Requested';
    return { type: 'hitl_request', description };
  },

  // HITL Feedback Received
  hitl_feedback_received: (trace: Trace): ProcessedEvent => {
    const metadata = parseTraceMetadata(trace);
    const outcome = metadata?.outcome as string | undefined;
    const description = outcome
      ? `Human Feedback: ${outcome}`
      : 'Human Feedback Received';
    return { type: 'hitl_response', description };
  },

  // Flow Execution Failed — flow-level error (timeout, configuration, etc.)
  flow_execution_failed: (trace: Trace): ProcessedEvent => {
    const metadata = parseTraceMetadata(trace);
    const extra = extractExtraData(trace);
    const output = trace.output && typeof trace.output === 'object'
      ? (trace.output as Record<string, unknown>)
      : null;
    const error = (metadata?.error as string) || (extra?.error as string) || (output?.content as string);
    return { type: 'error', description: error ? truncate(error, 200) : 'Flow execution failed' };
  },

  // A2UI surface composition. Recorded for EVERY outcome, so the row must say
  // which one: a skipped surface is the case people actually ask about ("why did
  // I not get a presentation?"), and every skip used to be silent.
  a2ui_surface: (trace: Trace): ProcessedEvent => {
    const metadata = parseTraceMetadata(trace);
    const extra = extractExtraData(trace);
    const field = (name: string): unknown => metadata?.[name] ?? extra?.[name];

    const outcome = String(field('outcome') || 'composed');

    // Composition is a real LLM round-trip (often several) — carry its measured
    // time so the row does not read as 0 ms, which is what a single-row group
    // derives from timestamps alone.
    const rawDuration = field('duration_ms');
    const durationMs = typeof rawDuration === 'number' ? rawDuration : undefined;

    if (outcome === 'composed') {
      const description = a2uiComposedDescription(field('surface_kind'), field('component_count'));
      return { type: 'a2ui_surface', description, durationMs };
    }
    return {
      type: 'a2ui_skipped',
      description: `A2UI Skipped — ${A2UI_SKIP_LABEL[outcome] || outcome}`,
      durationMs,
    };
  },

  // Crew Execution (instrumentor root span) — skip, bridge handles crew_started/completed
  crew_execution: (): ProcessedEvent | null => {
    return null;
  },
};
