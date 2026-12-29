/**
 * Plan rows: the agent's plan, whether it arrived as the engine's
 * `plan_updated` event or as a `todo` tool call on either path.
 */

import type { Trace } from '../../../../types/execution/trace';
import { extractExtraData } from './traceFields';
import type { EventProcessorRegistry, ProcessedEvent } from './traceEventTypes';
import { extractPlanItems, type PlanItem } from './plan';

/**
 * The one line a plan update earns: how far along it is, and which step is
 * running now.
 *
 * Progress is the only thing the row knows that the rows around it do not —
 * "Plan Updated" (the generic Title-Case fallback) said nothing the `todo` call
 * beside it did not already say, which is why it read as noise.
 */
export function planRowDescription(
  items: PlanItem[],
  total?: number,
  completed?: number,
): string {
  const t = total ?? items.length;
  const done = completed ?? items.filter((i) => i.status === 'completed').length;
  if (!t) return 'Plan Updated';

  let description = `Plan — ${done}/${t} done`;
  const current = items.find((i) => i.status === 'in_progress');
  if (current) {
    const step = current.label || current.content;
    description += ` · now: ${step.length > 60 ? `${step.slice(0, 59)}…` : step}`;
  }
  return description;
}

/** The `todo` tool by any of the names the two paths give it. */
export function isTodoTool(toolName: string): boolean {
  return toolName.toLowerCase().replace(/[_\s-]/g, '') === 'todo';
}

/**
 * The plan a `todo` call carries, wherever this path put it.
 *
 * The crew/OTel path stamps `extra_data.tool_args`; the light-agent path writes
 * the same JSON under `output.input`. Reading only the first is why a chat run
 * showed a bare "todo" / "todo (output)" pair instead of its plan.
 */
function todoPlanItems(trace: Trace): PlanItem[] | null {
  const fromArgs = extractPlanItems(trace.output);
  if (fromArgs) return fromArgs;
  const output = trace.output as Record<string, unknown> | undefined;
  const input = output?.input;
  if (typeof input === 'string' && input.includes('todos')) {
    return extractPlanItems({ extra_data: { tool_args: input } });
  }
  return null;
}

/** A `todo` call drawn as the plan it wrote, not as a bare tool row. */
export function todoPlanRow(trace: Trace): ProcessedEvent {
  return { type: 'plan_updated', description: planRowDescription(todoPlanItems(trace) ?? []) };
}

export const PLAN_EVENT_PROCESSORS: EventProcessorRegistry = {
  // The agent's plan for the task. The engine emits one of these beside every
  // `todo` tool call, so the row has to earn its place: "Plan Updated" (the
  // generic Title-Case fallback) says nothing the `todo` row above it does not,
  // which is why it read as noise. Progress is the one thing only this row
  // knows — how far along the plan is, and which step is running now.
  plan_updated: (trace: Trace): ProcessedEvent => {
    const extra = extractExtraData(trace);
    const num = (name: string): number | undefined =>
      typeof extra?.[name] === 'number' ? (extra[name] as number) : undefined;

    // Counts come off the event when the bridge stamped them; deriving from the
    // items keeps the row honest for a plan that arrived as JSON only.
    const items = extractPlanItems(trace.output) ?? [];
    return {
      type: 'plan_updated',
      description: planRowDescription(items, num('plan_total'), num('plan_completed')),
    };
  },
};
