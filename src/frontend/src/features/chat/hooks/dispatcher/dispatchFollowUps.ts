/**
 * What a dispatch result sets in motion once its answer is in the chat: a
 * generation stream to follow, a crew/flow run to start, or a loaded crew/flow
 * that becomes the session's pending run. One handler per intent.
 */
import { useExecutionStore } from '../../store/executionStore';
import type {
  DispatchResult,
  ExecuteCrewResult,
  ExecuteFlowResult,
  RoutedRunFields,
  StreamingGenerationResult,
} from '../../types/dispatcher';
import { effectiveIntent, GENERATE_INTENTS, type EffectiveIntent } from './dispatchResult';
import type { FlowData, PlanData, UseDispatcherOptions } from './types';

/** The answer lands in the chat before the run it announces starts. */
const RUN_START_DELAY_MS = 300;

export interface FollowUpContext {
  options: UseDispatcherOptions;
  originSessionId: string;
  resultType: string | undefined;
}

type ExecuteResult = ExecuteCrewResult | ExecuteFlowResult;

/**
 * Only a ROUTED run has these: what the router bound from the sentence, and
 * what the publisher declared as required. `/run` and click-to-run pass
 * nothing at all — which is why the run handlers keep their
 * detect-every-placeholder fallback.
 */
function routedFields(exec: ExecuteResult): RoutedRunFields | undefined {
  if (!exec.capability) return undefined;
  return {
    extractedInputs: exec.extracted_inputs,
    inputSchema: exec.input_schema,
    capability: exec.capability,
    request: exec.request,
    referencedAnswer: exec.referenced_answer,
  };
}

/**
 * A conversational capability now holds this chat: follow-ups will stay with
 * it, so say so. Any other run answering CLEARS it — the conversation has
 * moved, and a pill claiming otherwise would be worse than none.
 */
function holdConversation(exec: ExecuteResult): void {
  useExecutionStore
    .getState()
    .setHeldConversation(exec.conversational && exec.capability ? exec.capability : null);
}

function followGenerationStream(gen: unknown, ctx: FollowUpContext): void {
  const genResult = gen as Record<string, unknown>;
  if (genResult.type !== 'streaming') return;
  const { generation_id } = genResult as unknown as StreamingGenerationResult;
  ctx.options.onStartGenerationStream(generation_id, ctx.originSessionId || '');
}

function runExecutedCrew(gen: unknown, ctx: FollowUpContext): void {
  const exec = gen as ExecuteCrewResult;
  holdConversation(exec);
  const { plan } = exec;
  const { onExecuteCrew } = ctx.options;
  if (!plan || !onExecuteCrew) return;
  const routed = routedFields(exec);
  setTimeout(() => {
    onExecuteCrew(plan, routed);
  }, RUN_START_DELAY_MS);
}

function runExecutedFlow(gen: unknown, ctx: FollowUpContext): void {
  const exec = gen as ExecuteFlowResult;
  holdConversation(exec);
  const { flow } = exec;
  const { onExecuteFlow } = ctx.options;
  if (!flow || !onExecuteFlow) return;
  const routed = routedFields(exec);
  setTimeout(() => {
    onExecuteFlow(flow, routed);
  }, RUN_START_DELAY_MS);
}

// A loaded (not run) crew/flow becomes the session's "pending run" so the chat
// submit button executes it (no separate Run button). A load that answered
// with a list of matches has nothing to pend.
function pendLoadedCrew(gen: unknown, ctx: FollowUpContext): void {
  if (ctx.resultType !== 'catalog_load') return;
  const { plan } = gen as { plan?: PlanData };
  if (plan && ctx.options.onCrewLoaded) ctx.options.onCrewLoaded(plan, ctx.originSessionId);
}

function pendLoadedFlow(gen: unknown, ctx: FollowUpContext): void {
  if (ctx.resultType !== 'flow_load') return;
  const { flow } = gen as { flow?: FlowData };
  if (flow && ctx.options.onFlowLoaded) ctx.options.onFlowLoaded(flow, ctx.originSessionId);
}

type FollowUp = (gen: unknown, ctx: FollowUpContext) => void;

const FOLLOW_UPS = new Map<EffectiveIntent, FollowUp>([
  ...GENERATE_INTENTS.map((intent): [EffectiveIntent, FollowUp] => [intent, followGenerationStream]),
  ['execute_crew', runExecutedCrew],
  ['execute_flow', runExecutedFlow],
  ['catalog_load', pendLoadedCrew],
  ['flow_load', pendLoadedFlow],
]);

/**
 * Start whatever the result asks for. Routed results resolve to the
 * execute_* they actually are, so "Use existing" needs no handlers of its own.
 */
export function runDispatchFollowUps(result: DispatchResult, ctx: FollowUpContext): void {
  if (!result.generation_result) return;
  FOLLOW_UPS.get(effectiveIntent(result))?.(result.generation_result, ctx);
}
