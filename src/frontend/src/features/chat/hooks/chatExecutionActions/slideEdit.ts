/**
 * A one-slide edit: one generation call sized to one slide — not a crew run.
 *
 * It shows as a generation: the "Thinking" container with the edit as its live
 * step, which carries the run's id once the call returns so the trace (the LLM
 * call) opens from the activity. Routed to the session that asked, so switching
 * sessions mid-edit posts nothing elsewhere.
 */
import { DeckService } from '../../../../api/chat/DeckService';
import { useSessionStore } from '../../../../app/sessions/sessionStore';
import { useExecutionStore } from '../../store/executionStore';
import { concreteModel } from '../../utils/autoModel';
import { fenceDeck } from '../../utils/htmlDeck';
import type { SlideEditPlan } from '../../utils/slideRefine';
import type { AddMessage } from './types';

/** A slide edit that needs the model (structural edits are `instant`). */
export type SlideCallPlan = Extract<SlideEditPlan, { kind: 'call' }>;

type MessageExtra = Parameters<AddMessage>[2];

/** Shorten an instruction for an activity sublabel. */
export const clipInstruction = (t: string) => (t.length > 80 ? `${t.slice(0, 77)}…` : t);

/** Posting and updating messages in the session that asked for the edit. */
function ownerChannel(owner: string | undefined) {
  const sessionStore = useSessionStore.getState();
  const post = (content: string, extra?: MessageExtra) =>
    owner
      ? sessionStore.addMessageToTargetSession(owner, 'assistant', content, extra)
      : sessionStore.addMessage('assistant', content, extra);
  const update = (stepId: string, resultData: unknown, executionId?: string) => {
    const updates = { resultType: 'trace', resultData, ...(executionId ? { executionId } : {}) };
    if (owner) sessionStore.updateMessageInTargetSession(owner, stepId, updates);
    else sessionStore.updateMessage(stepId, updates);
  };
  return { post, update };
}

/** The reason an edit failed: the API's `detail` when it sent one. */
export function slideEditError(error: unknown): string {
  const detail = (error as { response?: { data?: { detail?: unknown } } })?.response?.data?.detail;
  if (typeof detail === 'string') return detail;
  return error instanceof Error ? error.message : 'The edit failed';
}

/** The live step while the call runs: the edit, the instruction and the model. */
function runningStep(plan: SlideCallPlan, instruction: string, model: string | undefined, timestamp: number) {
  const sublabel = model ? `${clipInstruction(instruction)} · ${model}` : clipInstruction(instruction);
  return { kind: 'tool_call', label: plan.summary, sublabel, source: 'refine', timestamp };
}

function doneStep(plan: SlideCallPlan, resolvedModel: string | null | undefined, startedAt: number) {
  return {
    kind: 'tool_result',
    label: plan.done,
    sublabel: [resolvedModel, 'Agent run'].filter(Boolean).join(' · '),
    durationMs: Math.max(0, Date.now() - startedAt),
    source: 'refine',
    timestamp: Date.now(),
  };
}

function failedStep(plan: SlideCallPlan, errMsg: string, startedAt: number) {
  return {
    kind: 'event',
    label: `⚠ ${clipInstruction(`Could not ${plan.summary.toLowerCase()}: ${errMsg}`)}`,
    detail: errMsg,
    durationMs: Math.max(0, Date.now() - startedAt),
    source: 'refine',
    timestamp: Date.now(),
  };
}

/**
 * Run a model slide edit and post the spliced deck (or why it failed) to the
 * session that asked. A slide edit is one direct model call that does not
 * resolve Auto, so only a concrete model is sent.
 */
export async function runSlideCall(
  plan: SlideCallPlan,
  instruction: string,
  selectedModel: string | null | undefined,
): Promise<void> {
  const owner = useSessionStore.getState().currentSessionId || undefined;
  const { post, update } = ownerChannel(owner);
  const model = concreteModel(selectedModel);
  const startedAt = Date.now();
  useExecutionStore.getState().startGeneration(owner);
  const running = runningStep(plan, instruction, model, Date.now());
  const stepId = post('', { resultType: 'trace', resultData: running });
  try {
    // The run id arrives once the call is accepted: attach it to the same step.
    const res = await DeckService.refineSlide({ ...plan.request, model: model || null }, (id) => {
      update(stepId, { ...running, timestamp: startedAt }, id);
    });
    if (!res.section) throw new Error(res.error || 'The model did not return a slide.');
    update(stepId, doneStep(plan, res.model, startedAt), res.job_id || undefined);
    post(fenceDeck(plan.apply(res.section)));
  } catch (error) {
    const errMsg = slideEditError(error);
    update(stepId, failedStep(plan, errMsg, startedAt));
    post(`Could not ${plan.summary.toLowerCase()}: ${errMsg}`);
  } finally {
    useExecutionStore.getState().completeGeneration(owner);
  }
}
