/**
 * Parking a run behind the inline input-variables prompt, and resuming it once
 * the user supplies what was missing.
 */
import type { PlanData, FlowData } from '../useDispatcher';
import type { GenerationCompleteData } from '../../types/dispatcher';
import type { DetectedVariable } from '../../../../utils/variableDetector';
import type { AddMessage, PendingExecution, RunLaunchers } from './types';

/** Post the inline input-variables prompt (genie-style, in the chat flow). */
export function askForVariables(
  addMessage: AddMessage,
  subject: 'crew' | 'flow',
  variables: DetectedVariable[],
): void {
  addMessage('assistant', `This ${subject} needs input variables before it can run.`, {
    resultType: 'input_variables',
    resultData: { variables },
  });
}

type Resume = (pending: PendingExecution, inputs: Record<string, string>, run: RunLaunchers) => void;

/**
 * Anything the router bound comes FIRST, so a value the user typed into the
 * card wins on a key collision — they are looking at the field.
 */
const withBound = (pending: PendingExecution, inputs: Record<string, string>) =>
  ({ ...(pending.boundInputs ?? {}), ...inputs });

const RESUME: Record<PendingExecution['type'], Resume> = {
  flow: (pending, inputs, run) => {
    run.doExecuteFlow(pending.flow as FlowData, withBound(pending, inputs), pending.request, pending.capability);
  },
  crew: (pending, inputs, run) => {
    run.doExecuteCrew(pending.plan as PlanData, withBound(pending, inputs), pending.request, pending.referencedAnswer);
  },
  generated: (pending, inputs, run) => {
    run.doExecuteGenerated(pending.data as GenerationCompleteData, pending.spaceId, inputs, {
      originSession: pending.originSession,
    });
  },
};

/**
 * Start a parked run with the variables the user just supplied. Without a
 * parked run the prompt outlived it (e.g. page reload) — ask for a re-run.
 */
export function resumePendingExecution(
  pending: PendingExecution | null,
  inputs: Record<string, string>,
  run: RunLaunchers,
  addMessage: AddMessage,
): void {
  if (!pending) {
    addMessage('assistant', 'This run prompt has expired — start the run again to use these variables.');
    return;
  }
  RESUME[pending.type](pending, inputs, run);
}
