/** Types shared by the chat's execution actions (see useChatExecutionActions). */
import type { Dispatch, SetStateAction } from 'react';
import type { useSessionStore } from '../../../../app/sessions/sessionStore';
import type { PlanData, FlowData } from '../useDispatcher';
import type { GenerationCompleteData } from '../../types/dispatcher';

/** The session store's `addMessage` (posts to the session on screen). */
export type AddMessage = ReturnType<typeof useSessionStore.getState>['addMessage'];

/** From useChatRunStream — hands a started job to the SSE/polling pipeline. */
export type StartExecutionStream = (
  jobId: string,
  ownerSessionId?: string,
  opts?: { preservePreview?: boolean },
) => void;

/** A run parked until the user supplies the variables the crew/flow declares. */
export interface PendingExecution {
  type: 'crew' | 'generated' | 'flow';
  plan?: PlanData;
  flow?: FlowData;
  data?: GenerationCompleteData;
  spaceId?: string;
  originSession?: string | null;
  /**
   * Values the router already bound from the user's prompt. Held here so a
   * routed run that stops to ask for ONE missing field does not lose the
   * three it already had — the card only ever collects what was missing.
   */
  boundInputs?: Record<string, string>;
  /** The routed capability, carried across the input-variables prompt. */
  capability?: string;
  /** The prompt that selected this capability — see doExecuteCrew. */
  request?: string;
  /** The earlier answer this run works from — see doExecuteCrew. */
  referencedAnswer?: string | null;
}

export type SetPendingExecution = Dispatch<SetStateAction<PendingExecution | null>>;

export interface GeneratedRunOptions {
  preservePreview?: boolean;
  originSession?: string | null;
  /** Turns the run's final text into what the chat should show (see utils/resultTransforms). */
  resultTransform?: (text: string) => string;
}

/** The three ways a chat run starts once nothing is left to ask for. */
export interface RunLaunchers {
  doExecuteCrew: (
    plan: PlanData,
    inputs?: Record<string, string>,
    request?: string,
    referencedAnswer?: string | null,
  ) => Promise<void>;
  doExecuteGenerated: (
    data: GenerationCompleteData,
    spaceId?: string,
    inputs?: Record<string, string>,
    opts?: GeneratedRunOptions,
  ) => Promise<void>;
  doExecuteFlow: (
    flow: FlowData,
    inputs?: Record<string, string>,
    userMessage?: string,
    routedCapability?: string,
  ) => Promise<void>;
}
