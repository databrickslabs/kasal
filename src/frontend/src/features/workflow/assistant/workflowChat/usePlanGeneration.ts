import { useEffect, type MutableRefObject } from 'react';
import type { DispatchResult } from '../../../../api/execution/DispatcherService';
import { resumePlanGeneration, consumePlanGeneration, type PlanGeneration } from '../store/planGenerationStore';
import type { ChatMessage, WorkflowChatProps } from '../types';
import type { SaveChatMessage, SetChatMessages } from './builderMessages';

type PlanActivity = { jobId: string; createdAt: string }[];
export type PlanResultApplier = MutableRefObject<(result: DispatchResult) => Promise<void>>;

/**
 * A saved job link outlives both the observer and transcript loading. Restore
 * missing anchors so returning to a session never loses its durable trace.
 */
export function usePlanActivityAnchors(planActivity: PlanActivity | undefined, setMessages: SetChatMessages) {
  useEffect(() => {
    if (!planActivity?.length) return;
    setMessages(previous => {
      const linked = new Set(previous.map(message => message.jobId));
      const missing: ChatMessage[] = planActivity.filter(item => !linked.has(item.jobId)).map(item => ({
        id: `generation-trace-${item.jobId}`, type: 'trace', jobId: item.jobId,
        content: 'Design activity', timestamp: new Date(item.createdAt),
      }));
      return missing.length ? [...previous, ...missing] : previous;
    });
  }, [planActivity, setMessages]);
}

interface PlanRequestSyncOptions {
  builderMode: NonNullable<WorkflowChatProps['builderMode']>;
  providedChatSessionId?: string;
  sessionId: string;
  generationKey: string;
  planRequest?: PlanGeneration;
  setIsLoading: (isLoading: boolean) => void;
  setGenerationId: (generationId: string | null) => void;
  applyPlanResult: PlanResultApplier;
  setMessages: SetChatMessages;
  saveMessageToBackend: SaveChatMessage;
}

/** Applies a finished plan once, or reports why it failed. */
function settlePlanRequest(planRequest: PlanGeneration, generationKey: string, apply: PlanResultApplier['current'],
  report: (message: ChatMessage) => void) {
  if (planRequest.status === 'complete' && planRequest.result) {
    consumePlanGeneration(generationKey, planRequest.token);
    void apply(planRequest.result).catch(error => {
      report({ id: `plan-apply-${planRequest.token}`, type: 'assistant', content: `Could not apply the generated plan: ${error instanceof Error ? error.message : 'Please try again.'}`, timestamp: new Date() });
    });
  } else if (planRequest.status === 'failed') {
    consumePlanGeneration(generationKey, planRequest.token);
    report({ id: `plan-error-${planRequest.token}`, type: 'assistant', content: planRequest.error || 'Plan generation failed. Please try again.', timestamp: new Date() });
  }
}

/**
 * The request belongs to the session. Only its current view consumes the
 * completed result, so another canvas can never receive these nodes.
 */
export function usePlanRequestSync(options: PlanRequestSyncOptions) {
  const { builderMode, providedChatSessionId, sessionId, generationKey, planRequest, setIsLoading, setGenerationId,
    applyPlanResult, setMessages, saveMessageToBackend } = options;
  useEffect(() => {
    if (builderMode !== 'crew' || (providedChatSessionId && sessionId !== providedChatSessionId)) return;
    if (!planRequest) { setIsLoading(false); return; }
    resumePlanGeneration(generationKey);
    setIsLoading(planRequest.status === 'running' || planRequest.status === 'paused');
    setGenerationId(planRequest.status === 'running' ? planRequest.jobId || null : null);
    settlePlanRequest(planRequest, generationKey, applyPlanResult.current, message => {
      setMessages(prev => [...prev, message]);
      void saveMessageToBackend(message);
    });
  }, [generationKey, planRequest, builderMode, sessionId, providedChatSessionId, setMessages, saveMessageToBackend,
    setIsLoading, setGenerationId, applyPlanResult]);
}
