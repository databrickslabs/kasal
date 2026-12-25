/**
 * The per-kind run actions behind useChatExecutionActions: for a saved crew, a
 * generated crew and a flow, the launcher that starts the run (`doExecute*`)
 * and the entry point that first asks for any missing variables
 * (`handleExecute*`).
 */
import { useCallback } from 'react';
import type { PlanData, FlowData } from '../useDispatcher';
import type { GenerationCompleteData, RoutedRunFields } from '../../types/dispatcher';
import { detectVariablesFromGenerated } from '../../../../utils/variableDetector';
import { deriveFlowInputs } from '../../../../utils/flowInputs';
import { useSessionStore } from '../../../../app/sessions/sessionStore';
import { registerResultTransform } from '../../utils/resultTransforms';
import { launchExecution } from './launchExecution';
import { askForVariables } from './pendingExecution';
import { prepareCrewRun, prepareFlowRun, prepareGeneratedRun } from './runConfigs';
import { resolveMissingVariables } from './runInputs';
import type { AddMessage, GeneratedRunOptions, SetPendingExecution, StartExecutionStream } from './types';

export interface RunActionDeps {
  addMessage: AddMessage;
  selectedModel: string | null | undefined;
  handleStartExecutionStream: StartExecutionStream;
  setPendingExecution: SetPendingExecution;
}

export function useCrewActions({
  addMessage, selectedModel, handleStartExecutionStream, setPendingExecution,
}: RunActionDeps) {
  const doExecuteCrew = useCallback(
    async (plan: PlanData, inputs?: Record<string, string>, request?: string, referencedAnswer?: string | null) => {
      // Capture the session ID NOW, before the async createExecution call.
      // If the user switches sessions during the API call, currentSessionId
      // will have changed, but originSessionId preserves the correct owner.
      const originSessionId = useSessionStore.getState().currentSessionId;
      await launchExecution({
        originSessionId,
        addMessage,
        prepare: () => prepareCrewRun({ plan, model: selectedModel, inputs, request, referencedAnswer }),
        onStarted: (jobId) => handleStartExecutionStream(jobId, originSessionId || undefined),
      });
    },
    [addMessage, handleStartExecutionStream, selectedModel],
  );

  const handleExecuteCrew = useCallback(
    async (plan: PlanData, routed?: RoutedRunFields) => {
      const missing = resolveMissingVariables(plan.nodes || [], routed);
      if (missing.length > 0) {
        setPendingExecution({
          type: 'crew',
          plan,
          // What the router already bound survives the detour through the card,
          // so the user is never asked again for something they already said.
          boundInputs: routed?.extractedInputs,
          request: routed?.request,
          referencedAnswer: routed?.referencedAnswer,
        });
        askForVariables(addMessage, 'crew', missing);
        return;
      }
      doExecuteCrew(plan, routed?.extractedInputs, routed?.request, routed?.referencedAnswer);
    },
    [doExecuteCrew, addMessage, setPendingExecution],
  );

  return { doExecuteCrew, handleExecuteCrew };
}

export function useGeneratedActions({
  addMessage, selectedModel, handleStartExecutionStream, setPendingExecution,
}: RunActionDeps) {
  const doExecuteGenerated = useCallback(
    async (data: GenerationCompleteData, spaceId?: string, inputs?: Record<string, string>, opts?: GeneratedRunOptions) => {
      // The run belongs to the session that started it. On auto-run after
      // generation, that's the generation's origin (passed via opts) — NOT the
      // session currently on screen, which the user may have switched to.
      const originSessionId = opts?.originSession || useSessionStore.getState().currentSessionId;
      await launchExecution({
        originSessionId,
        addMessage,
        prepare: () => prepareGeneratedRun({ data, model: selectedModel, spaceId, inputs, originSessionId }),
        onStarted: (jobId) => {
          if (opts?.resultTransform) registerResultTransform(jobId, opts.resultTransform);
          handleStartExecutionStream(jobId, originSessionId || undefined, opts);
        },
      });
    },
    [addMessage, handleStartExecutionStream, selectedModel],
  );

  const handleExecuteGenerated = useCallback(
    async (data: GenerationCompleteData, spaceId?: string, originSession?: string | null) => {
      const vars = detectVariablesFromGenerated(data.agents || [], data.tasks || []);
      if (vars.length > 0) {
        setPendingExecution({ type: 'generated', data, spaceId, originSession });
        askForVariables(addMessage, 'crew', vars);
        return;
      }
      doExecuteGenerated(data, spaceId, undefined, { originSession });
    },
    [doExecuteGenerated, addMessage, setPendingExecution],
  );

  return { doExecuteGenerated, handleExecuteGenerated };
}

export function useFlowActions({
  addMessage, selectedModel, handleStartExecutionStream, setPendingExecution,
}: RunActionDeps) {
  const doExecuteFlow = useCallback(
    async (flow: FlowData, inputs?: Record<string, string>, userMessage?: string, routedCapability?: string) => {
      // Capture the session ID NOW, before the async createExecution call.
      const originSessionId = useSessionStore.getState().currentSessionId;
      await launchExecution({
        originSessionId,
        addMessage,
        prepare: () => prepareFlowRun({
          flow, model: selectedModel, inputs, originSessionId, userMessage, routedCapability,
        }),
        onStarted: (jobId) => handleStartExecutionStream(jobId, originSessionId || undefined),
      });
    },
    [addMessage, handleStartExecutionStream, selectedModel],
  );

  const handleExecuteFlow = useCallback(
    async (flow: FlowData, routed?: RoutedRunFields) => {
      // A flow got NO gate at all until now, unlike the crew path: it ran with
      // whatever its state defaulted to, and a declared input was never asked
      // for because nothing ever looked.
      // Derived differently from a crew: a flow reads most of its inputs in
      // router conditions on EDGES (`state.region == "DACH"`), which are not
      // {placeholders} and which a placeholder scan cannot see.
      const missing = resolveMissingVariables(flow.nodes || [], routed, (nodes) =>
        deriveFlowInputs(nodes, flow.edges || []),
      );
      if (missing.length > 0) {
        setPendingExecution({
          type: 'flow',
          flow,
          boundInputs: routed?.extractedInputs,
          capability: routed?.capability,
          request: routed?.request,
          referencedAnswer: routed?.referencedAnswer,
        });
        askForVariables(addMessage, 'flow', missing);
        return;
      }
      doExecuteFlow(flow, routed?.extractedInputs, routed?.request, routed?.capability);
    },
    [doExecuteFlow, addMessage, setPendingExecution],
  );

  return { doExecuteFlow, handleExecuteFlow };
}
