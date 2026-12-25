/**
 * Starting a run from the chat: crews, generated crews, flows, and refinement.
 *
 * Each entry point does the same three things in its own way — build the config,
 * post the user-facing message, then hand the job to the run stream. The
 * variable-detection dialog sits in front of the crew/generated paths, so the
 * pending-execution state it parks a run in lives here too; nothing outside
 * reads it.
 *
 * Extracted from ChatWorkspace, which the JSX only ever needed five handlers
 * from. The pieces live in ./chatExecutionActions: the per-kind run actions
 * (useRunActions), the shared start guard (launchExecution), the request each
 * run sends (runConfigs), refinement (refine, slideEdit) and the parked run
 * (pendingExecution).
 */
import { useState, useCallback } from 'react';
import { useSessionStore } from '../../../app/sessions/sessionStore';
import { useAppStore } from '../store/appStore';
import { refineInChat } from './chatExecutionActions/refine';
import { resumePendingExecution } from './chatExecutionActions/pendingExecution';
import { useCrewActions, useFlowActions, useGeneratedActions } from './chatExecutionActions/useRunActions';
import type { PendingExecution, StartExecutionStream } from './chatExecutionActions/types';

export { resolveMissingVariables, buildRunInputs } from './chatExecutionActions/runInputs';

interface UseChatExecutionActionsArgs {
  /** From useChatRunStream — hands a started job to the SSE/polling pipeline. */
  handleStartExecutionStream: StartExecutionStream;
}

export function useChatExecutionActions({
  handleStartExecutionStream,
}: UseChatExecutionActionsArgs) {
  const addMessage = useSessionStore((s) => s.addMessage);
  const selectedModel = useAppStore((s) => s.selectedModel);

  // Input variables dialog state: a run parked until the user supplies the
  // variables the crew/flow declares. Nothing outside this hook reads it.
  const [pendingExecution, setPendingExecution] = useState<PendingExecution | null>(null);

  const deps = { addMessage, selectedModel, handleStartExecutionStream, setPendingExecution };
  const { doExecuteCrew, handleExecuteCrew } = useCrewActions(deps);
  const { doExecuteGenerated, handleExecuteGenerated } = useGeneratedActions(deps);

  const handleRefine = useCallback(
    (instruction: string) => refineInChat(instruction, { addMessage, doExecuteGenerated, selectedModel }),
    [addMessage, doExecuteGenerated, selectedModel],
  );

  const { doExecuteFlow, handleExecuteFlow } = useFlowActions(deps);

  // --- Inline input-variables prompt (genie-style, in the chat flow) ---
  const handleVariablesSubmit = useCallback(
    (_messageId: string, inputs: Record<string, string>) => {
      const pending = pendingExecution;
      setPendingExecution(null);
      resumePendingExecution(pending, inputs, { doExecuteCrew, doExecuteGenerated, doExecuteFlow }, addMessage);
    },
    [pendingExecution, doExecuteCrew, doExecuteGenerated, doExecuteFlow, addMessage],
  );

  return {
    handleExecuteCrew,
    handleExecuteGenerated,
    handleRefine,
    handleExecuteFlow,
    handleVariablesSubmit,
  };
}
