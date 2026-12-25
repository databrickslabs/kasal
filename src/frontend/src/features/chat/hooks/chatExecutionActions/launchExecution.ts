/**
 * The one way a chat run starts: mark the chat busy, build the request, post
 * it, then hand the job on — or say why it did not start.
 *
 * Crew, generated-crew and flow runs differ only in the request they build;
 * everything around it (loading flag, model-selection step, missing job id,
 * failure) is the same, so it lives here once.
 */
import { createExecution } from '../../api/executions';
import { useSessionStore } from '../../../../app/sessions/sessionStore';
import { useExecutionStore } from '../../store/executionStore';
import { postModelSelection } from '../../utils/modelSelectionStep';
import type { AddMessage } from './types';

/** What `createExecution` takes: a crew or a flow run config. */
export type RunRequest = Parameters<typeof createExecution>[0];

export interface LaunchRequest {
  /** The session that owns the run; a start failure is reported there. */
  originSessionId: string | null;
  addMessage: AddMessage;
  /**
   * Sets the run's context and builds its config. Runs inside the guard, so
   * anything it throws is reported like a failed start.
   */
  prepare: () => RunRequest;
  /** Hands the started job on (normally to the run stream). */
  onStarted: (jobId: string) => void;
}

/**
 * Post a start failure to the session that started the run.
 *
 * `addMessage` writes to the session on SCREEN. The user can switch sessions
 * while `createExecution` is in flight (or an auto-run can start for a
 * generation whose session is no longer open), and the failure then belongs
 * to the run's own session, not the one they moved to.
 */
export function reportToOwner(addMessage: AddMessage, ownerSessionId: string | null, content: string): void {
  const session = useSessionStore.getState();
  if (ownerSessionId && ownerSessionId !== session.currentSessionId) {
    session.addMessageToTargetSession(ownerSessionId, 'assistant', content);
    return;
  }
  addMessage('assistant', content);
}

function abandonLaunch(request: LaunchRequest, content: string): void {
  reportToOwner(request.addMessage, request.originSessionId, content);
  const execStore = useExecutionStore.getState();
  execStore.setExecutionContext(null);
  execStore.setIsLoading(false);
}

export async function launchExecution(request: LaunchRequest): Promise<void> {
  useExecutionStore.getState().setIsLoading(true);
  try {
    const execution = await createExecution(request.prepare());
    postModelSelection(execution.model_selection, request.originSessionId);
    const jobId = execution.job_id || execution.execution_id;
    if (jobId) {
      request.onStarted(jobId);
      return;
    }
    abandonLaunch(request, 'Execution started but no job ID was returned.');
  } catch (error) {
    const errMsg = error instanceof Error ? error.message : 'Failed to start execution';
    abandonLaunch(request, `Execution failed: ${errMsg}`);
  }
}
