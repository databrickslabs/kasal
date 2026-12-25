import { jobExecutionService } from '../../api/execution/JobExecutionService';
import { activeCanvasTab, addReasoningInputs, describeExecutionError } from './executionHelpers';
import { dispatchRunStarted } from './runEvents';
import type { CrewExecutionState, CrewGet, CrewSet } from './types';

/** Runs a flow: checks it has crew nodes, executes the job and announces the run. */
export const createExecuteFlow = (set: CrewSet, get: CrewGet): CrewExecutionState['executeFlow'] => async (nodes, edges, savedFlowId) => {

  const { selectedModel, reasoningEnabled, reasoningLLM, reasoningConfig, schemaDetectionEnabled, inputVariables } = get();
  const originTab = activeCanvasTab();
  // The collected values belong to this run only; a later run asks again.
  set({ isExecuting: true, inputVariables: {} });

  try {

    // Check for flow nodes (crewNode type)
    if (!nodes.some(node => node.type === 'crewNode')) {
      throw new Error('Flow execution requires at least one crew node on the canvas');
    }

    // Prepare additionalInputs with reasoning_llm if enabled.
    // The collected values lead: they become the flow's kickoff inputs, get
    // merged into flow state, and are handed to each crew's kickoff, which is
    // what interpolates `{topic}` in its task text.
    const additionalInputs: Record<string, unknown> = { ...inputVariables, session_id: originTab?.chatSessionId };
    addReasoningInputs(additionalInputs, { reasoningEnabled, reasoningLLM, reasoningConfig });

    const response = await jobExecutionService.executeJob(
      nodes,
      edges,
      selectedModel,
      'flow',
      additionalInputs,
      schemaDetectionEnabled,
      reasoningEnabled,
      savedFlowId,
      undefined,
    );


    set({
      successMessage: 'Flow executed successfully',
      showSuccess: true,
      jobId: response.job_id
    });

    dispatchRunStarted({
      response,
      fallbackName: () => `Flow Execution (${new Date().toLocaleTimeString()})`,
      extraDetail: { isFlow: true }, // Flag to indicate this is a flow execution
    });
    return response;
  } catch (error) {
    console.error('[FlowExecution] Error executing flow:', error);
    set({
      errorMessage: describeExecutionError(error, 'Failed to execute flow'),
      showError: true
    });
    return null;
  } finally {
    set({ isExecuting: false });
  }
};
