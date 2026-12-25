import type { Node } from 'reactflow';
import { jobExecutionService } from '../../api/execution/JobExecutionService';
import { activeCanvasTab, addManagerLLMInput, addReasoningInputs, describeExecutionError } from './executionHelpers';
import { dispatchRunStarted } from './runEvents';
import { refreshCrewRunNodes } from './refreshCrewNodes';
import type { CrewExecutionState, CrewGet, CrewSet } from './types';

const assertCrewNodes = (nodes: Node[]): void => {
  const hasAgentNodes = nodes.some(node => node.type === 'agentNode');
  const hasTaskNodes = nodes.some(node => node.type === 'taskNode');
  if (!hasAgentNodes || !hasTaskNodes) {
    throw new Error('Crew execution requires at least one agent and one task node');
  }
};

/** Shows a failed crew start in the error dialog and tells the chat panel. */
const reportCrewFailure = (set: CrewSet, error: unknown): void => {
  console.error('[CrewExecution] Error executing crew:', error);
  const errorMessage = describeExecutionError(error, 'Failed to execute crew');
  set({
    errorMessage,
    showError: true
  });

  // Dispatch error event for chat panel to handle
  const errorEvent = new CustomEvent('executionError', {
    detail: {
      message: errorMessage,
      type: 'crew'
    }
  });
  console.log('[CrewExecution] Dispatching executionError event:', errorEvent.detail);
  window.dispatchEvent(errorEvent);
};

/** Runs a crew: refreshes its nodes, executes the job and announces the run. */
export const createExecuteCrew = (set: CrewSet, get: CrewGet): CrewExecutionState['executeCrew'] => async (nodes, edges) => {
  console.log('[CrewExecution] ========== executeCrew CALLED ==========');
  console.log('[CrewExecution] executeCrew - nodes:', nodes);
  console.log('[CrewExecution] executeCrew - edges:', edges);

  const { selectedModel, reasoningEnabled, reasoningLLM, reasoningConfig, schemaDetectionEnabled, inputVariables, processType, managerLLM } = get();
  const originTab = activeCanvasTab();
  // The collected values belong to this run only; a later run asks again.
  set({ isExecuting: true, inputVariables: {} });

  try {
    assertCrewNodes(nodes);
    const refreshedNodes = await refreshCrewRunNodes(nodes);

    // Prepare additionalInputs with reasoning_llm, process type, and manager_llm
    const additionalInputs: Record<string, unknown> = {
      execution_effort: reasoningConfig.execution_effort,
      ...inputVariables,
      process: processType,
      session_id: originTab?.chatSessionId,
    };
    addReasoningInputs(additionalInputs, { reasoningEnabled, reasoningLLM, reasoningConfig });
    addManagerLLMInput(additionalInputs, processType, managerLLM);

    console.log('[CrewExecution] Executing with inputs:', additionalInputs);

    // The tab's saved crew, when it has one. Recorded on the execution so a
    // resume from the history table can rebuild from the crew as it is NOW
    // rather than replaying the task text frozen into this run.
    const savedCrewId = originTab?.savedCrewId || undefined;

    const response = await jobExecutionService.executeJob(
      refreshedNodes,
      edges,
      selectedModel,
      'crew',
      additionalInputs,
      schemaDetectionEnabled,
      reasoningEnabled,
      undefined,
      savedCrewId,
    );

    console.log('[CrewExecution] Job execution response:', response);

    set({
      successMessage: 'Crew executed successfully',
      showSuccess: true,
      jobId: response.job_id
    });

    // Open Execution History panel automatically when crew is executed
    window.dispatchEvent(new CustomEvent('openExecutionHistory'));
    dispatchRunStarted({
      logPrefix: '[CrewExecution]',
      response,
      fallbackName: () => `Crew Execution (${new Date().toLocaleTimeString()})`,
    });
    return response;
  } catch (error) {
    reportCrewFailure(set, error);
    return null;
  } finally {
    set({ isExecuting: false });
  }
};
