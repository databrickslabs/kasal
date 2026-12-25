import type { Node } from 'reactflow';
import { jobExecutionService } from '../../api/execution/JobExecutionService';
import { activeCanvasTab, addReasoningInputs, describeExecutionError } from './executionHelpers';
import { dispatchRunStarted } from './runEvents';
import type { CrewExecutionState, CrewGet, CrewSet } from './types';

/** Debug view of the canvas: how many nodes of each type it holds. */
const countNodeTypes = (nodes: Node[]): Record<string, number> =>
  nodes.reduce((acc: Record<string, number>, node) => {
    const type = node.type || 'unknown';
    acc[type] = (acc[type] || 0) + 1;
    return acc;
  }, {});

/** Debug view of the flow's nodes, as they are sent. */
const logFlowNodes = (nodes: Node[]): void => {
  // Consider all node types as potential flow nodes for execution
  console.log('[FlowExecution] Flow nodes before execution:',
    nodes.map(node => ({
      id: node.id,
      type: node.type,
      data: {
        id: node.data?.id,
        label: node.data?.label,
        flowConfig: node.data?.flowConfig
      }
    }))
  );
};

/** Debug view of the settings the flow is started with. */
const logFlowRunSettings = (model: string, reasoningEnabled: boolean, schemaDetectionEnabled: boolean): void => {
  console.log('[FlowExecution] Executing flow with model:', model);
  console.log('[FlowExecution] Reasoning enabled:', reasoningEnabled);
  console.log('[FlowExecution] Schema detection enabled:', schemaDetectionEnabled);
};

/** Runs a flow: checks it has crew nodes, executes the job and announces the run. */
export const createExecuteFlow = (set: CrewSet, get: CrewGet): CrewExecutionState['executeFlow'] => async (nodes, edges, savedFlowId) => {
  console.log('[CrewExecution] ========== executeFlow CALLED ==========');
  console.log('[CrewExecution] executeFlow - nodes:', nodes);
  console.log('[CrewExecution] executeFlow - edges:', edges);
  console.log('[CrewExecution] executeFlow - savedFlowId:', savedFlowId);

  const { selectedModel, reasoningEnabled, reasoningLLM, reasoningConfig, schemaDetectionEnabled, inputVariables } = get();
  const originTab = activeCanvasTab();
  // The collected values belong to this run only; a later run asks again.
  set({ isExecuting: true, inputVariables: {} });

  try {
    console.log('[FlowExecution] Node types on canvas:', countNodeTypes(nodes));

    // Check for flow nodes (crewNode type)
    if (!nodes.some(node => node.type === 'crewNode')) {
      throw new Error('Flow execution requires at least one crew node on the canvas');
    }

    logFlowNodes(nodes);

    // Prepare additionalInputs with reasoning_llm if enabled.
    // The collected values lead: they become the flow's kickoff inputs, get
    // merged into flow state, and are handed to each crew's kickoff, which is
    // what interpolates `{topic}` in its task text.
    const additionalInputs: Record<string, unknown> = { ...inputVariables, session_id: originTab?.chatSessionId };
    addReasoningInputs(additionalInputs, { reasoningEnabled, reasoningLLM, reasoningConfig });

    logFlowRunSettings(selectedModel, reasoningEnabled, schemaDetectionEnabled);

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

    console.log('[FlowExecution] Job execution response:', response);

    set({
      successMessage: 'Flow executed successfully',
      showSuccess: true,
      jobId: response.job_id
    });

    dispatchRunStarted({
      logPrefix: '[FlowExecution]',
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
