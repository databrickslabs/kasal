import type { Node } from 'reactflow';
import { jobExecutionService } from '../../api/execution/JobExecutionService';
import { useBuilderCanvasStore } from '../../app/sessions/builderCanvasStore';
import { addManagerLLMInput, addReasoningInputs } from './executionHelpers';
import { dispatchRunStarted } from './runEvents';
import { refreshTabAgentNodes, refreshTabTaskNodes } from './refreshTabNodes';
import type { CrewExecutionState, CrewGet, CrewSet, ExecutionKind } from './types';

/**
 * A tab with crew nodes runs as a flow; otherwise it must hold agents and tasks.
 * Throws when neither shape is present.
 */
const resolveTabExecutionType = (nodes: Node[]): ExecutionKind => {
  const hasAgentNodes = nodes.some(node => node.type === 'agentNode');
  const hasTaskNodes = nodes.some(node => node.type === 'taskNode');
  const hasFlowNodes = nodes.some(node => node.type === 'crewNode');
  if (hasFlowNodes) return 'flow';
  if (!hasAgentNodes || !hasTaskNodes) {
    throw new Error('Tab execution requires at least one agent and one task node for crew execution, or crew nodes for flow execution');
  }
  return 'crew';
};

/** Runs a canvas tab as a crew or a flow, refreshing its nodes from the database first. */
export const createExecuteTab = (set: CrewSet, get: CrewGet): CrewExecutionState['executeTab'] => async (tabId, nodes, edges, tabName) => {
  const { selectedModel, reasoningEnabled, reasoningLLM, reasoningConfig, schemaDetectionEnabled, processType, managerLLM } = get();
  set({ isExecuting: true });

  try {
    console.log(`[TabExecution] Executing tab ${tabId} (${tabName || 'Unnamed'}) with ${nodes.length} nodes and ${edges.length} edges`);

    const executionType = resolveTabExecutionType(nodes);
    // Force refresh agents and tasks from the database to get the latest tools and configs
    if (nodes.some(node => node.type === 'agentNode')) {
      nodes = await refreshTabAgentNodes(nodes);
    }
    if (nodes.some(node => node.type === 'taskNode')) {
      nodes = await refreshTabTaskNodes(nodes);
    }

    // Prepare additionalInputs with reasoning_llm, process type, and manager_llm
    const additionalInputs: Record<string, unknown> = {
      execution_effort: reasoningConfig.execution_effort,
      process: processType
    };
    addReasoningInputs(additionalInputs, { reasoningEnabled, reasoningLLM, reasoningConfig });
    addManagerLLMInput(additionalInputs, processType, managerLLM);

    console.log(`[TabExecution] Executing tab as ${executionType} with model:`, selectedModel);

    // Record which saved definition the run came from, so a resume can rebuild
    // from it. Whichever of the two is set follows from executionType, and an
    // unsaved tab sends neither.
    const tab = useBuilderCanvasStore.getState().canvases.find(t => t.id === tabId);

    const response = await jobExecutionService.executeJob(
      nodes,
      edges,
      selectedModel,
      executionType,
      additionalInputs,
      schemaDetectionEnabled,
      reasoningEnabled,
      tab?.savedFlowId || undefined,
      tab?.savedCrewId || undefined,
    );

    console.log('[TabExecution] Job execution response:', response);

    set({
      successMessage: `Tab "${tabName || 'Unnamed'}" executed successfully`,
      showSuccess: true,
      jobId: response.job_id
    });

    dispatchRunStarted({
      logPrefix: '[TabExecution]',
      response,
      fallbackName: () => `${tabName || 'Unnamed Tab'} (${new Date().toLocaleTimeString()})`,
    });
    return response;
  } catch (error) {
    console.error('[TabExecution] Error executing tab:', error);
    set({
      errorMessage: error instanceof Error ? error.message : `Failed to execute tab "${tabName || 'Unnamed'}"`,
      showError: true
    });
    return null;
  } finally {
    set({ isExecuting: false });
  }
};
