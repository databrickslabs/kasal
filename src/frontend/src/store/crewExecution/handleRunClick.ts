import type { Node, Edge } from 'reactflow';
import { useBuilderCanvasStore } from '../../app/sessions/builderCanvasStore';
import { useFlowExecutionStore } from '../flowExecutionStore';
import { ToolService } from '../../api/tools/ToolService';
import { assessTrifecta } from '../../utils/toolCapabilityManifest';
import { activeSavedFlowId, runGuarded } from './executionHelpers';
import { oneStartAtATime } from './oneStartAtATime';
import { hasRunVariables } from './runVariables';
import type { CrewExecutionState, CrewGet, CrewSet, ExecutionKind } from './types';

/** The nodes and edges a run of this kind uses, read from the active tab. */
const resolveRunTarget = (type: ExecutionKind, state: CrewExecutionState): { nodes: Node[]; edges: Edge[] } => {
  // The crewExecution store has a single nodes/edges property that gets overwritten
  // when switching between crew and flow canvases. Read directly from tab state instead.
  const tabState = useBuilderCanvasStore.getState();
  const activeTab = tabState.canvases.find(t => t.id === tabState.activeCanvasId);
  if (type === 'crew' && activeTab) {
    return { nodes: activeTab.nodes, edges: activeTab.edges };
  }
  if (type === 'flow' && activeTab) {
    return { nodes: activeTab.flowNodes, edges: activeTab.flowEdges };
  }
  return { nodes: state.nodes, edges: state.edges };
};

/**
 * Names of the tools the run's nodes use, resolved to titles through the API.
 * A failed fetch skips the check (empty list) and clears the acknowledgement.
 */
const toolTitlesForRun = async (nodes: Node[], set: CrewSet): Promise<string[]> => {
  // Collect all tool IDs from agent + task nodes
  const toolIdSet = new Set<string>();
  for (const node of nodes) {
    const data = node.data as Record<string, unknown>;
    const nodeTools = data.tools;
    if (Array.isArray(nodeTools)) {
      for (const t of nodeTools) toolIdSet.add(String(t));
    }
  }
  // Fetch the authoritative tool list from the API to resolve IDs → titles
  // (state.tools is local component state in CrewCanvas and not available here)
  try {
    const allTools = await ToolService.listEnabledTools();
    return allTools
      .filter(t => toolIdSet.has(String(t.id)))
      .map(t => t.title);
  } catch {
    // If the fetch fails, skip the check and proceed with execution
    console.warn('[CrewExecution] Could not fetch tools for trifecta check — skipping');
    set({ trifectaAcknowledged: false });
    return [];
  }
};

/**
 * Trifecta pre-flight security check. Returns true when the run is held for the
 * warning dialog; the user's choice then restarts it (handleTrifectaProceed).
 * Runs on every Run click unless the warning was already acknowledged.
 */
const holdForTrifectaWarning = async (
  set: CrewSet,
  state: CrewExecutionState,
  type: ExecutionKind,
  nodes: Node[],
  edges: Edge[],
): Promise<boolean> => {
  if (!state.trifectaAcknowledged) {
    const assessment = assessTrifecta(await toolTitlesForRun(nodes, set));
    if (assessment.hasTrifecta) {
      console.warn('[CrewExecution] Lethal trifecta detected — showing pre-flight warning');
      set({
        showTrifectaDialog: true,
        trifectaAssessment: assessment,
        pendingTrifectaExecution: { nodes, edges, type },
      });
      return true;
    }
  }
  // Reset acknowledgment so the next independent run will check again
  set({ trifectaAcknowledged: false });
  return false;
};

/**
 * Run the flow on the canvas, always from the beginning.
 *
 * Pressing Run used to first list the flow's checkpoints and offer to
 * resume from one. That prompt existed only for flows — a crew run has no
 * saved-crew link on its execution row to list checkpoints by — so the two
 * canvases disagreed about what Run meant, and the resume-point picker it
 * opened duplicated the one in the execution history table with the
 * opposite wording ("resume after X" vs "redo from X").
 *
 * Resuming now lives in one place, the history table's checkpoint dialog,
 * which is execution-scoped and therefore works the same for both paths.
 */
const startFlowRun = async (state: CrewExecutionState, nodes: Node[], edges: Edge[]): Promise<void> => {
  // Clear the flow's visual indicators up front, so crew nodes drop their
  // green/red state the moment Run is pressed rather than when the first
  // event arrives.
  useFlowExecutionStore.getState().clearStates();
  const savedFlowId = activeSavedFlowId();
  window.dispatchEvent(new CustomEvent('openExecutionHistory'));
  await state.executeFlow(nodes, edges, savedFlowId);
};

const startRun = (state: CrewExecutionState, type: ExecutionKind, nodes: Node[], edges: Edge[]): Promise<unknown> =>
  type === 'crew' ? state.executeCrew(nodes, edges) : startFlowRun(state, nodes, edges);

/** Creates the Run button handler: resolves the target, runs the trifecta check, then runs or asks for variables. */
export const createHandleRunClick = (set: CrewSet, get: CrewGet): CrewExecutionState['handleRunClick'] =>
  oneStartAtATime(starting => set({ isStartingRun: starting }), async (type: ExecutionKind) => {
    const state = get();

    console.log('[CrewExecution] handleRunClick called with type:', type);
    console.log('[CrewExecution] Current nodes:', state.nodes);

    const { nodes, edges } = resolveRunTarget(type, state);
    console.log('[CrewExecution] Resolved nodes for', type, ':', nodes.length);

    if (await holdForTrifectaWarning(set, state, type, nodes, edges)) return;

    const hasVariables = hasRunVariables(type, nodes);
    console.log('[CrewExecution] Has variables:', hasVariables);
    console.log('[CrewExecution] Input mode:', state.inputMode);

    if (!hasVariables) {
      await runGuarded(set, () => startRun(state, type, nodes, edges));
    } else if (state.inputMode === 'dialog') {
      // Show the input variables dialog instead of executing immediately
      set({
        showInputVariablesDialog: true,
        pendingVariableExecution: { nodes, edges, type },
      });
    } else {
      // Chat mode: Will be handled by chat interface
      console.log('[CrewExecution] Chat mode selected - variables will be collected via chat');
      // For now, execute without variables - chat collection will be implemented next
      await runGuarded(set, () => startRun(state, type, nodes, edges));
    }
  });
