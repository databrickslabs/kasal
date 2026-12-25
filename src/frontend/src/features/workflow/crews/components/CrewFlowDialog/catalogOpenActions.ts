import type { Dispatch, SetStateAction } from 'react';
import type { Node } from 'reactflow';
import { CrewService } from '../../../../../api/workflow/CrewService';
import { FlowService } from '../../../../../api/workflow/FlowService';
import type { CrewResponse } from '../../../../../types/workflow/crew';
import type { FlowConfiguration, FlowResponse } from '../../../../../types/workflow/flow';
import type { CrewFlowSelectionDialogProps } from '../../../../../types/workflow/crewflowDialog';
import { useCrewExecutionStore } from '../../../../../store/crewExecution';
import { useBuilderCanvasStore } from '../../../../../app/sessions/builderCanvasStore';
import { catalogExecutionSettings } from './catalogExecutionSettings';
import { cloneCatalogCrew } from './cloneCatalogCrew';

/** Asks the canvas to fit its nodes once they have rendered. */
export function dispatchFitViewToNodes(): void {
  if (typeof window !== 'undefined') {
    window.dispatchEvent(new CustomEvent('fitViewToNodes', { bubbles: true }));
  }
}

/** Restores the crew's execution settings onto the store after its nodes are added. */
export function applyCrewCanvasSettings(selectedCrew: CrewResponse, managerNode: Node | undefined, hasManagerNode: boolean): void {
  const store = useCrewExecutionStore.getState();
  const tabStore = useBuilderCanvasStore.getState();

  const settings = catalogExecutionSettings(selectedCrew, managerNode?.data?.llm, hasManagerNode);
  store.setProcessType(settings.processType!);
  store.setReasoningEnabled(settings.reasoningEnabled!);
  store.setReasoningLLM(settings.reasoningLLM!);
  store.setReasoningConfig(settings.reasoningConfig!);
  store.setManagerLLM(settings.managerLLM!);
  if (managerNode) store.setManagerNodeId(managerNode.id);
  if (tabStore.activeCanvasId) tabStore.updateCanvasExecutionConfig(tabStore.activeCanvasId, settings);

  // Clear the loading flag after all config is set
  store.setIsLoadingCrew(false);
  dispatchFitViewToNodes();
}

/** Rebuilds a flow config from the listener data stored on the flow's nodes. */
function listenerConfigFromNodes(flow: FlowResponse): FlowConfiguration {
  const listeners = flow.nodes
    .filter((node) => node.data?.listener)
    .map((node) => ({
      id: `listener-${node.id}`,
      name: node.data.label || `Listener ${node.id}`,
      crewId: String(node.data.crewRef || ''),
      crewName: node.data.crewName || node.data.label || 'Unknown',
      tasks: node.data.listener.tasks || [],
      listenToTaskIds: node.data.listener.listenToTaskIds || [],
      listenToTaskNames: node.data.listener.listenToTaskNames || [],
      conditionType: node.data.listener.conditionType || 'NONE',
      state: node.data.listener.state || {
        stateType: 'unstructured',
        stateDefinition: '',
        stateData: {}
      }
    }));
  return {
    id: `flow-${Date.now()}`,
    name: flow.name,
    listeners,
    actions: [],
    startingPoints: []
  };
}

/**
 * The flow config to load onto the canvas: the stored one, or one rebuilt from
 * listener nodes when none was stored, always normalised to a full shape.
 */
export function resolveFlowConfig(flow: FlowResponse): FlowConfiguration | undefined {
  let flowConfig = flow.flowConfig ?? flow.flow_config;
  if (!flowConfig && flow.nodes.some((node) => node.data?.listener)) {
    flowConfig = listenerConfigFromNodes(flow);
  }
  if (!flowConfig) return undefined;
  return {
    ...flowConfig,
    id: flowConfig.id || `flow-${Date.now()}`,
    name: flowConfig.name || flow.name,
    listeners: flowConfig.listeners || [],
    actions: flowConfig.actions || [],
    startingPoints: flowConfig.startingPoints || []
  };
}

/** Records WHICH flow the active canvas now holds, so Save updates it rather than creating one. */
export function recordFlowOnActiveCanvas(flow: FlowResponse): void {
  const tabId = useBuilderCanvasStore.getState().activeCanvasId;
  if (tabId && flow.id) {
    useBuilderCanvasStore
      .getState()
      .updateCanvasFlowInfo(tabId, String(flow.id), flow.name);
  }
}

/** Throws the user-facing error when a fetched flow cannot be placed on the canvas. */
export function assertLoadableFlow(flow: FlowResponse | null): asserts flow is FlowResponse {
  if (!flow) {
    throw new Error('Failed to load flow data from server');
  }
  if (!Array.isArray(flow.nodes) || !Array.isArray(flow.edges)) {
    console.error('Invalid flow structure:', flow);
    throw new Error('Invalid flow data structure');
  }
}

type SetState<T> = Dispatch<SetStateAction<T>>;

/** Dependencies the open-on-canvas actions need from the dialog. */
export interface OpenActionDeps {
  onClose: () => void;
  onCrewSelect: CrewFlowSelectionDialogProps['onCrewSelect'];
  onFlowSelect: CrewFlowSelectionDialogProps['onFlowSelect'];
  setLoading: SetState<boolean>;
  setError: SetState<string | null>;
}

/** Opens a catalog crew on the canvas, in place or as a copy. */
export async function openCrewOnCanvas(deps: OpenActionDeps, crewId: string, asCopy = false): Promise<void> {
  deps.setLoading(true);

  // Set isLoadingCrew flag to prevent useManagerNode from removing manager node
  useCrewExecutionStore.getState().setIsLoadingCrew(true);

  // Dispatch event to signal crew loading is starting
  window.dispatchEvent(new CustomEvent('crewLoadStarted'));

  try {
    const selectedCrew = await CrewService.getCrew(crewId);
    if (!selectedCrew) {
      throw new Error('Crew not found');
    }

    // In place: the canvas edits the crew's own agent and task rows (with
    // their per-agent overrides), and the tab is bound to the crew, so Save
    // updates it — the shape catalogLoadCrew / openCrewInAgentBuilder use.
    // "Open as copy" re-creates the rows and binds NO crew id, so Save
    // creates a new crew instead of repointing this one at the copies.
    const { nodes: updatedNodes, edges: updatedEdges } = asCopy
      ? await cloneCatalogCrew(selectedCrew)
      : { nodes: selectedCrew.nodes || [], edges: selectedCrew.edges || [] };
    if (asCopy) deps.onCrewSelect(updatedNodes, updatedEdges, `${selectedCrew.name} (copy)`);
    else deps.onCrewSelect(updatedNodes, updatedEdges, selectedCrew.name, selectedCrew.id.toString());
    deps.onClose();

    // Check if there's a manager node in the loaded crew
    const hasManagerNode = updatedNodes.some(n => n.type === 'managerNode');
    const managerNode = updatedNodes.find(n => n.type === 'managerNode');

    // Restore execution config after nodes are added
    setTimeout(() => applyCrewCanvasSettings(selectedCrew, managerNode, hasManagerNode), 100);
  } catch (err) {
    const error = err as Error;
    console.error('Error loading crew:', error);
    deps.setError(error.message || 'Failed to load crew');

    // Clear loading flag on error too
    useCrewExecutionStore.getState().setIsLoadingCrew(false);
  } finally {
    deps.setLoading(false);
  }
}

/** Opens a catalog flow on the canvas. */
export async function openFlowOnCanvas(deps: OpenActionDeps, flowId: string): Promise<void> {
  try {
    deps.setLoading(true);
    deps.setError(null);

    console.log(`Selecting flow with ID: ${flowId}`);
    const selectedFlow = await FlowService.getFlow(flowId);
    assertLoadableFlow(selectedFlow);

    const flowConfig = resolveFlowConfig(selectedFlow);
    recordFlowOnActiveCanvas(selectedFlow);
    deps.onFlowSelect(selectedFlow.nodes, selectedFlow.edges, flowConfig);
    deps.onClose();

    // Dispatch event to fit view after nodes are rendered
    setTimeout(dispatchFitViewToNodes, 100);
  } catch (err) {
    const error = err as Error;
    console.error('Error loading flow:', error);
    deps.setError(error.message || 'Failed to load flow');
  } finally {
    deps.setLoading(false);
  }
}

