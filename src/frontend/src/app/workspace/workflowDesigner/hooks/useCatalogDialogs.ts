/**
 * The crew/flow catalog dialogs, and loading what is picked from them (or
 * from the chat /load command) onto the canvases.
 */
import { useState } from 'react';
import {
  CATALOG_CREWS_TAB,
  CATALOG_FLOWS_TAB,
  useCrewFlowDialogHandler,
  useEventBindings,
  useFlowSelectHandler,
  useFlowSelectionDialogHandler,
} from '../../WorkflowEventHandlers';
import type { CrewCanvasState } from '../workflowDesignerTypes';
import type { FlowCanvasState } from './useCanvasState';
import { useCatalogLoadEvents } from './useWorkspaceEvents';

type RunClick = (type: 'crew' | 'flow') => Promise<void>;

export const useCatalogDialogs = (
  crew: CrewCanvasState,
  flow: FlowCanvasState,
  areFlowsVisible: boolean,
  handleRunClick: RunClick,
) => {
  // Use flow selection handler - CRITICAL: Use flow state, not crew state
  const handleFlowSelect = useFlowSelectHandler(flow.setFlowNodes, flow.setFlowEdges);

  const { isCrewFlowDialogOpen, setIsCrewFlowDialogOpen } = useCrewFlowDialogHandler();
  const [initialTab, setInitialTab] = useState(0);
  const [showOnlyTab, setShowOnlyTab] = useState<number | undefined>(undefined);

  const { isFlowDialogOpen, setIsFlowDialogOpen } = useFlowSelectionDialogHandler();

  // Use event bindings (includes both run execution and crew selection handlers)
  const { handleCrewSelectWrapper } = useEventBindings(
    // Cast the handleRunClick to match the expected signature
    (executionType?: 'flow' | 'crew') =>
      executionType ? handleRunClick(executionType) : Promise.resolve(),
    crew.setNodes,
    crew.setEdges
  );

  useCatalogLoadEvents(handleCrewSelectWrapper, handleFlowSelect);

  const openCatalog = () => {
    // Context-aware catalog: Show only Flows tab when on Flow Canvas
    if (areFlowsVisible) {
      setInitialTab(CATALOG_FLOWS_TAB);
      setShowOnlyTab(CATALOG_FLOWS_TAB);
    } else {
      setInitialTab(CATALOG_CREWS_TAB);
      setShowOnlyTab(undefined); // Show all tabs
    }
    setIsCrewFlowDialogOpen(true);
  };

  const closeCatalog = () => {
    setIsCrewFlowDialogOpen(false);
    setInitialTab(0); // Reset to default tab
    setShowOnlyTab(undefined); // Reset to show all tabs
  };

  return {
    handleCrewSelect: handleCrewSelectWrapper,
    handleFlowSelect,
    openCatalog,
    catalogDialog: { open: isCrewFlowDialogOpen, onClose: closeCatalog, initialTab, showOnlyTab },
    flowDialog: { open: isFlowDialogOpen, onClose: () => setIsFlowDialogOpen(false) },
  };
};

export type CatalogDialogsState = ReturnType<typeof useCatalogDialogs>;
