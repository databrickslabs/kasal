/**
 * WorkflowDesigner's window events and the side effects of its layout.
 */
import { useEffect, useRef, useState } from 'react';
import type { Edge, Node } from 'reactflow';
import { useUILayoutStore } from '../../../../store/uiLayout';
import { usePermissionStore } from '../../../../store/permissions';
import type { FlowConfiguration } from '../../../../types/workflow/flow';
import type { DialogManagerResult } from '../../WorkflowDialogManager';
import type { WorkspaceLayout } from './useWorkspaceLayout';

const recalculateNodePositions = () => {
  window.dispatchEvent(new CustomEvent('recalculateNodePositions', { detail: { reason: 'execution-history-resize' } }));
};

/** Layout changes re-position the nodes; window events open panes; the store tracks the window size. */
export const useWorkspaceLayoutEvents = ({
  showRunHistory, assistantPanelVisible, assistantPanelSide, responseFocused, assistantPanelRatio,
  setExecutionHistoryVisible, areFlowsVisible, setUIStoreAreFlowsVisible, updateScreenDimensions,
}: WorkspaceLayout) => {
  useEffect(() => {
    const id = window.setTimeout(recalculateNodePositions, 120);
    return () => window.clearTimeout(id);
  }, [showRunHistory, assistantPanelVisible, assistantPanelSide, responseFocused, assistantPanelRatio]);

  // Auto-open execution history when crew is executed
  useEffect(() => {
    const handleOpenExecutionHistory = () => {
      if (!showRunHistory) {
        setExecutionHistoryVisible(true);
        // Trigger viewport recalculation after execution history opens
        setTimeout(recalculateNodePositions, 200);
      }
    };

    window.addEventListener('openExecutionHistory', handleOpenExecutionHistory);
    return () => {
      window.removeEventListener('openExecutionHistory', handleOpenExecutionHistory);
    };
  }, [showRunHistory, setExecutionHistoryVisible]);

  // Open the flow panel when a flow is loaded from catalog. Flipping
  // areFlowsVisible is enough — the viewMode mirror effect keeps the active
  // tab's viewMode in sync so a refresh restores the flow builder.
  useEffect(() => {
    const handleOpenFlowPanel = () => {
      if (!areFlowsVisible) {
        setUIStoreAreFlowsVisible(true);
      }
    };

    window.addEventListener('openFlowPanel', handleOpenFlowPanel);
    return () => {
      window.removeEventListener('openFlowPanel', handleOpenFlowPanel);
    };
  }, [areFlowsVisible, setUIStoreAreFlowsVisible]);

  // Update screen dimensions in store on window resize
  useEffect(() => {
    const handleResize = () => {
      updateScreenDimensions(window.innerWidth, window.innerHeight);
    };

    // Set initial dimensions
    updateScreenDimensions(window.innerWidth, window.innerHeight);

    window.addEventListener('resize', handleResize);
    return () => window.removeEventListener('resize', handleResize);
  }, [updateScreenDimensions]);
};

/**
 * Once the Chat workspace has been opened, keep it mounted (just hidden) when
 * the user switches to other modes — otherwise unmounting tears down the live
 * execution SSE stream and a running crew's progress/result is lost.
 */
export const useChatEverOpened = (appMode: string) => {
  const [chatEverOpened, setChatEverOpened] = useState(appMode === 'chat');
  useEffect(() => {
    if (appMode === 'chat') setChatEverOpened(true);
  }, [appMode]);
  return chatEverOpened;
};

export const useWorkspaceDialogEvents = (setHasSeenHandlebar: (seen: boolean) => void, dialogManager: DialogManagerResult) => {
  // Mark handlebar as seen immediately
  useEffect(() => {
    if (!localStorage.getItem('hasSeenHandlebar')) {
      localStorage.setItem('hasSeenHandlebar', 'true');
      setHasSeenHandlebar(true);
    }
  }, [setHasSeenHandlebar]);

  // Listen for openScheduleDialog events from chat slash commands
  useEffect(() => {
    const handleOpenScheduleDialog = () => {
      dialogManager.setScheduleDialogOpen(true);
    };
    window.addEventListener('openScheduleDialog', handleOpenScheduleDialog);
    return () => window.removeEventListener('openScheduleDialog', handleOpenScheduleDialog);
  }, [dialogManager]);
};

/** Refs node positioning reads: its pending timeout, and whether the designer has unmounted. */
export const useNodePositioningRefs = () => {
  const updateNodePositionsTimeoutRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const unmountedRef = useRef<boolean>(false);

  useEffect(() => {
    // Component mount
    unmountedRef.current = false;

    return () => {
      // Component unmount
      unmountedRef.current = true;
      // SSE cleanup is handled by SSEConnectionManager
    };
  }, []);

  return { updateNodePositionsTimeoutRef, unmountedRef };
};

type CrewSelect = (nodes: Node[], edges: Edge[], crewName?: string, crewId?: string) => void;
type FlowSelect = (nodes: Node[], edges: Edge[], flowConfig?: FlowConfiguration) => void;

/** catalogLoadCrew / catalogLoadFlow events from the chat /load command. */
export const useCatalogLoadEvents = (handleCrewSelect: CrewSelect, handleFlowSelect: FlowSelect) => {
  useEffect(() => {
    const handleCatalogLoad = (event: Event) => {
      const detail = (event as CustomEvent).detail;
      if (detail?.nodes && detail?.edges) {
        handleCrewSelect(detail.nodes, detail.edges, detail.name, detail.id);
      }
    };
    window.addEventListener('catalogLoadCrew', handleCatalogLoad);
    return () => window.removeEventListener('catalogLoadCrew', handleCatalogLoad);
  }, [handleCrewSelect]);

  useEffect(() => {
    const handleCatalogFlowLoad = (event: Event) => {
      const detail = (event as CustomEvent).detail;
      if (detail?.nodes && detail?.edges) {
        handleFlowSelect(detail.nodes, detail.edges, detail.flowConfig);
      }
    };
    window.addEventListener('catalogLoadFlow', handleCatalogFlowLoad);
    return () => window.removeEventListener('catalogLoadFlow', handleCatalogFlowLoad);
  }, [handleFlowSelect]);
};

/**
 * Chat-only users (operators) must never stand on a builder canvas — not on
 * boot (appMode is persisted in localStorage and may say 'crew'), and not
 * after switching into a teamspace where their role is operator while a
 * canvas is open. setAppMode's own guard allows the corrective move to chat.
 */
export const useBuilderPermissionGuard = (appMode: string) => {
  const allowAgentBuilder = usePermissionStore((s) => s.allowAgentBuilder);
  const allowFlowBuilder = usePermissionStore((s) => s.allowFlowBuilder);
  useEffect(() => {
    const blocked =
      (appMode === 'crew' && !allowAgentBuilder) ||
      (appMode === 'flow' && !allowFlowBuilder);
    if (blocked) {
      useUILayoutStore.getState().setAppMode('chat');
    }
  }, [appMode, allowAgentBuilder, allowFlowBuilder]);
};
