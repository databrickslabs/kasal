import { useShallow } from 'zustand/react/shallow';
import React from 'react';
import 'reactflow/dist/style.css';
import { Box } from '@mui/material';
import { useWorkflowStore } from '../../store/workflow';
import { kasalStageSurface } from '../../theme/kasalSurfaces';
import SessionSidebar from '../sessions/SessionSidebar';
import SessionLibrary from '../sessions/SessionLibrary';
import { useThemeManager } from '../../hooks/workflow/useThemeManager';
import { useErrorManager } from '../../hooks/workflow/useErrorManager';
import InteractiveTutorial from '../../features/help/tutorial/InteractiveTutorial';

// Services & Utilities
import { setupResizeObserverErrorHandling } from './WorkflowUtils';
import { usePanelManager } from './WorkflowPanelManager';
import { useDialogManager } from './WorkflowDialogManager';

// The designer's parts
import WorkspaceCanvasColumn from './workflowDesigner/WorkspaceCanvasColumn';
import { ChatWorkspaceHost, ConversationPane } from './workflowDesigner/WorkspacePanes';
import CatalogDialogs from './workflowDesigner/CatalogDialogs';
import WorkspaceDialogs from './workflowDesigner/WorkspaceDialogs';
import WorkspaceFloatingActions from './workflowDesigner/WorkspaceFloatingActions';
import { useDesignerCanvases } from './workflowDesigner/hooks/useDesignerCanvases';
import { useWorkspaceLayout } from './workflowDesigner/hooks/useWorkspaceLayout';
import { useCrewExecutionControls } from './workflowDesigner/hooks/useCrewExecutionControls';
import { useExecutionStoreSync } from './workflowDesigner/hooks/useExecutionStoreSync';
import { useExecutionTracking } from './workflowDesigner/hooks/useExecutionTracking';
import { useExecutionLogs } from './workflowDesigner/hooks/useExecutionLogs';
import { useDesignerViewport } from './workflowDesigner/hooks/useDesignerViewport';
import { useCatalogDialogs } from './workflowDesigner/hooks/useCatalogDialogs';
import {
  useBuilderPermissionGuard,
  useChatEverOpened,
  useWorkspaceDialogEvents,
  useWorkspaceLayoutEvents,
} from './workflowDesigner/hooks/useWorkspaceEvents';

// Set up ResizeObserver error handling
setupResizeObserverErrorHandling();

interface WorkflowDesignerProps {
  className?: string;
}

const designerSx = (isChatMode: boolean, isDarkMode: boolean) => ({
  width: '100%',
  height: '100vh', // Set full viewport height
  position: 'relative',
  // Continue the canvas surface behind the rounded sidebar corners and gaps.
  ...(!isChatMode ? kasalStageSurface(isDarkMode) : {}),
  display: 'flex',
  flexDirection: 'column',
  overflow: 'hidden' // Prevent scrolling
});

const WorkflowDesigner: React.FC<WorkflowDesignerProps> = (): JSX.Element => {
  const { isDarkMode } = useThemeManager();
  const errors = useErrorManager();
  const { setHasSeenTutorial, setHasSeenHandlebar } = useWorkflowStore(useShallow(state => ({ setHasSeenTutorial: state.setHasSeenTutorial, setHasSeenHandlebar: state.setHasSeenHandlebar })));
  const { activeCanvasState, crew, flow, handleAgentSelect, handleTaskSelect } = useDesignerCanvases(errors.showErrorMessage);
  const layout = useWorkspaceLayout();
  const panel = usePanelManager();
  useWorkspaceLayoutEvents(layout);
  const dialogManager = useDialogManager(setHasSeenTutorial);
  const chatEverOpened = useChatEverOpened(layout.appMode);
  const { logsDialog, handleShowExecutionLogs } = useExecutionLogs();
  const execution = useCrewExecutionControls();
  const { areFlowsVisible, isChatMode } = layout;
  useExecutionStoreSync({ areFlowsVisible, nodes: crew.nodes, edges: crew.edges, flowNodes: flow.flowNodes, flowEdges: flow.flowEdges, setCrewExecutionNodes: execution.setCrewExecutionNodes, setCrewExecutionEdges: execution.setCrewExecutionEdges });
  useWorkspaceDialogEvents(setHasSeenHandlebar, dialogManager);
  const { markActiveCanvasRunning } = useExecutionTracking(activeCanvasState);
  const { view, contextMenu } = useDesignerViewport(crew, flow, areFlowsVisible, panel);
  const catalog = useCatalogDialogs(crew, flow, areFlowsVisible, execution.handleRunClick);
  useBuilderPermissionGuard(layout.appMode);
  const openSettings = () => dialogManager.setIsConfigurationDialogOpen(true);
  const chat = { getActiveCanvas: activeCanvasState.getActiveCanvas, chatSessionId: activeCanvasState.activeCanvas?.chatSessionId, markActiveCanvasRunning, onOpenLogs: handleShowExecutionLogs };

  return (
    <div className="workflow-designer">
      <Box sx={designerSx(isChatMode, isDarkMode)} data-tour="workflow-designer">
        {/* Interactive walkthrough tutorial */}
        <InteractiveTutorial isOpen={dialogManager.isTutorialOpen} onClose={dialogManager.handleCloseTutorial} />
        <SessionSidebar onOpenSettings={openSettings} library={<SessionLibrary />} onOpenCatalog={catalog.openCatalog} />
        {chatEverOpened && <ChatWorkspaceHost isChatMode={isChatMode} sessionSidebarWidth={layout.sessionSidebarWidth} onOpenSettings={openSettings} />}
        {!isChatMode && (
          <WorkspaceCanvasColumn layout={layout} crew={crew} flow={flow} view={view} execution={execution} isDarkMode={isDarkMode} dialogManager={dialogManager} chat={chat} />
        )}
        {!isChatMode && layout.showRunHistory && <ConversationPane layout={layout} />}
        {/* Dialogs */}
        <CatalogDialogs embedded={!isChatMode} hideFlowsTab={!areFlowsVisible} catalog={catalog} onAgentSelect={handleAgentSelect} onTaskSelect={handleTaskSelect} />
        <WorkspaceDialogs dialogManager={dialogManager} crew={crew} flowNodes={flow.flowNodes} flowEdges={flow.flowEdges} execution={execution} errors={errors} contextMenu={contextMenu} logsDialog={logsDialog} />
        <WorkspaceFloatingActions isMobile={layout.isMobile} setChatPanelVisible={layout.setChatPanelVisible} dialogManager={dialogManager} />
      </Box>
    </div>
  );
};

export default WorkflowDesigner;
