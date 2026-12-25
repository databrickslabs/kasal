/**
 * The builder chat over the canvas, or the "Show input" button while it is
 * hidden.
 */
import React from 'react';
import { Box, Button } from '@mui/material';
import ChatPanel from '../../../features/workflow/assistant/ChatPanel';
import { handleNodesGenerated } from '../../../features/workflow/assistant/utils/chatHelpers';
import { buildFlowConfiguration } from '../../../utils/flowConfigBuilder';
import { useWorkflowStore } from '../../../store/workflow';
import { useFlowStateStore } from '../../../store/flowState';
import type { CrewCanvasState, FlowInstances } from './workflowDesignerTypes';
import type { ActiveCanvasState, FlowCanvasState } from './hooks/useCanvasState';
import type { WorkspaceLayout } from './hooks/useWorkspaceLayout';
import type { CrewExecutionControls } from './hooks/useCrewExecutionControls';

type ChatPanelProps = React.ComponentProps<typeof ChatPanel>;

/** What the chat needs from the selected canvas and its runs. */
export interface CanvasChatState {
  getActiveCanvas: ActiveCanvasState['getActiveCanvas'];
  chatSessionId?: string;
  markActiveCanvasRunning: () => void;
  onOpenLogs: (jobId?: string) => Promise<void>;
}

interface CanvasChatOverlayProps {
  layout: WorkspaceLayout;
  crew: CrewCanvasState;
  flow: FlowCanvasState;
  instances: FlowInstances;
  execution: CrewExecutionControls;
  chat: CanvasChatState;
}

const CanvasChat: React.FC<CanvasChatOverlayProps> = ({ layout, crew, flow, instances, execution, chat }) => {
  const { areFlowsVisible } = layout;

  const onFlowGenerated: ChatPanelProps['onFlowGenerated'] = (draft) => {
    const config = buildFlowConfiguration(draft.nodes, draft.edges, draft.name);
    flow.setFlowNodes(draft.nodes); flow.setFlowEdges(draft.edges);
    useWorkflowStore.getState().setFlowConfig(config);
    const tab = chat.getActiveCanvas();
    if (tab) useFlowStateStore.getState().clearDeclared(tab.id);
    window.setTimeout(() => instances.flowFlowInstanceRef.current?.fitView({ padding: 0.2, duration: 300 }), 150);
  };

  const onExecuteCrew = () => {
    // Set current tab as running when executing from chat
    chat.markActiveCanvasRunning();
    // Make sure nodes are synced to the execution store
    execution.setCrewExecutionNodes(crew.nodes);
    execution.setCrewExecutionEdges(crew.edges);
    // Small delay to ensure state is updated
    setTimeout(() => {
      execution.handleRunClick('crew');
    }, 100);
  };

  return (
    <Box sx={{ position: 'absolute', top: 0, left: 12, right: layout.rightSidebarWidth + 12, bottom: layout.isMobile ? 76 : 12, zIndex: 10, pointerEvents: 'none' }}>
      <ChatPanel layout="canvas"
        builderMode={areFlowsVisible ? 'flow' : 'crew'}
        onFlowGenerated={onFlowGenerated}
        onNodesGenerated={(newNodes, newEdges) => { handleNodesGenerated(newNodes, newEdges, crew.setNodes, crew.setEdges); }}
        isVisible={layout.showChatPanel}
        nodes={areFlowsVisible ? flow.flowNodes : crew.nodes}
        edges={areFlowsVisible ? flow.flowEdges : crew.edges}
        onExecuteCrew={onExecuteCrew}
        onToggleCollapse={() => layout.setChatPanelVisible(false)}
        chatSessionId={chat.chatSessionId} onOpenLogs={chat.onOpenLogs} />
    </Box>
  );
};

const CanvasChatOverlay: React.FC<CanvasChatOverlayProps> = (props) => {
  const { layout } = props;
  if (layout.effectiveChatVisible) return <CanvasChat {...props} />;

  // Keep workspace navigation available in flow mode and with the composer hidden.
  return (
    <Box sx={{ position: 'absolute', left: 12, right: layout.rightSidebarWidth + 12, bottom: layout.isMobile ? 76 : 12, zIndex: 10, display: 'flex', justifyContent: 'center', pointerEvents: 'none' }}>
      <Box sx={{ pointerEvents: 'auto', display: 'flex', alignItems: 'center', gap: 1, p: 0.75, borderRadius: 3, bgcolor: 'background.paper' }}>
        <Button color="inherit" size="small" onClick={() => layout.setChatPanelVisible(true)} sx={{ fontSize: 12 }}>Show input</Button>
      </Box>
    </Box>
  );
};

export default CanvasChatOverlay;
