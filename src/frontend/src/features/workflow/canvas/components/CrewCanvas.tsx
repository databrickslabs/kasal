import React, { useCallback, useMemo, useRef, memo } from 'react';
import {
  Node,
  Edge,
  NodeChange,
  EdgeChange,
  Connection,
  OnSelectionChangeParams,
  ReactFlowInstance,
} from 'reactflow';
import 'reactflow/dist/style.css';
import { Box } from '@mui/material';
import { useThemeManager } from '../../../../hooks/workflow/useThemeManager';
import { useCanvasHandlers } from '../../../../hooks/workflow/useCanvasHandlers';
import { useAgentTaskLayout } from '../../../../hooks/workflow/useAgentTaskLayout';
import FlowBackLink from '../../../../app/workspace/FlowBackLink';
import { selectCrewCanvasEdges, selectCrewCanvasNodes } from '../lib/crewCanvasElements';
import { useCanvasErrorGuards, useCanvasErrorStore, useInitialRenderDelay } from './crewCanvas/hooks/useCanvasErrorGuards';
import { useCrewCanvasDialogState } from './crewCanvas/hooks/useCrewCanvasDialogState';
import { useSuccessNotice } from './crewCanvas/hooks/useSuccessNotice';
import { useEnabledTools } from './crewCanvas/hooks/useEnabledTools';
import { useCrewCanvasActions } from './crewCanvas/hooks/useCrewCanvasActions';
import { useCrewCanvasShortcuts } from './crewCanvas/hooks/useCrewCanvasShortcuts';
import { useCrewCanvasWindowEvents } from './crewCanvas/hooks/useCrewCanvasWindowEvents';
import CrewFlowSurface from './crewCanvas/CrewFlowSurface';
import CrewCanvasDialogs from './crewCanvas/CrewCanvasDialogs';
import { CanvasErrorOverlay, CanvasLoading, CanvasSuccessSnackbar } from './crewCanvas/CrewCanvasOverlays';

interface CrewCanvasProps {
  nodes: Node[];
  edges: Edge[];
  setNodes: (nodes: Node[] | ((nodes: Node[]) => Node[])) => void;
  setEdges: (edges: Edge[] | ((edges: Edge[]) => Edge[])) => void;
  onNodesChange: (changes: NodeChange[]) => void;
  onEdgesChange: (changes: EdgeChange[]) => void;
  onConnect: (connection: Connection) => void;
  onSelectionChange?: (params: OnSelectionChangeParams) => void;
  onPaneContextMenu?: (event: React.MouseEvent) => void;
  onInit?: (instance: ReactFlowInstance) => void;
  // FitView handler
  handleUIAwareFitView: () => void;
  // Runtime features props
  reasoningEnabled: boolean;
  setReasoningEnabled: (enabled: boolean) => void;
  // Model selection props
  selectedModel: string;
  setSelectedModel: (model: string) => void;
  // Dialog props
  // Execution history visibility
  showRunHistory?: boolean;
  // Tutorial and configuration
  onOpenTutorial?: () => void;
  onOpenConfiguration?: () => void;
}

/** Stores the instance, then lets useWorkflowLayoutEvents centre the crew with chat-aware bounds. */
const useCrewFlowInit = (
  reactFlowInstanceRef: React.MutableRefObject<ReactFlowInstance | null>,
  onInit?: (instance: ReactFlowInstance) => void,
) => useCallback((instance: ReactFlowInstance) => {
  reactFlowInstanceRef.current = instance;
  try {
    setTimeout(() => {
      window.dispatchEvent(new Event('crewFlowInitialized'));
      window.dispatchEvent(new Event('fitViewToNodesInternal'));
    }, 150);
    if (onInit) {
      onInit(instance);
    }
  } catch (error) {
    console.warn('Error during ReactFlow initialization:', error);
  }
}, [reactFlowInstanceRef, onInit]);

const CrewCanvas: React.FC<CrewCanvasProps> = (props) => {
  const { nodes, edges, setNodes, onNodesChange, onEdgesChange } = props;
  useAgentTaskLayout(nodes, edges, setNodes);
  const reactFlowInstanceRef = useRef<ReactFlowInstance | null>(null);
  const { isDarkMode } = useThemeManager();
  const errorStore = useCanvasErrorStore();
  const isRendering = useInitialRenderDelay();
  const notice = useSuccessNotice();
  const dialogState = useCrewCanvasDialogState();
  const tools = useEnabledTools();
  const { handleEdgesChange, handleNodesChange, handleClear } = useCanvasHandlers({ nodes, edges, onNodesChange, onEdgesChange });
  const actions = useCrewCanvasActions({ nodes, onNodesChange, onEdgesChange, reactFlowInstanceRef, notice });
  useCrewCanvasShortcuts({
    nodes, edges, onNodesChange, onEdgesChange, onConnect: props.onConnect, onClearCanvas: handleClear,
    onFitView: props.handleUIAwareFitView, reactFlowInstanceRef, dialogState, notice,
  });
  useCanvasErrorGuards(errorStore);
  useCrewCanvasWindowEvents(onEdgesChange, dialogState.setDialogOpen);
  const handleInit = useCrewFlowInit(reactFlowInstanceRef, props.onInit);
  const displayNodes = useMemo(() => selectCrewCanvasNodes(nodes), [nodes]);
  const displayEdges = useMemo(() => selectCrewCanvasEdges(nodes, edges), [edges, nodes]);

  return (
    <Box sx={{ width: '100%', height: '100%', display: 'flex', flexDirection: 'column', position: 'relative', background: 'transparent' }}>
      <CanvasErrorOverlay errorStore={errorStore} />
      {isRendering ? <CanvasLoading isDarkMode={isDarkMode} /> : (
        <CrewFlowSurface
          nodes={nodes} edges={edges} displayNodes={displayNodes} displayEdges={displayEdges}
          setNodes={setNodes} setEdges={props.setEdges}
          onNodesChange={handleNodesChange} onEdgesChange={handleEdgesChange} onConnect={props.onConnect}
          onSelectionChange={props.onSelectionChange} onPaneContextMenu={props.onPaneContextMenu}
          onInit={handleInit} isDarkMode={isDarkMode}
        />
      )}
      {/* Back to the flow this crew belongs to. Renders nothing when it does
          not apply, which is most of the time. */}
      <FlowBackLink />
      <CanvasSuccessSnackbar notice={notice} />
      <CrewCanvasDialogs dialogs={dialogState.dialogs} setDialogOpen={dialogState.setDialogOpen} actions={actions} tools={tools} />
    </Box>
  );
};

export default memo(CrewCanvas);
