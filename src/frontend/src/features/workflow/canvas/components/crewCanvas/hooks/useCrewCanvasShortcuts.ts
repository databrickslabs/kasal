import React, { useCallback } from 'react';
import { Connection, Edge, EdgeChange, getConnectedEdges, Node, NodeChange, ReactFlowInstance } from 'reactflow';
import useShortcuts from '../../../../../../hooks/global/useShortcuts';
import { useCrewExecution } from '../../../../../../hooks/workflow/useCrewExecution';
import { useConnectionGenerator } from '../../../../../../hooks/workflow/useConnectionGenerator';
import { useDialogHandlers } from '../../../../../../hooks/workflow/useDialogHandlers';
import { useCanvasEditing } from '../../../hooks/useCanvasEditing';
import type { useCrewCanvasDialogState } from './useCrewCanvasDialogState';
import type { SuccessNotice } from './useSuccessNotice';

export interface CrewCanvasShortcutsOptions {
  nodes: Node[];
  edges: Edge[];
  onNodesChange: (changes: NodeChange[]) => void;
  onEdgesChange: (changes: EdgeChange[]) => void;
  onConnect: (connection: Connection) => void;
  onClearCanvas: () => void;
  onFitView: () => void;
  reactFlowInstanceRef: React.MutableRefObject<ReactFlowInstance | null>;
  dialogState: ReturnType<typeof useCrewCanvasDialogState>;
  notice: SuccessNotice;
}

/** Removes the selected nodes, then the selected edges plus every edge left dangling. */
const useDeleteSelected = (
  edges: Edge[],
  onNodesChange: (changes: NodeChange[]) => void,
  onEdgesChange: (changes: EdgeChange[]) => void,
) => useCallback((selectedNodes: Node[], selectedEdges: Edge[]) => {
  onNodesChange(selectedNodes.map(node => ({ type: 'remove', id: node.id })));
  const connectedEdges = getConnectedEdges(selectedNodes, edges);
  const allEdgesToDelete = new Set([
    ...selectedEdges.map(edge => edge.id),
    ...connectedEdges.map(edge => edge.id),
  ]);
  onEdgesChange(Array.from(allEdgesToDelete).map(edgeId => ({ type: 'remove', id: edgeId })));
}, [onNodesChange, onEdgesChange, edges]);

/** The crew canvas keyboard shortcuts (registered above the flow canvas). */
export const useCrewCanvasShortcuts = (options: CrewCanvasShortcutsOptions) => {
  const { nodes, edges, reactFlowInstanceRef, dialogState, notice } = options;
  const { setDialogOpen } = dialogState;
  const { setSuccessMessage, setShowSuccess } = notice;
  const { handleExecuteCrew } = useCrewExecution();
  const { handleChangeLLM, handleChangeMaxRPM, handleChangeTools } = useDialogHandlers({
    nodes,
    edges,
    setIsLLMSelectionDialogOpen: dialogState.setLLMOpen,
    setIsMaxRPMSelectionDialogOpen: dialogState.setMaxRPMOpen,
    setIsToolDialogOpen: dialogState.setToolsOpen,
    handleExecuteCrew,
    setSuccessMessage,
    setShowSuccess,
  });
  const { handleGenerateConnections } = useConnectionGenerator({
    reactFlowInstanceRef, onConnect: options.onConnect, setSuccessMessage, setShowSuccess,
  });
  const handleGenerateConnectionsWrapper = useCallback(async () => {
    await handleGenerateConnections();
    return Promise.resolve();
  }, [handleGenerateConnections]);
  const notify = useCallback((message: string) => {
    setSuccessMessage(message);
    setShowSuccess(true);
  }, [setSuccessMessage, setShowSuccess]);
  const editing = useCanvasEditing({
    kind: 'crew', nodes, edges, onNodesChange: options.onNodesChange, onEdgesChange: options.onEdgesChange, notify,
  });
  const handleDeleteSelected = useDeleteSelected(edges, options.onNodesChange, options.onEdgesChange);

  useShortcuts({
    ...editing,
    flowInstance: reactFlowInstanceRef.current,
    onDeleteSelected: handleDeleteSelected,
    onClearCanvas: options.onClearCanvas,
    onZoomIn: () => reactFlowInstanceRef.current?.zoomIn(),
    onZoomOut: () => reactFlowInstanceRef.current?.zoomOut(),
    onFitView: options.onFitView,
    // Don't override onExecuteCrew - let useShortcuts use its default handler with workflow store
    onExecuteFlow: () => {
      if (nodes.length === 0 && edges.length === 0) return undefined;
      return handleExecuteCrew(nodes.map(node => ({ ...node })), edges.map(edge => ({ ...edge })));
    },
    onGenerateConnections: handleGenerateConnectionsWrapper,
    onOpenSaveCrew: () => window.dispatchEvent(new CustomEvent('openSaveCrewDialog')),
    onOpenCrewFlowDialog: () => setDialogOpen('crewFlow', true),
    onChangeLLMForAllAgents: handleChangeLLM,
    onChangeMaxRPMForAllAgents: handleChangeMaxRPM,
    onChangeToolsForAllAgents: handleChangeTools,
    onOpenLLMDialog: () => setDialogOpen('llm', true),
    onOpenToolDialog: () => setDialogOpen('tools', true),
    onOpenMaxRPMDialog: () => setDialogOpen('maxRpm', true),
    onOpenMCPConfigDialog: () => setDialogOpen('mcp', true),
    disabled: false,
    useWorkflowStore: true,
    instanceId: 'crew-canvas', // Unique identifier for this instance
    priority: 10, // Higher priority than flow canvas
  });
};
