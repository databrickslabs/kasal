/**
 * The designer's two canvases: the crew canvas (the flow manager) and the
 * flow canvas (on the selected session canvas), kept in sync with the
 * selected session.
 */
import { useFlowManager } from '../../../../hooks/workflow/useFlowManager';
import { useBuilderCanvasSync } from '../../../../hooks/workflow/useBuilderCanvasSync';
import { useBuilderExecutionSync } from '../../../../hooks/workflow/useBuilderExecutionSync';
import { useAgentManager } from '../../../../hooks/workflow/useAgentManager';
import { useTaskManager } from '../../../../hooks/workflow/useTaskManager';
import { useActiveCanvas, useFlowCanvasState } from './useCanvasState';

export const useDesignerCanvases = (showErrorMessage: (message: string) => void) => {
  const activeCanvasState = useActiveCanvas();

  // Use flow store for node/edge management (crew canvas)
  const crew = useFlowManager({ showErrorMessage });
  const flow = useFlowCanvasState(activeCanvasState);

  // Use tab sync to keep tabs and flow manager in sync
  useBuilderCanvasSync({ nodes: crew.nodes, edges: crew.edges, setNodes: crew.setNodes, setEdges: crew.setEdges });

  // Use tab execution sync to keep execution config (process type, reasoning, etc.) in sync per tab
  useBuilderExecutionSync();

  const { handleAgentSelect } = useAgentManager({ setNodes: crew.setNodes });
  const { handleTaskSelect } = useTaskManager({ setNodes: crew.setNodes });

  return { activeCanvasState, crew, flow, handleAgentSelect, handleTaskSelect };
};
