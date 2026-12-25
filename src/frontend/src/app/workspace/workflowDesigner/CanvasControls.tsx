/**
 * The canvas toolbar: run, clear, fit and zoom, for whichever canvas is shown.
 */
import React from 'react';
import CanvasTools from '../../sessions/CanvasTools';
import CanvasRunButton from '../../sessions/CanvasRunButton';
import { canvasHasRunnableNodes } from './workflowDesignerModel';
import type { CanvasViewHandlers, CrewCanvasState } from './workflowDesignerTypes';
import type { FlowCanvasState } from './hooks/useCanvasState';
import type { CrewExecutionControls } from './hooks/useCrewExecutionControls';

interface CanvasControlsProps {
  areFlowsVisible: boolean;
  crew: CrewCanvasState;
  flow: FlowCanvasState;
  view: CanvasViewHandlers;
  execution: CrewExecutionControls;
}

const CanvasControls: React.FC<CanvasControlsProps> = ({ areFlowsVisible, crew, flow, view, execution }) => {
  const { crewFlowInstanceRef, flowFlowInstanceRef } = view.instances;
  const visibleInstanceRef = areFlowsVisible ? flowFlowInstanceRef : crewFlowInstanceRef;
  const mode = areFlowsVisible ? 'flow' : 'crew';

  const onRun = () => {
    if (areFlowsVisible) {
      execution.setCrewExecutionNodes(flow.flowNodes);
      execution.setCrewExecutionEdges(flow.flowEdges);
    }
    execution.handleRunClick(mode);
  };

  const onClear = () => {
    if (areFlowsVisible) {
      flow.setFlowNodes([]);
      flow.setFlowEdges([]);
    } else {
      crew.setNodes([]);
      crew.setEdges([]);
    }
  };

  return (
    <CanvasTools
      runControl={<CanvasRunButton
        mode={mode}
        hasNodes={canvasHasRunnableNodes(areFlowsVisible, flow.flowNodes, crew.nodes)}
        edges={areFlowsVisible ? flow.flowEdges : crew.edges}
        onRun={onRun}
      />}
      onClear={onClear}
      onFit={() => areFlowsVisible ? flowFlowInstanceRef.current?.fitView({ padding: 0.2, duration: 300 }) : view.handleUIAwareFitView()}
      onZoomIn={() => visibleInstanceRef.current?.zoomIn({ duration: 200 })}
      onZoomOut={() => visibleInstanceRef.current?.zoomOut({ duration: 200 })}
    />
  );
};

export default CanvasControls;
