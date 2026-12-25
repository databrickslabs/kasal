import React from 'react';
import { Handle, Position } from 'reactflow';

const MANAGER_HANDLE_COLOR = '#ff9800';
const TASK_HANDLE_COLOR = '#77838D';

const handleStyle = (background: string, visible: boolean): React.CSSProperties => ({
  background,
  width: '7px',
  height: '7px',
  opacity: visible ? 1 : 0,
  pointerEvents: visible ? 'all' : 'none'
});

interface AgentNodeHandlesProps {
  layoutOrientation?: string;
  processType: string;
  onDoubleClick: () => void;
}

/**
 * Target handles take manager connections and only show in hierarchical mode;
 * source handles take task connections. Each pair shows only the handle the
 * current layout direction uses.
 */
const AgentNodeHandles: React.FC<AgentNodeHandlesProps> = ({ layoutOrientation, processType, onDoubleClick }) => {
  const vertical = layoutOrientation === 'vertical';
  const horizontal = layoutOrientation === 'horizontal';
  const hierarchical = processType === 'hierarchical';
  return (
    <>
      {/* Top handle - for manager connections in vertical layout */}
      <Handle type="target" position={Position.Top} id="top" style={handleStyle(MANAGER_HANDLE_COLOR, vertical && hierarchical)} />
      {/* Left handle - for manager connections in horizontal layout */}
      <Handle type="target" position={Position.Left} id="left" style={handleStyle(MANAGER_HANDLE_COLOR, horizontal && hierarchical)} />
      {/* Bottom handle - visible only in vertical layout */}
      <Handle
        type="source"
        position={Position.Bottom}
        id="bottom"
        style={handleStyle(TASK_HANDLE_COLOR, vertical)}
        onDoubleClick={onDoubleClick}
      />
      {/* Right handle - visible only in horizontal layout */}
      <Handle
        type="source"
        position={Position.Right}
        id="right"
        style={handleStyle(TASK_HANDLE_COLOR, horizontal)}
        onDoubleClick={onDoubleClick}
      />
    </>
  );
};

export default AgentNodeHandles;
