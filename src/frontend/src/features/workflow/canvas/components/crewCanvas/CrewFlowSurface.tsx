import React from 'react';
import ReactFlow, {
  Background,
  BackgroundVariant,
  Connection,
  ConnectionMode,
  Edge,
  EdgeChange,
  Node,
  NodeChange,
  OnSelectionChangeParams,
  ReactFlowInstance,
} from 'reactflow';
import { nodeTypes, edgeTypes } from '../nodeTypes';
import ManagerNodeController from '../ManagerNodeController';
import { clearTextSelection } from '../../lib/textSelection';

const CANVAS_EXTENT: [[number, number], [number, number]] = [[-10000, -10000], [10000, 10000]];
const SNAP_GRID: [number, number] = [15, 15];
const DEFAULT_VIEWPORT = { x: 0, y: 0, zoom: 1 };
const PRO_OPTIONS = { hideAttribution: true };
const TRANSPARENT = { background: 'transparent' };

export interface CrewFlowSurfaceProps {
  /** Every canvas node, for the manager node controller. */
  nodes: Node[];
  edges: Edge[];
  /** The crew nodes and edges React Flow renders. */
  displayNodes: Node[];
  displayEdges: Edge[];
  setNodes: (nodes: Node[] | ((nodes: Node[]) => Node[])) => void;
  setEdges: (edges: Edge[] | ((edges: Edge[]) => Edge[])) => void;
  onNodesChange: (changes: NodeChange[]) => void;
  onEdgesChange: (changes: EdgeChange[]) => void;
  onConnect: (connection: Connection) => void;
  onSelectionChange?: (params: OnSelectionChangeParams) => void;
  onPaneContextMenu?: (event: React.MouseEvent) => void;
  onInit: (instance: ReactFlowInstance) => void;
  isDarkMode: boolean;
}

/** The crew React Flow: agents, tasks and the manager node on a dotted background. */
const CrewFlowSurface: React.FC<CrewFlowSurfaceProps> = (props) => (
  <ReactFlow
    key="crew-canvas"
    data-tour="canvas-area"
    nodes={props.displayNodes}
    edges={props.displayEdges}
    onNodesChange={props.onNodesChange}
    onEdgesChange={props.onEdgesChange}
    edgeUpdaterRadius={10}
    reconnectRadius={10}
    onConnect={props.onConnect}
    onSelectionChange={props.onSelectionChange}
    onPaneContextMenu={props.onPaneContextMenu}
    onInit={props.onInit}
    nodeTypes={nodeTypes}
    edgeTypes={edgeTypes}
    connectionMode={ConnectionMode.Loose}
    // Removed automatic fitView to prevent ResizeObserver loops
    // fitView is handled manually in handleInit and via controls
    attributionPosition="bottom-left"
    minZoom={0.01}
    maxZoom={4}
    defaultViewport={DEFAULT_VIEWPORT}
    proOptions={PRO_OPTIONS}
    style={TRANSPARENT}
    nodesDraggable={true}
    nodesConnectable={true}
    elementsSelectable={true}
    edgesFocusable={false}
    selectNodesOnDrag={false}
    selectionOnDrag={false}
    panOnDrag={true}
    translateExtent={CANVAS_EXTENT}
    nodeExtent={CANVAS_EXTENT}
    snapToGrid={false}
    snapGrid={SNAP_GRID}
    multiSelectionKeyCode="Shift"
    selectionKeyCode="Shift"
    onSelectionStart={clearTextSelection}
    onSelectionEnd={clearTextSelection}
    deleteKeyCode="Delete"
    elevateEdgesOnSelect={false}
    elevateNodesOnSelect={true}
  >
    <Background color={props.isDarkMode ? '#333' : '#aaa'} gap={16} size={1} variant={BackgroundVariant.Dots} />
    {/* Manager node controller - handles automatic creation/removal based on process type */}
    <ManagerNodeController nodes={props.nodes} edges={props.edges} setNodes={props.setNodes} setEdges={props.setEdges} />
  </ReactFlow>
);

export default CrewFlowSurface;
