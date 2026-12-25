import React, { useCallback } from 'react';
import { Box } from '@mui/material';
import { useUILayoutStore } from '../../../../store/uiLayout';
import { useCrewExecutionStore } from '../../../../store/crewExecution';
import type { AgentNodeData } from './agentNode/agentNodeModel';
import { getAgentNodeStyles } from './agentNode/agentNodeStyles';
import { useAgentNodeEditing } from './agentNode/hooks/useAgentNodeEditing';
import { useAgentNodeTools } from './agentNode/hooks/useAgentNodeTools';
import { useAgentNodeCanvasActions, useAgentNodeLLMPicker, useAgentNodeUpdate } from './agentNode/hooks/useAgentNodeActions';
import AgentNodeHandles from './agentNode/AgentNodeHandles';
import { AgentCapabilityBadges, AgentLlmBadge, AgentNodeHeading } from './agentNode/AgentNodeContent';
import { AgentNodeActionButtons, AgentNodeErrorOverlay, AgentNodeLoadingOverlay } from './agentNode/AgentNodeChrome';
import AgentNodeDialogs from './agentNode/AgentNodeDialogs';

// Handle context menu (right-click) to prevent browser default menu
const handleContextMenu = (event: React.MouseEvent) => {
  event.preventDefault();
  event.stopPropagation();
};

/** Left-click on the card body opens the agent form; clicks on its buttons do not. */
const useNodeBodyClick = (onBodyClick: () => void) => useCallback((event: React.MouseEvent) => {
  // Completely stop event propagation
  event.preventDefault();
  event.stopPropagation();
  // Ignore clicks that bubbled from a Portal (e.g., Dialog backdrop).
  // React synthetic events bubble through Portals in the component tree,
  // but the DOM target won't be inside the node element.
  if (!event.currentTarget.contains(event.target as HTMLElement)) {
    return;
  }
  // Check if the click was on an interactive element
  const target = event.target as HTMLElement;
  if (!target.closest('button') && !target.closest('.action-buttons')) {
    onBodyClick();
  }
}, [onBodyClick]);

// Note: Knowledge source indicators removed from AgentNode
// Knowledge sources are now managed at task level
// Files are stored on agents but displayed on task nodes
const AgentNode: React.FC<{ data: AgentNodeData; id: string }> = ({ data, id }) => {
  const editing = useAgentNodeEditing(data);
  const tools = useAgentNodeTools();
  const { handleDelete, handleDoubleClick } = useAgentNodeCanvasActions(id);
  const handleUpdateNode = useAgentNodeUpdate(id, data, editing);
  const llmPicker = useAgentNodeLLMPicker(id, data, editing);
  // Get current layout orientation and process type
  const layoutOrientation = useUILayoutStore(state => state.layoutOrientation);
  const processType = useCrewExecutionStore(state => state.processType);
  const handleNodeClick = useNodeBodyClick(editing.handleEditClick);

  return (
    <Box
      sx={{
        ...getAgentNodeStyles(data),
        cursor: 'pointer'
      }}
      onClick={handleNodeClick}
      onContextMenu={handleContextMenu}
      data-agentid={data.agentId}
      data-nodeid={id}
      data-nodetype="agent"
      data-selected="false"
    >
      <AgentNodeHandles layoutOrientation={layoutOrientation} processType={processType} onDoubleClick={handleDoubleClick} />
      <AgentNodeHeading label={data.label || data.role || 'Agent'} />
      <AgentLlmBadge llm={data.llm} onClick={llmPicker.handleLLMBadgeClick} />
      <AgentCapabilityBadges data={data} />
      <AgentNodeActionButtons onEdit={editing.handleEditClick} onDelete={handleDelete} />
      {data.loading && <AgentNodeLoadingOverlay />}
      {data.error && <AgentNodeErrorOverlay message={data.errorMessage} />}
      <AgentNodeDialogs
        id={id}
        data={data}
        tools={tools}
        editing={editing}
        llmPicker={llmPicker}
        onAgentUpdated={handleUpdateNode}
      />
    </Box>
  );
};

export default React.memo(AgentNode);
