import React, { useState } from 'react';
import { Handle, Position } from 'reactflow';
import { Box } from '@mui/material';
import { useBuilderDirtyState } from '../../../../hooks/workflow/useBuilderDirtyState';
import { useUILayoutStore } from '../../../../store/uiLayout';
import type { TaskNodeViewData } from './taskNode/taskNodeTypes';
import { hasKnowledgeSearchTool, mcpServersOf } from './taskNode/taskNodeModel';
import { getTaskNodeStyles } from './taskNode/taskNodeStyles';
import { useAssignedAgent, useTaskNodeTools, useTaskStatus } from './taskNode/hooks/useTaskNodeData';
import {
  useActionTooltips,
  useTaskNodeCanvasActions,
  useTaskNodeEditing,
  useTaskSavedHandler,
} from './taskNode/hooks/useTaskNodeActions';
import { useQuickToolDialog } from './taskNode/hooks/useQuickToolDialog';
import { KnowledgeSearchIndicator, TaskNodeActionButtons, TaskNodeHeading, TaskStatusBadge } from './taskNode/TaskNodeParts';
import { TaskNodeErrorOverlay, TaskNodeFooter, TaskNodeLoadingOverlay } from './taskNode/TaskNodeFooter';
import TaskNodeDialogs from './taskNode/TaskNodeDialogs';

export type { TaskNodeData } from './taskNode/taskNodeTypes';

interface TaskNodeProps {
  data: TaskNodeViewData;
  id: string;
}

const HANDLE_COLOR = '#77838D';

const targetHandleStyle = (visible: boolean): React.CSSProperties => ({
  background: HANDLE_COLOR,
  width: '7px',
  height: '7px',
  opacity: visible ? 1 : 0,
  pointerEvents: visible ? 'all' : 'none'
});

// Handle context menu (right-click) to prevent browser default menu
const handleContextMenu = (event: React.MouseEvent) => {
  event.preventDefault();
  event.stopPropagation();
};

const TaskNode: React.FC<TaskNodeProps> = ({ data, id }) => {
  const [isEditing, setIsEditing] = useState(false);
  const assignedAgent = useAssignedAgent(isEditing, id);
  const availableTools = useTaskNodeTools(isEditing);
  const tooltips = useActionTooltips(isEditing);
  // Tab dirty state management
  const { markCurrentTabDirty } = useBuilderDirtyState();
  // Get current layout orientation
  const layoutOrientation = useUILayoutStore(state => state.layoutOrientation);
  const taskStatus = useTaskStatus(data.taskId, data.label);
  const { handleDelete, handleRightHandleDoubleClick } = useTaskNodeCanvasActions(id, tooltips.closeTooltips);
  const { isSelected, handleEditClick, handleNodeClick } = useTaskNodeEditing(id, tooltips.closeTooltips, setIsEditing);
  const quickTools = useQuickToolDialog(id, data, markCurrentTabDirty);
  const handleTaskSaved = useTaskSavedHandler(id, markCurrentTabDirty, setIsEditing);
  const status = taskStatus?.status;

  return (
    <>
      {/* Top handle - visible only in vertical layout */}
      <Handle type="target" position={Position.Top} id="top" style={targetHandleStyle(layoutOrientation === 'vertical')} />
      {/* Left handle - visible only in horizontal layout */}
      <Handle type="target" position={Position.Left} id="left" style={targetHandleStyle(layoutOrientation === 'horizontal')} />
      <Box
        sx={getTaskNodeStyles({ status, error: data.error, loading: data.loading, isSelected })}
        onClick={handleNodeClick}
        onContextMenu={handleContextMenu}
        data-taskid={data.taskId}
        data-label={data.label}
        data-nodeid={id}
        data-nodetype="task"
        data-selected={isSelected ? 'true' : 'false'}
      >
        {/* Knowledge source indicator - shows when task has knowledge search tool */}
        {hasKnowledgeSearchTool(data.tools) && <KnowledgeSearchIndicator />}
        {taskStatus && <TaskStatusBadge status={taskStatus.status} />}
        <TaskNodeActionButtons tooltips={tooltips} onEdit={handleEditClick} onDelete={handleDelete} />
        <TaskNodeHeading icon={data.icon} label={data.label} description={data.description} status={status} />
        <TaskNodeFooter
          toolCount={Array.isArray(data.tools) ? data.tools.length : 0}
          mcpServerCount={mcpServersOf(data.tool_configs).length}
          humanInput={data.config?.human_input}
          onToolsClick={quickTools.handleToolsClick}
          onMcpClick={quickTools.handleMcpClick}
        />
        {data.loading && <TaskNodeLoadingOverlay />}
        {data.error && <TaskNodeErrorOverlay message={data.errorMessage} />}
      </Box>
      <Handle
        type="source"
        position={Position.Right}
        style={{ background: HANDLE_COLOR, width: '7px', height: '7px' }}
        onDoubleClick={handleRightHandleDoubleClick}
      />
      <TaskNodeDialogs
        id={id}
        data={data}
        isEditing={isEditing}
        setIsEditing={setIsEditing}
        assignedAgent={assignedAgent}
        availableTools={availableTools}
        onTaskSaved={handleTaskSaved}
        quickTools={quickTools}
      />
    </>
  );
};

export default React.memo(TaskNode);
