import React from 'react';
import { Task } from '../../../../../api/workflow/TaskService';
import { Tool } from '../../../../../api/tools/ToolService';
import { type Agent } from '../../../../../types/workflow/agent';
import BuilderNodeEditor from '../../../assistant/components/BuilderNodeEditor';
import TaskForm from '../TaskForm';
import QuickToolSelectionDialog from '../QuickToolSelectionDialog';
import { mcpServersOf, taskFormDataFromNode } from './taskNodeModel';
import type { TaskNodeViewData } from './taskNodeTypes';
import type { QuickToolDialog } from './hooks/useQuickToolDialog';

interface TaskNodeDialogsProps {
  id: string;
  data: TaskNodeViewData;
  isEditing: boolean;
  setIsEditing: (open: boolean) => void;
  assignedAgent: Agent | undefined;
  availableTools: Tool[];
  onTaskSaved: (task: Task) => void;
  quickTools: QuickToolDialog;
}

/** The task form and the quick tool / MCP picker, each in the builder's side editor. */
const TaskNodeDialogs: React.FC<TaskNodeDialogsProps> = ({
  id, data, isEditing, setIsEditing, assignedAgent, availableTools, onTaskSaved, quickTools,
}) => (
  <>
    <BuilderNodeEditor open={isEditing} kind="task" nodeId={id} label={String(data.label || 'Task')}
      onClose={() => setIsEditing(false)}>
      <TaskForm
        agent={assignedAgent}
        initialData={taskFormDataFromNode(data)}
        onCancel={() => setIsEditing(false)}
        onTaskSaved={onTaskSaved}
        tools={availableTools}
        hideTitle
      />
    </BuilderNodeEditor>
    <BuilderNodeEditor open={quickTools.isToolDialogOpen} kind="capabilities" nodeId={id} label={String(data.label || 'Task')}
      onClose={() => quickTools.setIsToolDialogOpen(false)}>
      <QuickToolSelectionDialog embedded
        open={quickTools.isToolDialogOpen}
        onClose={() => quickTools.setIsToolDialogOpen(false)}
        onApply={quickTools.handleQuickDialogApply}
        currentTools={data.tools || []}
        currentMcpServers={mcpServersOf(data.tool_configs)}
        initialTab={quickTools.toolDialogInitialTab}
      />
    </BuilderNodeEditor>
  </>
);

export default TaskNodeDialogs;
