import React, { useCallback, useMemo, useState } from 'react';
import { useReactFlow } from 'reactflow';
import { TaskService } from '../../../../../../api/workflow/TaskService';
import { useErrorStore } from '../../../../../../store/error';
import { toolConfigsWithMcpServers, toolSelectionSaveFailedMessage, unsavedTaskSelectionMessage } from '../taskNodeModel';
import type { TaskNodeViewData } from '../taskNodeTypes';

interface ToolSelection {
  taskId: string;
  label: string;
  tools: string[];
  toolConfigs: Record<string, unknown>;
}

// Persist both tools and MCP in a single API call. A failure here used to be
// console-only: the chips stayed on the node, the database kept the old
// (empty) tool_configs, and the pre-run refresh in crewExecution then merged
// against a row that never got the MCP servers. Surface it instead.
const persistToolSelection = (selection: ToolSelection, showErrorMessage: (message: string) => void) => {
  const { taskId, label } = selection;
  if (!taskId) {
    // No taskId means the task was never persisted, so there is nothing to
    // update — the selection lives on the canvas only. Say so rather than
    // skipping the write silently.
    console.warn(`[TaskNode] Task "${label}" has no taskId; tool/MCP selection not persisted.`);
    showErrorMessage(unsavedTaskSelectionMessage(label));
    return;
  }
  TaskService.updateTask(taskId, {
    tools: selection.tools,
    // Always an object, never `undefined`: JSON drops undefined keys, so
    // clearing the last MCP server never reached the database — the row
    // kept its servers and the next run used them while the badge said 0.
    tool_configs: selection.toolConfigs,
  }).catch(err => {
    console.error('Failed to persist tool/MCP selection:', err);
    showErrorMessage(toolSelectionSaveFailedMessage(label, err));
  });
};

/** The quick tool / MCP picker opened from the node's chips. */
export const useQuickToolDialog = (id: string, data: TaskNodeViewData, markCurrentTabDirty: () => void) => {
  const { setNodes } = useReactFlow();
  // Global error surface — a failed save must not stay console-only
  const showErrorMessage = useErrorStore(state => state.showErrorMessage);
  const [isToolDialogOpen, setIsToolDialogOpen] = useState(false);
  const [toolDialogInitialTab, setToolDialogInitialTab] = useState(0);

  // Tab 0 is tools, tab 1 is MCP servers
  const openOnTab = useCallback((tab: number) => (event: React.MouseEvent) => {
    event.preventDefault();
    event.stopPropagation();
    setToolDialogInitialTab(tab);
    setIsToolDialogOpen(true);
  }, []);
  const handleToolsClick = useMemo(() => openOnTab(0), [openOnTab]);
  const handleMcpClick = useMemo(() => openOnTab(1), [openOnTab]);

  // Handle combined tool + MCP selection from the quick dialog (single API call)
  const handleQuickDialogApply = useCallback((selectedTools: string[], selectedMcpServers: string[]) => {
    const updatedToolConfigs = toolConfigsWithMcpServers(data.tool_configs, selectedMcpServers);
    // Update the node data with both tools and MCP in one state update
    setNodes(nodes => nodes.map(node => (
      node.id === id ? { ...node, data: { ...node.data, tools: selectedTools, tool_configs: updatedToolConfigs } } : node
    )));
    persistToolSelection(
      { taskId: data.taskId, label: data.label, tools: selectedTools, toolConfigs: updatedToolConfigs },
      showErrorMessage,
    );
    // Mark tab as dirty since task was modified
    markCurrentTabDirty();
    setIsToolDialogOpen(false);
  }, [id, data.taskId, data.label, data.tool_configs, setNodes, markCurrentTabDirty, showErrorMessage]);

  return {
    isToolDialogOpen,
    setIsToolDialogOpen,
    toolDialogInitialTab,
    handleToolsClick,
    handleMcpClick,
    handleQuickDialogApply,
  };
};

export type QuickToolDialog = ReturnType<typeof useQuickToolDialog>;
