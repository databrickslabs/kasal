import React, { useCallback, useEffect, useState } from 'react';
import { useReactFlow } from 'reactflow';
import { Task } from '../../../../../../api/workflow/TaskService';
import { findTaskNodeBelow, nodeDataFromSavedTask, taskToTaskEdge } from '../taskNodeModel';

/** Edit/Delete tooltips, closed whenever the edit form opens. */
export const useActionTooltips = (isEditing: boolean) => {
  const [editTooltipOpen, setEditTooltipOpen] = useState(false);
  const [deleteTooltipOpen, setDeleteTooltipOpen] = useState(false);
  const closeTooltips = useCallback(() => {
    setEditTooltipOpen(false);
    setDeleteTooltipOpen(false);
  }, []);
  // Add effect to close tooltips when dialog opens/closes
  useEffect(() => {
    if (isEditing) {
      closeTooltips();
    }
  }, [isEditing, closeTooltips]);
  return { editTooltipOpen, setEditTooltipOpen, deleteTooltipOpen, setDeleteTooltipOpen, closeTooltips };
};

export type ActionTooltips = ReturnType<typeof useActionTooltips>;

/** Delete the node, or wire it to the task directly below it. */
export const useTaskNodeCanvasActions = (id: string, closeTooltips: () => void) => {
  const { setNodes, setEdges, getNodes, getEdges } = useReactFlow();
  const handleDelete = useCallback(() => {
    closeTooltips();
    setNodes(nodes => nodes.filter(node => node.id !== id));
    setEdges(edges => edges.filter(edge =>
      edge.source !== id && edge.target !== id
    ));
  }, [id, setNodes, setEdges, closeTooltips]);

  const handleRightHandleDoubleClick = useCallback(() => {
    const nodes = getNodes();
    const edges = getEdges();
    const currentNode = nodes.find(node => node.id === id);
    if (!currentNode) {
      return;
    }
    const taskNodeBelow = findTaskNodeBelow(currentNode, nodes);
    // Only connect when the connection does not exist yet
    if (taskNodeBelow && !edges.some(edge => edge.source === id && edge.target === taskNodeBelow.id)) {
      const newEdge = taskToTaskEdge(id, taskNodeBelow.id);
      setEdges(edges => [...edges, newEdge]);
    }
  }, [id, getNodes, getEdges, setEdges]);

  return { handleDelete, handleRightHandleDoubleClick };
};

/** Opening the task form: from the edit button, or a left-click on the card body. */
export const useTaskNodeEditing = (id: string, closeTooltips: () => void, setIsEditing: (open: boolean) => void) => {
  // Local selection state
  const [isSelected, setIsSelected] = useState(false);
  const handleEditClick = useCallback(() => {
    closeTooltips();
    if (document.activeElement) { (document.activeElement as HTMLElement).blur(); }
    setIsEditing(true);
  }, [closeTooltips, setIsEditing]);

  // Enhanced click handler: left-click opens form, right-click enables dragging
  const handleNodeClick = useCallback((event: React.MouseEvent) => {
    // Completely stop event propagation
    event.preventDefault();
    event.stopPropagation();
    // Check if the click was on an interactive element
    const target = event.target as HTMLElement;
    if (target.closest('button') || target.closest('.action-buttons')) return;
    if (event.button === 0) {
      // Left-click: Open task form for editing
      console.log(`TaskNode left-click on ${id} - opening edit form`);
      handleEditClick();
    } else if (event.button === 2) {
      // Right-click: Enable dragging by selecting the node
      console.log(`TaskNode right-click on ${id} - enabling drag mode`);
      setIsSelected(prev => !prev);
    }
  }, [id, handleEditClick]);

  return { isSelected, handleEditClick, handleNodeClick };
};

/** Writes a task saved from the form back onto its node. */
export const useTaskSavedHandler = (id: string, markCurrentTabDirty: () => void, setIsEditing: (open: boolean) => void) => {
  const { setNodes } = useReactFlow();
  return useCallback((savedTask: Task) => {
    // Mark tab as dirty since task was modified
    markCurrentTabDirty();
    // Update the node with the saved task data
    setNodes(nodes => nodes.map(node => (
      node.id === id ? { ...node, data: nodeDataFromSavedTask(node.data, savedTask) } : node
    )));
    setIsEditing(false);
  }, [id, setNodes, markCurrentTabDirty, setIsEditing]);
};
