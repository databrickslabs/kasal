import React, { useCallback, useState } from 'react';
import { useReactFlow } from 'reactflow';
import { Agent, AgentService } from '../../../../../../api/workflow/AgentService';
import { useBuilderDirtyState } from '../../../../../../hooks/workflow/useBuilderDirtyState';
import { useUILayoutStore } from '../../../../../../store/uiLayout';
import { agentToTaskEdge, firstUnconnectedTaskNode, nodeDataFromAgent, type AgentNodeData } from '../agentNodeModel';
import type { AgentNodeEditing } from './useAgentNodeEditing';

/** Delete the node, or wire it to the topmost task with no input yet. */
export const useAgentNodeCanvasActions = (id: string) => {
  const { setNodes, setEdges, getNodes, getEdges } = useReactFlow();
  const handleDelete = useCallback(() => {
    setNodes(nodes => nodes.filter(node => node.id !== id));
    setEdges(edges => edges.filter(edge =>
      edge.source !== id && edge.target !== id
    ));
  }, [id, setNodes, setEdges]);

  const handleDoubleClick = useCallback(() => {
    const targetNode = firstUnconnectedTaskNode(getNodes(), getEdges());
    if (!targetNode) return;
    // Get current layout orientation from store
    const { layoutOrientation } = useUILayoutStore.getState();
    const newEdge = agentToTaskEdge(id, targetNode.id, layoutOrientation);
    setEdges(edges => [...edges, newEdge]);
  }, [id, getNodes, getEdges, setEdges]);

  return { handleDelete, handleDoubleClick };
};

/** Write a saved agent back onto its node and into the agent store. */
export const useAgentNodeUpdate = (id: string, data: AgentNodeData, editing: AgentNodeEditing) => {
  const { setNodes } = useReactFlow();
  const { updateAgent, setAgentData } = editing;
  return useCallback(async (updatedAgent: Agent) => {
    try {
      // Update the store cache
      updateAgent(updatedAgent.id?.toString() || data.agentId, updatedAgent);
      // Update the local agentData state if it exists (for when edit dialog is open)
      setAgentData(updatedAgent);
      setNodes(nodes => nodes.map(node => (
        node.id === id ? { ...node, data: { ...node.data, ...nodeDataFromAgent(updatedAgent) } } : node
      )));
    } catch (error) {
      console.error('Failed to update node:', error);
    }
  }, [id, setNodes, updateAgent, data.agentId, setAgentData]);
};

/** The quick model picker opened from the node's LLM badge. */
export const useAgentNodeLLMPicker = (id: string, data: AgentNodeData, editing: AgentNodeEditing) => {
  const { setNodes } = useReactFlow();
  const { markCurrentTabDirty } = useBuilderDirtyState();
  const [isLLMDialogOpen, setIsLLMDialogOpen] = useState(false);
  const { agentData, updateAgent, setAgentData } = editing;

  const handleLLMSelect = useCallback(async (selectedLLM: string) => {
    // Update the node data with the new LLM
    setNodes(nodes => nodes.map(node => (
      node.id === id ? { ...node, data: { ...node.data, llm: selectedLLM } } : node
    )));
    // Update the agent store and persist to backend if we have an agent ID
    if (data.agentId && agentData) {
      const updatedAgent = { ...agentData, llm: selectedLLM };
      updateAgent(data.agentId, updatedAgent);
      setAgentData(updatedAgent);
      try {
        await AgentService.updateAgentFull(data.agentId, updatedAgent);
      } catch (error) {
        console.error('Failed to persist LLM change:', error);
      }
    }
    // Mark tab as dirty since agent was modified
    markCurrentTabDirty();
    setIsLLMDialogOpen(false);
  }, [id, setNodes, data.agentId, agentData, updateAgent, setAgentData, markCurrentTabDirty]);

  const handleLLMBadgeClick = useCallback((event: React.MouseEvent) => {
    event.preventDefault();
    event.stopPropagation();
    setIsLLMDialogOpen(true);
  }, []);

  return { isLLMDialogOpen, setIsLLMDialogOpen, handleLLMSelect, handleLLMBadgeClick, markCurrentTabDirty };
};
