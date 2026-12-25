import { useCallback, useEffect, useState } from 'react';
import { useShallow } from 'zustand/react/shallow';
import { Agent } from '../../../../../../api/workflow/AgentService';
import { useAgentStore } from '../../../../../../store/agent';
import { agentFromNodeData, type AgentNodeData } from '../agentNodeModel';

/**
 * The agent behind a node, kept in the agent store, and the edit dialog's
 * open state. Editing a node without an agent id edits its own data.
 */
export const useAgentNodeEditing = (data: AgentNodeData) => {
  const [isEditing, setIsEditing] = useState(false);
  const [agentData, setAgentData] = useState<Agent | null>(null);
  const { getAgent, updateAgent } = useAgentStore(useShallow(state => ({
    getAgent: state.getAgent,
    updateAgent: state.updateAgent,
  })));

  // Load agent data using store
  useEffect(() => {
    if (data.agentId) {
      const loadAgentData = async () => {
        const agent = await getAgent(data.agentId);
        setAgentData(agent);
      };
      loadAgentData();
    }
  }, [data.agentId, getAgent]);

  const handleEditClick = useCallback(async () => {
    try {
      // Don't manually close tooltips - let them close naturally
      (document.activeElement as HTMLElement | null)?.blur();
      // Try different sources for the agent ID
      const agentIdToUse = data.agentId || data.id || data.agent_id;
      if (!agentIdToUse) {
        console.warn('Agent ID is missing in node data, using data directly:', data);
        setAgentData(agentFromNodeData(data));
        setIsEditing(true);
        return;
      }
      // Use store to get agent data (will fetch if not cached)
      const response = await getAgent(agentIdToUse as string);
      if (response) {
        console.log(`Got agent ${response.name} with ${response.knowledge_sources?.length || 0} knowledge sources`);
        setAgentData(response);
        setIsEditing(true);
      }
    } catch (error) {
      console.error('Failed to fetch agent data:', error);
    }
  }, [data, getAgent]);

  useKnowledgeSourceSync(data, isEditing, agentData, setAgentData);

  return { isEditing, setIsEditing, agentData, setAgentData, handleEditClick, updateAgent };
};

export type AgentNodeEditing = ReturnType<typeof useAgentNodeEditing>;

// Update agentData when node data changes (e.g., after knowledge sources are added)
const useKnowledgeSourceSync = (
  data: AgentNodeData,
  isEditing: boolean,
  agentData: Agent | null,
  setAgentData: React.Dispatch<React.SetStateAction<Agent | null>>,
) => {
  const agentKnowledgeSources = agentData?.knowledge_sources;
  useEffect(() => {
    if (isEditing && data.knowledge_sources !== agentKnowledgeSources) {
      setAgentData(prev => prev ? {
        ...prev,
        knowledge_sources: data.knowledge_sources || []
      } : null);
    }
  }, [data.knowledge_sources, isEditing, agentKnowledgeSources, setAgentData]);
};
