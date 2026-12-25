import React from 'react';
import { Agent } from '../../../../../api/workflow/AgentService';
import { Tool } from '../../../../../types/workflow/agent';
import BuilderNodeEditor from '../../../assistant/components/BuilderNodeEditor';
import AgentForm from '../AgentForm';
import LLMSelectionDialog from '../LLMSelectionDialog';
import type { AgentNodeData } from './agentNodeModel';
import type { AgentNodeEditing } from './hooks/useAgentNodeEditing';
import type { useAgentNodeLLMPicker } from './hooks/useAgentNodeActions';

interface AgentNodeDialogsProps {
  id: string;
  data: AgentNodeData;
  tools: Tool[];
  editing: AgentNodeEditing;
  llmPicker: ReturnType<typeof useAgentNodeLLMPicker>;
  onAgentUpdated: (agent: Agent) => void;
}

/** The agent edit form and the quick model picker, each in the builder's side editor. */
const AgentNodeDialogs: React.FC<AgentNodeDialogsProps> = ({ id, data, tools, editing, llmPicker, onAgentUpdated }) => {
  const { isEditing, setIsEditing, agentData } = editing;
  const { isLLMDialogOpen, setIsLLMDialogOpen } = llmPicker;
  const handleAgentSaved = (updatedAgent?: Agent | null) => {
    setIsEditing(false);
    if (updatedAgent) {
      // Mark tab as dirty since agent was modified
      llmPicker.markCurrentTabDirty();
      // Direct update with the received agent data
      onAgentUpdated(updatedAgent);
    }
  };
  return (
    <>
      {isEditing && agentData && (
        <BuilderNodeEditor open={isEditing} kind="agent" nodeId={id} label={String(data.label || data.name || 'Agent')}
          onClose={() => setIsEditing(false)}>
          <AgentForm
            initialData={agentData}
            tools={tools}
            onCancel={() => setIsEditing(false)}
            onAgentSaved={handleAgentSaved}
          />
        </BuilderNodeEditor>
      )}
      <BuilderNodeEditor open={isLLMDialogOpen} kind="model" nodeId={id} label={String(data.label || 'Agent')}
        onClose={() => setIsLLMDialogOpen(false)}>
        <LLMSelectionDialog embedded
          open={isLLMDialogOpen}
          onClose={() => setIsLLMDialogOpen(false)}
          onSelectLLM={llmPicker.handleLLMSelect}
          currentLLM={data.llm}
        />
      </BuilderNodeEditor>
    </>
  );
};

export default AgentNodeDialogs;
