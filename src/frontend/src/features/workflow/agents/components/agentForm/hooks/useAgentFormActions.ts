/**
 * AgentForm's actions: saving the agent, generating its templates, and
 * changing its tools.
 */
import { useState } from 'react';
import type { SelectChangeEvent } from '@mui/material';
import { AgentService } from '../../../../../../api/workflow/AgentService';
import { GenerateService } from '../../../../../../api/workflow/GenerateService';
import type { Agent, AgentFormProps, Tool } from '../../../../../../types/workflow/agent';
import {
  buildAgentToSave,
  uniqueToolIds,
  type AgentFormData,
  type AgentFormValue,
  type AgentToolSelections,
} from '../agentFormModel';

type UpdateAgent = (agentId: string, updates: Partial<Agent>) => void;
type HandleInputChange = (field: keyof AgentFormData, value: AgentFormValue) => void;

interface AgentFormActionsArgs {
  initialData: AgentFormProps['initialData'];
  formData: AgentFormData;
  handleInputChange: HandleInputChange;
  selections: AgentToolSelections;
  tools: Tool[];
  updateAgent: UpdateAgent;
  onAgentSaved: AgentFormProps['onAgentSaved'];
}

// Update an existing agent, or create a new one
const persistAgent = (agentId: string | undefined, agentToSave: Agent): Promise<Agent | null> =>
  agentId
    ? AgentService.updateAgentFull(agentId, agentToSave)
    : AgentService.createAgent(agentToSave);

export const useAgentFormActions = ({
  initialData, formData, handleInputChange, selections, tools, updateAgent, onAgentSaved,
}: AgentFormActionsArgs) => {
  const [isGeneratingTemplates, setIsGeneratingTemplates] = useState(false);

  const handleSubmit = async () => {
    if (!formData) return;
    const agentToSave = buildAgentToSave(formData, selections, tools);

    setIsGeneratingTemplates(true);
    try {
      const savedAgent = await persistAgent(initialData?.id, agentToSave as Agent);
      if (savedAgent && onAgentSaved) {
        // Update the Zustand store to ensure consistency
        if (savedAgent.id) {
          updateAgent(savedAgent.id, savedAgent);
        }
        onAgentSaved(savedAgent);
      }
    } catch (error) {
      console.error('Error saving agent:', error);
    } finally {
      setIsGeneratingTemplates(false);
    }
  };

  const handleGenerateTemplates = async () => {
    if (!formData.role || !formData.goal || !formData.backstory) return;

    setIsGeneratingTemplates(true);
    try {
      const templates = await GenerateService.generateTemplates({
        role: formData.role,
        goal: formData.goal,
        backstory: formData.backstory,
        model: formData.llm
      });

      if (templates) {
        handleInputChange('system_template', templates.system_template);
        handleInputChange('prompt_template', templates.prompt_template);
        handleInputChange('response_template', templates.response_template);
      }
    } catch (error) {
      console.error('Error generating templates:', error);
    } finally {
      setIsGeneratingTemplates(false);
    }
  };

  const canGenerateTemplates = Boolean(formData.role && formData.goal && formData.backstory);

  return { isGeneratingTemplates, canGenerateTemplates, handleSubmit, handleGenerateTemplates };
};

interface AgentToolPickerArgs {
  agentId: string | undefined;
  selectedTools: string[];
  handleInputChange: HandleInputChange;
  updateAgent: UpdateAgent;
}

export const useAgentToolPicker = ({ agentId, selectedTools, handleInputChange, updateAgent }: AgentToolPickerArgs) => {
  const handleToolsChange = (event: SelectChangeEvent<string[]>) => {
    // NOTE: Knowledge sources are now managed at task level, not agent level
    const uniqueTools = uniqueToolIds(event.target.value);

    // Update the form data
    handleInputChange('tools', uniqueTools);

    // Sync with Zustand store if editing existing agent
    // This ensures the AgentNode displays the correct attachment icon
    if (agentId) {
      updateAgent(agentId, { tools: uniqueTools });
    }
  };

  const handleRemoveTool = (toolIdToRemove: string) => {
    // Create a new array without the removed tool
    const newTools = selectedTools.filter(id => String(id) !== String(toolIdToRemove));

    // Use the existing handleToolsChange to ensure all logic is applied
    handleToolsChange({ target: { value: newTools } } as SelectChangeEvent<string[]>);
  };

  return { handleToolsChange, handleRemoveTool };
};
