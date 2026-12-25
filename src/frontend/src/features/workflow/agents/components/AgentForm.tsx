import React, { useState } from 'react';
import { Box, Button } from '@mui/material';
import { AgentFormProps } from '../../../../types/workflow/agent';
import { useAgentStore } from '../../../../store/agent';
import { EntityFormFrame, EntityFormHeader } from '../../shared/entityForm/EntityFormFrame';
import { useExpandedFields } from '../../shared/entityForm/hooks/useExpandedFields';
import type { AgentTextField } from './agentForm/agentFormModel';
import { useAgentFormData, useAgentModels, useAgentToolSelections } from './agentForm/hooks/useAgentFormData';
import { useAgentFormActions, useAgentToolPicker } from './agentForm/hooks/useAgentFormActions';
import { AgentBasicFields } from './agentForm/AgentBasicFields';
import { AgentSkillsSection, AgentTemplatesSection } from './agentForm/AgentSkillsAndTemplates';
import { AgentToolsSection } from './agentForm/AgentToolsSection';
import { AgentExecutionSettings, AgentLlmSection } from './agentForm/AgentModelSections';
import { AgentBehaviorSettings } from './agentForm/AgentBehaviorSettings';
import { AgentMemorySection } from './agentForm/AgentMemorySection';
import { AgentFormDialogs } from './agentForm/AgentFormDialogs';
// TODO: Re-enable when knowledge sources are restored
// import { KnowledgeSourcesSection } from './KnowledgeSourcesSection';

const AgentForm: React.FC<AgentFormProps> = ({ initialData, onCancel, onAgentSaved, tools, isCreateMode }) => {
  const updateAgent = useAgentStore(state => state.updateAgent);
  const { formData, setFormData, handleInputChange, patchFormData } = useAgentFormData(initialData);
  const { models, loadingModels } = useAgentModels(setFormData);
  const toolState = useAgentToolSelections(initialData?.tool_configs);
  const expanded = useExpandedFields<AgentTextField>();
  const [showBestPractices, setShowBestPractices] = useState(false);
  const actions = useAgentFormActions({
    initialData, formData, handleInputChange, selections: toolState.selections, tools, updateAgent, onAgentSaved,
  });
  const toolPicker = useAgentToolPicker({
    agentId: initialData?.id, selectedTools: formData.tools, handleInputChange, updateAgent,
  });
  const section = { formData, onChange: handleInputChange };

  const footer = (
    <>
      {onCancel && (
        <Button onClick={onCancel} variant="outlined">
          Cancel
        </Button>
      )}
      <Button onClick={actions.handleSubmit} variant="contained" color="primary">
        Save
      </Button>
    </>
  );

  return (
    <>
      <EntityFormFrame
        isCreateMode={isCreateMode}
        header={<EntityFormHeader title={initialData?.id ? 'Edit Agent' : 'Create New Agent'} onShowBestPractices={() => setShowBestPractices(true)} />}
        footer={footer}
      >
        <Box sx={{ display: 'flex', flexDirection: 'column', gap: 2 }}>
          <AgentBasicFields {...section} onExpand={expanded.openField} />
          <AgentSkillsSection {...section} />
          <AgentTemplatesSection {...section} onExpand={expanded.openField} onGenerate={actions.handleGenerateTemplates}
            canGenerate={actions.canGenerateTemplates} isGenerating={actions.isGeneratingTemplates} />
          <AgentToolsSection tools={tools} selectedTools={formData.tools} toolState={toolState}
            onToolsChange={toolPicker.handleToolsChange} onRemoveTool={toolPicker.handleRemoveTool} />
          {/* Knowledge Sources section removed - now managed at task level */}
          <AgentLlmSection {...section} models={models} loadingModels={loadingModels} onPatch={patchFormData} />
          <AgentExecutionSettings {...section} />
          <AgentBehaviorSettings {...section} />
          <AgentMemorySection {...section} />
          {/* TODO: Re-enable code execution mode in the future: a "Code Execution Mode"
              accordion (Safe (Docker) / Unsafe (Direct)), disabled unless code execution is allowed. */}
        </Box>
      </EntityFormFrame>

      <AgentFormDialogs {...section} isOpen={expanded.isOpen} onClose={expanded.closeField}
        showBestPractices={showBestPractices} onCloseBestPractices={() => setShowBestPractices(false)} />
    </>
  );
};

export default AgentForm;
