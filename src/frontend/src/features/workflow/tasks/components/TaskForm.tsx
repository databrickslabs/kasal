import React, { useState } from 'react';
import { Box, Button, type SelectChangeEvent } from '@mui/material';
import { type Task } from '../../../../api/workflow/TaskService';
import { EntityFormFrame, EntityFormHeader } from '../../shared/entityForm/EntityFormFrame';
import { useExpandedFields } from '../../shared/entityForm/hooks/useExpandedFields';
import TaskGuardrailSection from './TaskGuardrailSection';
import { applyAdvancedConfigChange, initialTaskFormData, withTaskConfig, type AdvancedConfigValue, type TaskFormProps } from './taskForm/taskFormModel';
import { useTaskToolState } from './taskForm/hooks/useTaskToolState';
import { useTaskFormResources } from './taskForm/hooks/useTaskFormResources';
import { useTaskGuardrail } from './taskForm/hooks/useTaskGuardrail';
import { useTaskSave } from './taskForm/hooks/useTaskSave';
import { TaskFormFields, type TaskTextField } from './taskForm/TaskFormFields';
import { TaskToolsSelect } from './taskForm/TaskToolsSelect';
import { TaskKnowledgeFiles } from './taskForm/TaskKnowledgeFiles';
import { TaskToolConfigSections } from './taskForm/TaskToolConfigSections';
import { TaskAdvancedSection } from './taskForm/TaskAdvancedSection';
import { TaskFormDialogs } from './taskForm/TaskFormDialogs';

const TaskForm: React.FC<TaskFormProps> = ({ initialData, onCancel, onTaskSaved, tools, hideTitle, isCreateMode, agent }) => {
  const [formData, setFormData] = useState<Task>(() => initialTaskFormData(initialData));
  const [error, setError] = useState<string | null>(null);
  const [showBestPractices, setShowBestPractices] = useState(false);
  const expanded = useExpandedFields<TaskTextField>();
  const toolState = useTaskToolState(initialData, tools, formData, setFormData);
  const { availableTasks, workspaceUrlFromBackend, llmModels, llmModelsLoading } = useTaskFormResources(setError);
  const guardrail = useTaskGuardrail(initialData, formData, setFormData);
  const handleSave = useTaskSave({
    formData, selections: toolState.selections, isToolSelected: toolState.isToolSelected, setError, onTaskSaved, onCancel,
  });

  const handleInputChange = (field: keyof Task, value: string) => setFormData((prev: Task) => ({ ...prev, [field]: value }));
  const handleAdvancedConfigChange = (field: string, value: AdvancedConfigValue) =>
    setFormData(prev => applyAdvancedConfigChange(prev, field, value));
  const handleToolsChange = (event: SelectChangeEvent<string[]>) => {
    const selectedTools = Array.isArray(event.target.value) ? event.target.value : [event.target.value];
    setFormData(prev => ({ ...prev, tools: selectedTools }));
  };
  const knowledgeSources = agent?.knowledge_sources ?? [];

  const footer = (
    <>
      <Button onClick={onCancel}>Cancel</Button>
      <Button onClick={() => void handleSave()} variant="contained" color="primary"
        disabled={toolState.isGenieSpaceMissing || toolState.isAgentBricksEndpointMissing}>
        Save
      </Button>
    </>
  );

  return (
    <>
      <EntityFormFrame
        isCreateMode={isCreateMode}
        header={<EntityFormHeader title={hideTitle ? undefined : (initialData?.id ? 'Edit Task' : 'Create New Task')} onShowBestPractices={() => setShowBestPractices(true)} />}
        footer={footer}
      >
        <Box component="form" onSubmit={(e: React.FormEvent<HTMLFormElement>) => { e.preventDefault(); void handleSave(); }}
          sx={{ display: 'flex', flexDirection: 'column', gap: 2 }}>
          <TaskFormFields formData={formData} onChange={handleInputChange} onExpand={expanded.openField} />
          <TaskGuardrailSection guardrail={formData.config?.llm_guardrail}
            onToggle={guardrail.handleLlmGuardrailToggle} onSuggest={guardrail.handleSuggestGuardrail}
            suggesting={guardrail.isSuggestingGuardrail} canSuggest={Boolean(formData.description || formData.expected_output)}
            onChange={guardrail.handleLlmGuardrailChange} models={llmModels} modelsLoading={llmModelsLoading}
            maxRetries={formData.config?.max_retries ?? 3}
            onRetriesChange={value => setFormData(previous => withTaskConfig(previous, { max_retries: value }))} />
          <TaskToolsSelect tools={tools} selectedTools={formData.tools} onToolsChange={handleToolsChange} />
          {/* Knowledge Sources / File Attachments Display - Show when agent has uploaded files */}
          {knowledgeSources.length > 0 && <TaskKnowledgeFiles sources={knowledgeSources} />}
          <TaskToolConfigSections toolState={toolState} agent={agent} workspaceUrlFromBackend={workspaceUrlFromBackend} />
          <TaskAdvancedSection formData={formData} onConfigChange={handleAdvancedConfigChange} availableTasks={availableTasks} />
        </Box>
      </EntityFormFrame>
      <TaskFormDialogs error={error} onDismissError={() => setError(null)} formData={formData} onChange={handleInputChange}
        isOpen={expanded.isOpen} onClose={expanded.closeField}
        showBestPractices={showBestPractices} onCloseBestPractices={() => setShowBestPractices(false)} />
    </>
  );
};

export default TaskForm;
