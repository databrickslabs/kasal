/**
 * TaskForm's LLM guardrail: switching it on and off, editing it, and the
 * on-demand "Suggest" of its validation criteria.
 */
import React, { useState } from 'react';
import type { Task } from '../../../../../../api/workflow/TaskService';
import { GenerateService } from '../../../../../../api/workflow/GenerateService';
import { useCrewExecutionStore } from '../../../../../../store/crewExecution';
import type { LLMGuardrailConfig } from '../../../../../../types/workflow/task';
import {
  startingGuardrail,
  suggestedGuardrailOf,
  withGuardrailField,
  withTaskConfig,
} from '../taskFormModel';

export const useTaskGuardrail = (
  initialData: Task | undefined,
  formData: Task,
  setFormData: React.Dispatch<React.SetStateAction<Task>>,
) => {
  // Store the LLM-suggested guardrail (from dispatcher) to use when enabling the toggle
  const [suggestedGuardrail] = useState<LLMGuardrailConfig | null>(() => suggestedGuardrailOf(initialData));

  // On-demand guardrail suggestion (the "Suggest" button) — generates the
  // validation-criteria text from the task's current description + expected
  // output. Never runs automatically; only when the user clicks.
  const [isSuggestingGuardrail, setIsSuggestingGuardrail] = useState(false);
  // The model chosen in the chat input (run config). The suggestion uses the
  // guardrail's explicitly-picked model if set, else this chat-input model —
  // a Databricks model the user already has working auth for. Never the
  // hardcoded codex default.
  const chatInputModel = useCrewExecutionStore((s) => s.selectedModel);

  // Use the LLM-suggested guardrail if available, otherwise use a default.
  // No llm_model is set by default — the guardrail validates with the model
  // selected for the run (the chat-input model). Users can still pick a
  // specific model from the dropdown to override.
  const handleLlmGuardrailToggle = (enabled: boolean) => {
    const llmGuardrail = enabled ? startingGuardrail(suggestedGuardrail) : null;
    setFormData(prev => withTaskConfig(prev, { llm_guardrail: llmGuardrail }));
  };

  // Handle LLM guardrail field changes
  const handleLlmGuardrailChange = (field: keyof LLMGuardrailConfig, value: string) => {
    const currentConfig = formData.config?.llm_guardrail || startingGuardrail(suggestedGuardrail);
    const updatedConfig = withGuardrailField(currentConfig, field, value);
    setFormData(prev => withTaskConfig(prev, { llm_guardrail: updatedConfig }));
  };

  const handleSuggestGuardrail = async () => {
    setIsSuggestingGuardrail(true);
    try {
      const suggestion = await GenerateService.suggestGuardrail(
        formData.description,
        formData.expected_output,
        formData.config?.llm_guardrail?.llm_model || chatInputModel,
      );
      if (suggestion) {
        handleLlmGuardrailChange('description', suggestion);
      }
    } finally {
      setIsSuggestingGuardrail(false);
    }
  };

  return { isSuggestingGuardrail, handleLlmGuardrailToggle, handleLlmGuardrailChange, handleSuggestGuardrail };
};
