/**
 * What TaskForm loads when it opens: the tasks it can depend on, the workspace
 * URL, and the models a guardrail can validate with.
 */
import { useEffect, useState } from 'react';
import { TaskService, type Task } from '../../../../../../api/workflow/TaskService';
import { DatabricksService } from '../../../../../../api/databricks/DatabricksService';
import { ModelService } from '../../../../../../api/config/ModelService';
import type { ModelConfig } from '../../../../../../types/config/models';

export const useTaskFormResources = (setError: (error: string | null) => void) => {
  const [availableTasks, setAvailableTasks] = useState<Task[]>([]);
  const [workspaceUrlFromBackend, setWorkspaceUrlFromBackend] = useState<string>('');
  // LLM Guardrail state
  const [llmModels, setLlmModels] = useState<Array<{ name: string; config: ModelConfig }>>([]);
  const [llmModelsLoading, setLlmModelsLoading] = useState(false);

  useEffect(() => {
    // Fetch available tasks when component mounts
    const fetchTasks = async () => {
      try {
        const tasks = await TaskService.listTasks();
        setAvailableTasks(tasks);
      } catch (error) {
        console.error('Error fetching tasks:', error);
        setError('Error loading available tasks');
      }
    };

    void fetchTasks();
  }, [setError]);

  useEffect(() => {
    // Fetch workspace URL from backend environment
    const fetchWorkspaceUrl = async () => {
      try {
        const databricksService = DatabricksService.getInstance();
        const envInfo = await databricksService.getDatabricksEnvironment();
        if (envInfo.databricks_host) {
          setWorkspaceUrlFromBackend(envInfo.databricks_host);
        }
      } catch (error) {
        console.error('Error fetching Databricks environment:', error);
      }
    };

    void fetchWorkspaceUrl();
  }, []);

  // Fetch LLM models for guardrail validation
  useEffect(() => {
    const fetchLlmModels = async () => {
      setLlmModelsLoading(true);
      try {
        const modelService = ModelService.getInstance();
        const modelsDict = await modelService.getModels();
        const modelsArray = Object.entries(modelsDict).map(([name, config]) => ({
          name,
          config
        }));
        setLlmModels(modelsArray);
      } catch (error) {
        console.error('Error fetching LLM models:', error);
      } finally {
        setLlmModelsLoading(false);
      }
    };

    void fetchLlmModels();
  }, []);

  return { availableTasks, workspaceUrlFromBackend, llmModels, llmModelsLoading };
};
