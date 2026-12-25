/**
 * Saving TaskForm: check the task, build it, create or update it.
 */
import { TaskService, type Task } from '../../../../../../api/workflow/TaskService';
import {
  buildTaskToolConfigs,
  cleanTaskForSave,
  taskSaveValidationError,
  type IsToolSelected,
  type TaskFormProps,
  type TaskToolSelections,
} from '../taskFormModel';

interface TaskSaveArgs {
  formData: Task;
  selections: TaskToolSelections;
  isToolSelected: IsToolSelected;
  setError: (error: string | null) => void;
  onTaskSaved: TaskFormProps['onTaskSaved'];
  onCancel: TaskFormProps['onCancel'];
}

export const useTaskSave = ({ formData, selections, isToolSelected, setError, onTaskSaved, onCancel }: TaskSaveArgs) => {
  const persistTask = async (cleanedFormData: Task) => {
    try {
      // Create or update the task in the database
      const savedTask = formData.id
        ? await TaskService.updateTask(formData.id, cleanedFormData)
        : await TaskService.createTask(cleanedFormData);

      if (onTaskSaved) {
        onTaskSaved(savedTask);
      }

      // Close the form after successful save
      if (onCancel) {
        onCancel();
      }
    } catch (error) {
      console.error('Error saving task:', error);
      setError(error instanceof Error ? error.message : 'Error saving task');
    }
  };

  const validateAndPersist = async () => {
    try {
      // Validate the form data
      const validationError = taskSaveValidationError(
        formData, isToolSelected, selections.genieSpace, selections.agentBricksEndpoint,
      );
      if (validationError) {
        setError(validationError);
        return;
      }

      // Create a cleaned version of the form data
      await persistTask(cleanTaskForSave(formData, buildTaskToolConfigs(selections, isToolSelected)));
    } catch (error) {
      console.error('Error validating task:', error);
      setError('Error validating task configuration.');
    }
  };

  const handleSave = async () => {
    try {
      // Clear any existing error
      setError(null);
      await validateAndPersist();
    } catch (error) {
      console.error('Error in handleSave:', error);
      setError('An unexpected error occurred.');
    }
  };

  return handleSave;
};
