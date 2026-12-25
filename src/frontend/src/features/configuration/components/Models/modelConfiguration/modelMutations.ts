/**
 * Model loading and mutations of Configuration → Models. Each mutation flags
 * `saving`, calls ModelService, stores the refreshed list and reports the
 * outcome with a toast; successful ones end in `modelsChanged`.
 */

import type { useTranslation } from 'react-i18next';
import toast from 'react-hot-toast';

import { ModelService } from '../../../../../api/config/ModelService';
import type { ModelConfig, Models } from '../../../../../types/config/models';
import { onlyGloballyEnabled } from './modelConfigModel';

export interface ModelLoadSetters {
  setLoading: (loading: boolean) => void;
  setModels: (models: Models) => void;
  setError: (error: string | null) => void;
}

export interface ModelMutationContext extends ModelLoadSetters {
  isSystemView: boolean;
  setSaving: (saving: boolean) => void;
  /** Tells open chats, builders and other tabs that the models list changed. */
  modelsChanged: () => void;
  t: ReturnType<typeof useTranslation>['t'];
}

export async function fetchModels(isSystemView: boolean, setters: ModelLoadSetters): Promise<void> {
  const { setLoading, setModels, setError } = setters;
  try {
    setLoading(true);
    const modelService = ModelService.getInstance();
    if (isSystemView) {
      const fetchedModels = await modelService.getGlobalModels();
      setModels(fetchedModels);
    } else {
      // Workspace view: only show models that are enabled globally
      const [workspaceModels, globalModels] = await Promise.all([
        modelService.getModels(true),
        modelService.getGlobalModels(),
      ]);

      setModels(onlyGloballyEnabled(workspaceModels, globalModels));
    }
  } catch (err) {
    setError(err instanceof Error ? err.message : 'Failed to fetch models');
  } finally {
    setLoading(false);
  }
}

/** Creates (POST) a new model or saves an existing one, then reloads the list. */
export async function saveModel(
  key: string,
  model: ModelConfig,
  isNewModel: boolean,
  ctx: ModelMutationContext & { closeEditor: () => void },
): Promise<void> {
  try {
    ctx.setSaving(true);
    const modelService = ModelService.getInstance();

    if (isNewModel) {
      // For new models, use POST directly via the service's createModel method
      await modelService.createModel(key, model);
    } else {
      // For existing models, use the existing saveModels method
      await modelService.saveModels({ [key]: model });
    }

    const updatedModels = ctx.isSystemView
      ? await modelService.getGlobalModels()
      : await modelService.getModels(true);
    ctx.setModels(updatedModels);
    ctx.closeEditor();

    // Notify other components that models have changed
    ctx.modelsChanged();
  } catch (err) {
    console.error('Error saving model:', err);
    ctx.setError(err instanceof Error ? err.message : 'Failed to save model');
  } finally {
    ctx.setSaving(false);
  }
}

/** A background refresh after a delay to ensure consistency. */
function scheduleBackgroundRefresh(modelService: ModelService, ctx: ModelMutationContext): void {
  setTimeout(() => {
    modelService.getGlobalModels()
      .then(refreshedModels => {
        ctx.setModels(refreshedModels);
        ctx.modelsChanged();
      })
      .catch(err => {
        console.warn('[ModelConfiguration] Background refresh failed:', err);
      });
  }, 2000); // 2 second delay
}

export async function deleteModel(key: string, ctx: ModelMutationContext): Promise<void> {
  try {
    ctx.setSaving(true);

    // Use ModelService as the proper service layer
    const modelService = ModelService.getInstance();
    await modelService.deleteModel(key);

    // Refresh from global models after deletion (system view only)
    const refreshed = await modelService.getGlobalModels();
    ctx.setModels(refreshed);

    // Show success message
    toast.success(
      ctx.t('configuration.models.modelDeleted', { defaultValue: 'Model deleted successfully' })
    );

    // Notify other components that models have changed
    ctx.modelsChanged();

    // Schedule a background refresh after a delay to ensure consistency
    scheduleBackgroundRefresh(modelService, ctx);
  } catch (err) {
    console.error('Error deleting model:', err);
    ctx.setError(err instanceof Error ? err.message : 'Failed to delete model');

    toast.error(
      ctx.t('configuration.models.deleteFailed', { defaultValue: 'Failed to delete model' })
    );
  } finally {
    ctx.setSaving(false);
  }
}

/** Flips the model globally (system view) or for this workspace, then reloads the list. */
export async function toggleModel(key: string, enabled: boolean, ctx: ModelMutationContext): Promise<void> {
  try {
    ctx.setSaving(true);
    const modelService = ModelService.getInstance();

    if (ctx.isSystemView) {
      await modelService.enableGlobalModel(key, enabled);
      const updatedModels = await modelService.getGlobalModels();
      ctx.setModels(updatedModels);
    } else {
      await modelService.enableModel(key, enabled);
      const [updatedModels, globalModels] = await Promise.all([
        modelService.getModels(true),
        modelService.getGlobalModels(),
      ]);
      ctx.setModels(onlyGloballyEnabled(updatedModels, globalModels));
    }

    toast.success(
      enabled
        ? ctx.t('configuration.models.modelEnabled', { defaultValue: 'Model enabled successfully' })
        : ctx.t('configuration.models.modelDisabled', { defaultValue: 'Model disabled successfully' })
    );

    // Notify other components that models have changed
    ctx.modelsChanged();
  } catch (err) {
    console.error(`Error toggling model ${key}:`, err);
    ctx.setError(err instanceof Error ? err.message : 'Failed to update model status');
    toast.error(
      ctx.t('configuration.models.toggleFailed', { defaultValue: 'Failed to toggle model status' })
    );
  } finally {
    ctx.setSaving(false);
  }
}

interface BulkToggleMessages {
  successKey: string;
  successDefault: string;
  failureLog: string;
  failureError: string;
  failureKey: string;
}

const ENABLE_ALL: BulkToggleMessages = {
  successKey: 'configuration.models.allModelsEnabled',
  successDefault: 'All models have been enabled',
  failureLog: 'Error enabling all models:',
  failureError: 'Failed to enable all models',
  failureKey: 'configuration.models.enableAllFailed',
};

const DISABLE_ALL: BulkToggleMessages = {
  successKey: 'configuration.models.allModelsDisabled',
  successDefault: 'All models have been disabled',
  failureLog: 'Error disabling all models:',
  failureError: 'Failed to disable all models',
  failureKey: 'configuration.models.disableAllFailed',
};

async function setAllModels(
  run: (modelService: ModelService) => Promise<Models>,
  messages: BulkToggleMessages,
  ctx: ModelMutationContext,
): Promise<void> {
  try {
    ctx.setSaving(true);
    const modelService = ModelService.getInstance();
    const updatedModels = await run(modelService);
    ctx.setModels(updatedModels);
    ctx.setError(null);

    // Show success feedback to the user
    toast.success(
      ctx.t(messages.successKey, { defaultValue: messages.successDefault })
    );

    // Notify other components that models have changed
    ctx.modelsChanged();
  } catch (err) {
    console.error(messages.failureLog, err);
    ctx.setError(err instanceof Error ? err.message : messages.failureError);

    // Show error feedback
    toast.error(
      ctx.t(messages.failureKey, { defaultValue: messages.failureError })
    );
  } finally {
    ctx.setSaving(false);
  }
}

export function enableAllModels(ctx: ModelMutationContext): Promise<void> {
  return setAllModels(modelService => modelService.enableAllModels(), ENABLE_ALL, ctx);
}

export function disableAllModels(ctx: ModelMutationContext): Promise<void> {
  return setAllModels(modelService => modelService.disableAllModels(), DISABLE_ALL, ctx);
}
