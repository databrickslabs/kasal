/**
 * Page state of Configuration → Models: the shared model-config store, the
 * provider filter of the global view, the delete confirmation, and the
 * handlers that run the mutations in `modelMutations`.
 */

import React, { useEffect } from 'react';
import { useTranslation } from 'react-i18next';

import type { ModelConfig, Models } from '../../../../../types/config/models';
import { useModelConfig } from '../../../../../hooks/global/useModelConfig';
import { notifyModelsChanged } from '../../../../../store/models';
import { type EditableModel, filterModels, uniqueProviders } from './modelConfigModel';
import {
  type ModelMutationContext,
  deleteModel,
  disableAllModels,
  enableAllModels,
  fetchModels,
  saveModel,
  toggleModel,
} from './modelMutations';

const PROVIDER_FILTER_STORAGE_KEY = 'models_global_providerFilter';

/** The global view's provider filter, persisted in localStorage. */
function useProviderFilter(isSystemView: boolean, models: Models) {
  const [providerFilter, setProviderFilter] = React.useState<string>('all');
  const providers = React.useMemo(() => uniqueProviders(models), [models]);

  // Persist provider filter selection for Global view
  useEffect(() => {
    if (isSystemView) {
      const saved = localStorage.getItem(PROVIDER_FILTER_STORAGE_KEY);
      if (saved) setProviderFilter(saved);
    }
  }, [isSystemView]);

  useEffect(() => {
    if (isSystemView) {
      localStorage.setItem(PROVIDER_FILTER_STORAGE_KEY, providerFilter);
    }
  }, [isSystemView, providerFilter]);

  return { providerFilter, setProviderFilter, uniqueProviders: providers };
}

export function useModelConfiguration(isSystemView: boolean) {
  const { t } = useTranslation();
  const store = useModelConfig();
  const { setLoading, setModels, setError, setEditDialogOpen, setCurrentEditModel, setIsNewModel } = store;
  const [modelToDelete, setModelToDelete] = React.useState<string | null>(null);
  const filter = useProviderFilter(isSystemView, store.models);

  useEffect(() => {
    fetchModels(isSystemView, { setLoading, setModels, setError });
  }, [setLoading, setModels, setError, isSystemView]);

  // Every mutation below ends here: open chats, builders and other tabs pick
  // up the new list from the shared models store without a reload.
  const modelsChanged = () => {
    store.incrementRefreshKey();
    void notifyModelsChanged();
  };
  const ctx: ModelMutationContext = {
    isSystemView, setLoading, setModels, setError, setSaving: store.setSaving, modelsChanged, t,
  };
  const openEditor = (model: EditableModel | null, isNew: boolean) => {
    setIsNewModel(isNew);
    setCurrentEditModel(model);
    setEditDialogOpen(true);
  };
  const closeEditor = () => {
    setCurrentEditModel(null);
    setEditDialogOpen(false);
  };

  return {
    ...store,
    ...filter,
    modelToDelete,
    setModelToDelete,
    filteredModels: filterModels(store.models, store.searchTerm, isSystemView, filter.providerFilter),
    handleSaveModel: (key: string, model: ModelConfig) =>
      saveModel(key, model, store.isNewModel, { ...ctx, closeEditor }),
    handleAddModel: () => openEditor(null, true),
    handleEditModel: (model: EditableModel) => openEditor(model, false),
    handleDeleteModel: (key: string) => deleteModel(key, ctx),
    handleToggleModel: (key: string, enabled: boolean) => toggleModel(key, enabled, ctx),
    handleEnableAllModels: () => enableAllModels(ctx),
    handleDisableAllModels: () => disableAllModels(ctx),
  };
}

export type ModelConfigurationState = ReturnType<typeof useModelConfiguration>;
