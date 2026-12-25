import type { Dispatch, SetStateAction } from 'react';
import { apiClient } from '../../../../shared/api/client';
import { MemoryBackendService } from '../../../../api/memory/MemoryBackendService';
import {
  MemoryBackendType,
  type LakebaseMemoryConfig,
  type MemoryBackendConfig,
} from '../../../../types/config/memoryBackend';
import type { SetSavedConfig, StatusMessage } from './types';

export type UpdateMemoryConfig = (updates: Partial<MemoryBackendConfig>) => void;

export interface LakebasePersistDeps {
  cognitiveConfig: MemoryBackendConfig['cognitive_config'];
  updateConfig: UpdateMemoryConfig;
  setSavedConfig: SetSavedConfig;
}

const errorText = (error: unknown): string => (error instanceof Error ? error.message : 'Unknown error');

/** Persists the Lakebase config (Save Configuration button). */
export const saveLakebaseConfigFlow = async (
  lakebaseConfig: LakebaseMemoryConfig,
  deps: LakebasePersistDeps,
): Promise<StatusMessage> => {
  try {
    const saveResult = await apiClient.post<{ backend_id: string }>('/memory-backend/lakebase/save-config', {
      lakebase_config: lakebaseConfig,
      cognitive_config: deps.cognitiveConfig,
    });
    deps.setSavedConfig({ backend_id: saveResult.data.backend_id });
    deps.updateConfig({
      backend_type: MemoryBackendType.LAKEBASE,
      lakebase_config: lakebaseConfig,
    });
    return { success: true, message: 'Configuration saved successfully' };
  } catch (error) {
    return { success: false, message: `Failed to save configuration: ${errorText(error)}` };
  }
};

/** Saves the config with tables_initialized set. Resolves to an error message, or null on success. */
const persistTablesInitialized = async (
  lakebaseConfig: LakebaseMemoryConfig,
  deps: LakebasePersistDeps,
): Promise<string | null> => {
  try {
    const saveResult = await apiClient.post<{ backend_id: string }>('/memory-backend/lakebase/save-config', {
      lakebase_config: {
        ...lakebaseConfig,
        tables_initialized: true,
      },
      cognitive_config: deps.cognitiveConfig,
    });
    deps.setSavedConfig({ backend_id: saveResult.data.backend_id });
    deps.updateConfig({
      backend_type: MemoryBackendType.LAKEBASE,
      lakebase_config: { ...lakebaseConfig, tables_initialized: true },
    });
    return null;
  } catch (saveError) {
    console.error('Failed to save Lakebase config:', saveError);
    return errorText(saveError);
  }
};

export interface InitializeTablesDeps extends LakebasePersistDeps {
  setLakebaseConfig: Dispatch<SetStateAction<LakebaseMemoryConfig>>;
  loadTableStats: (instanceName: string) => Promise<void>;
}

/** Creates the memory tables, persists the config, then refreshes table status. */
export const initializeLakebaseTablesFlow = async (
  lakebaseConfig: LakebaseMemoryConfig,
  deps: InitializeTablesDeps,
): Promise<StatusMessage> => {
  const result = await MemoryBackendService.initializeLakebaseTables({
    instance_name: lakebaseConfig.instance_name,
    embedding_dimension: lakebaseConfig.embedding_dimension,
    memory_table: lakebaseConfig.memory_table,
  });
  if (!result.success) {
    return { success: false, message: result.message };
  }

  deps.setLakebaseConfig(prev => ({ ...prev, tables_initialized: true }));

  const saveErrorMessage = await persistTablesInitialized(lakebaseConfig, deps);

  if (lakebaseConfig.instance_name) {
    await deps.loadTableStats(lakebaseConfig.instance_name);
  }

  if (saveErrorMessage) {
    return {
      success: false,
      message: `Tables initialized, but saving the configuration failed: ${saveErrorMessage}. The config will not persist on refresh.`,
    };
  }
  return { success: true, message: result.message };
};
