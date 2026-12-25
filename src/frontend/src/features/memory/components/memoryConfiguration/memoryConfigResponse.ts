import type { Dispatch, SetStateAction } from 'react';
import {
  MemoryBackendType,
  type DatabricksMemoryConfig,
} from '../../../../types/config/memoryBackend';
import { apiClient } from '../../../../shared/api/client';
import { savedConfigFromDatabricks } from './memoryConfigMappers';
import type { UpdateMemoryConfig } from './lakebaseFlows';
import type { LakebaseController } from './useLakebaseMemory';
import type { MemoryConfigData, MemoryMode, SetSavedConfig } from './types';

export interface ConfigResponseDeps {
  updateConfig: UpdateMemoryConfig;
  setMode: Dispatch<SetStateAction<MemoryMode>>;
  setSavedConfig: SetSavedConfig;
  lakebase: Pick<
    LakebaseController,
    'setLakebaseConfig' | 'setInstanceSearch' | 'loadLakebaseTableStats' | 'loadLakebaseInstances'
  >;
}

const applyDatabricksConfig = (
  configData: MemoryConfigData,
  config: DatabricksMemoryConfig,
  deps: ConfigResponseDeps,
) => {
  console.log('Databricks Config:', config);
  console.log('Config endpoint_name:', config.endpoint_name);
  console.log('Config document_endpoint_name:', config.document_endpoint_name);
  console.log('Config memory_index:', config.memory_index);

  const savedInfo = savedConfigFromDatabricks(config, configData.id);
  console.log('SavedInfo:', savedInfo);
  deps.setSavedConfig(savedInfo);
  deps.setMode('lakebase');
};

const applyLakebaseConfig = (configData: MemoryConfigData, deps: ConfigResponseDeps) => {
  const { lakebase } = deps;
  // Lakebase backend
  deps.setSavedConfig({ backend_id: configData.id });
  if (configData.lakebase_config) {
    lakebase.setLakebaseConfig(configData.lakebase_config);
    // Always refresh table stats from the live instance so tables_initialized
    // reflects reality (the persisted flag can lag behind if the user saved
    // before initializing tables).
    if (configData.lakebase_config.instance_name) {
      lakebase.loadLakebaseTableStats(configData.lakebase_config.instance_name);
    }
  }
  deps.setMode('lakebase');
  // Seed the instance search with the saved name so the Autocomplete
  // displays it (and so loadLakebaseInstances pulls the matching record
  // back into the options list).
  const savedInstance = configData.lakebase_config?.instance_name || '';
  lakebase.setInstanceSearch(savedInstance);
  lakebase.loadLakebaseInstances(savedInstance);
};

/** Hydrates the form state from a persisted memory backend config, whatever its backend type. */
export const applyConfigResponse = (configData: MemoryConfigData, deps: ConfigResponseDeps) => {
  console.log('processConfigResponse - Full configData:', configData);
  console.log('processConfigResponse - backend_type:', configData?.backend_type);
  console.log('processConfigResponse - databricks_config:', configData?.databricks_config);

  // Hydrate the tuning values into the store so the panel reflects the
  // persisted values (recall speed knobs, exploration budget, memory LLM).
  if (configData?.cognitive_config) {
    deps.updateConfig({ cognitive_config: configData.cognitive_config });
  }

  if (configData && configData.backend_type === MemoryBackendType.DATABRICKS && configData.databricks_config) {
    applyDatabricksConfig(configData, configData.databricks_config, deps);
  } else if (configData && configData.backend_type === MemoryBackendType.LAKEBASE) {
    applyLakebaseConfig(configData, deps);
  } else if (configData && configData.backend_type === MemoryBackendType.DEFAULT) {
    // When in disabled mode, clear the saved databricks config but keep the backend_id
    deps.setSavedConfig({ backend_id: configData.id });
    deps.setMode('disabled');
  }
};

/** Reads the workspace host from the backend environment, for display only. */
export const detectWorkspaceUrl = async (setDetectedWorkspaceUrl: Dispatch<SetStateAction<string | null>>) => {
  try {
    // Use the same approach as DatabricksConfiguration to get workspace URL from environment
    const response = await apiClient.get<{ databricks_host?: string }>('/databricks/environment');
    if (response.data?.databricks_host) {
      setDetectedWorkspaceUrl(response.data.databricks_host);
      console.log(`Detected workspace URL from environment: ${response.data.databricks_host}`);
    }
  } catch (error) {
    console.log('Could not detect workspace URL from environment:', error);
  }
};
