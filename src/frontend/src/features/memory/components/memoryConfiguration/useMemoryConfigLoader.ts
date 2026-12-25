import type { Dispatch, SetStateAction } from 'react';
import { apiClient } from '../../../../shared/api/client';
import { isAxiosNotFound } from './memoryConfigMappers';
import { applyConfigResponse, detectWorkspaceUrl, type ConfigResponseDeps } from './memoryConfigResponse';
import type { MemoryConfigData } from './types';

export interface MemoryConfigLoaderDeps extends ConfigResponseDeps {
  setHasCheckedInitialConfig: Dispatch<SetStateAction<boolean>>;
  setDetectedWorkspaceUrl: Dispatch<SetStateAction<string | null>>;
}

/** Loads the persisted memory backend config on mount and hydrates the form from it. */
export const useMemoryConfigLoader = (deps: MemoryConfigLoaderDeps) => {
  const { setHasCheckedInitialConfig, setDetectedWorkspaceUrl, setMode } = deps;

  const processConfigResponse = (configData: MemoryConfigData) => applyConfigResponse(configData, deps);

  /** Applies the first listed config. Resolves true when one was found and processed. */
  const loadFromConfigList = async (): Promise<boolean> => {
    const allConfigsResponse = await apiClient.get<MemoryConfigData[]>('/memory-backend/configs');
    console.log('All configs response:', allConfigsResponse.data);
    if (allConfigsResponse.data && allConfigsResponse.data.length > 0) {
      processConfigResponse(allConfigsResponse.data[0]);
      setHasCheckedInitialConfig(true);
      return true;
    }
    return false;
  };

  /** Like loadFromConfigList, but a failed list request is logged and reported as "not found". */
  const tryLoadFromConfigList = async (): Promise<boolean> => {
    try {
      return await loadFromConfigList();
    } catch {
      console.log('No memory backend configurations found');
      return false;
    }
  };

  /** The default config endpoint returned an empty body: fall back to the list, else go disabled. */
  const handleEmptyDefaultConfig = async () => {
    if (await tryLoadFromConfigList()) return;
    console.log('No memory backend configuration found - this is normal for new users');
    setMode('disabled');  // Default to disabled when no config exists
    setHasCheckedInitialConfig(true);
  };

  const loadExistingConfig = async () => {
    try {
      // First try to get the default memory backend configuration
      const response = await apiClient.get<MemoryConfigData>('/memory-backend/configs/default');
      console.log('Default config response:', response.data);
      console.log('Response data type:', typeof response.data);
      console.log('Response data keys:', response.data ? Object.keys(response.data) : 'null');
      console.log('Response databricks_config:', response.data?.databricks_config);

      // Check if response is empty (no default config)
      if (!response.data || Object.keys(response.data).length === 0) {
        await handleEmptyDefaultConfig();
        return;
      }

      processConfigResponse(response.data);
      setHasCheckedInitialConfig(true);
    } catch (error) {
      // A 404 means no default config: the first listed config is the fallback
      if (isAxiosNotFound(error) && await tryLoadFromConfigList()) return;
      // Only log actual errors
      console.error('Failed to load existing configuration:', error);
      setMode('disabled');  // Default to disabled on error
      setHasCheckedInitialConfig(true);
    }
  };

  return {
    loadExistingConfig,
    detectWorkspaceUrl: () => detectWorkspaceUrl(setDetectedWorkspaceUrl),
  };
};
