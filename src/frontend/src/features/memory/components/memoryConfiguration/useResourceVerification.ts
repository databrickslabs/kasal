import type { Dispatch, SetStateAction } from 'react';
import { apiClient } from '../../../../shared/api/client';
import type { IndexInfoState, SavedConfigInfo } from '../../../../types/config/memoryBackend';
import {
  buildDatabricksUpdatePayload,
  indexInfoFromError,
  indexInfoFromFailure,
  indexInfoFromResponse,
  reconcileSavedConfig,
} from './memoryConfigMappers';
import type { IndexInfoMap, IndexInfoResponse, SetSavedConfig, VerifiedResources } from './types';

export interface ResourceVerificationDeps {
  savedConfig: SavedConfigInfo | null;
  setSavedConfig: SetSavedConfig;
  setVerifiedResources: Dispatch<SetStateAction<VerifiedResources | null>>;
  setIndexInfoMap: Dispatch<SetStateAction<IndexInfoMap>>;
}

/** Writes the reconciled endpoint/index state back to the backend config. */
const updateBackendConfiguration = async (updatedConfig: SavedConfigInfo) => {
  if (!updatedConfig.backend_id) {
    console.error('No backend ID found, cannot update configuration');
    return;
  }

  try {
    const response = await apiClient.put(
      `/memory-backend/configs/${updatedConfig.backend_id}`,
      buildDatabricksUpdatePayload(updatedConfig)
    );

    // Dispatch event to notify other components about memory backend configuration change
    window.dispatchEvent(new CustomEvent('memory-backend-updated', {
      detail: { config: response.data }
    }));

    if (response.data) {
      console.log('Backend configuration updated successfully');
    }
  } catch (error) {
    console.error('Failed to update backend configuration:', error);
    // Don't show error to user as the deletion was successful
  }
};

/** Checks the saved Databricks endpoints and indexes against the workspace and fetches index details. */
export const useResourceVerification = (deps: ResourceVerificationDeps) => {
  const { savedConfig, setSavedConfig, setVerifiedResources, setIndexInfoMap } = deps;

  const verifyActualResources = async () => {
    if (!savedConfig?.workspace_url) return;

    try {
      const response = await apiClient.get<{ success: boolean; resources: VerifiedResources }>(
        '/memory-backend/databricks/verify-resources',
        {
          params: {
            workspace_url: savedConfig.workspace_url,
            backend_id: savedConfig.backend_id
          }
        }
      );

      if (response.data.success) {
        console.log('Databricks resources verification:', response.data.resources);
        setVerifiedResources(response.data.resources);

        // Update saved config to reflect actual state
        const { updatedConfig, hasChanges } = reconcileSavedConfig(savedConfig, response.data.resources);
        if (hasChanges) {
          setSavedConfig(updatedConfig);
          // Update backend configuration to reflect actual state
          await updateBackendConfiguration(updatedConfig);
        }
      }
    } catch (error) {
      console.error('Failed to verify Databricks resources:', error);
    }
  };

  const fetchIndexInfo = async (indexName: string, endpointName: string) => {
    if (!savedConfig?.workspace_url) return;

    // Set loading state
    setIndexInfoMap(prev => ({
      ...prev,
      [indexName]: { doc_count: 0, loading: true }
    }));

    try {
      const response = await apiClient.get<IndexInfoResponse>('/memory-backend/databricks/index-info', {
        params: {
          workspace_url: savedConfig.workspace_url,
          index_name: indexName,
          endpoint_name: endpointName
        }
      });

      const entry: IndexInfoState = response.data.success
        ? indexInfoFromResponse(response.data)
        : indexInfoFromFailure(response.data.message);
      setIndexInfoMap(prev => ({ ...prev, [indexName]: entry }));
    } catch (error) {
      console.error(`Failed to fetch info for index ${indexName}:`, error);
      setIndexInfoMap(prev => ({ ...prev, [indexName]: indexInfoFromError(error) }));
    }
  };

  return { verifyActualResources, fetchIndexInfo };
};
