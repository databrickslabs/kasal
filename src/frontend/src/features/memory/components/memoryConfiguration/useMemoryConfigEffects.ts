import { useEffect } from 'react';
import type { Dispatch, SetStateAction } from 'react';
import type { EndpointInfo, SavedConfigInfo } from '../../../../types/config/memoryBackend';
import { buildEndpointStatuses } from './memoryConfigMappers';
import type { VerifiedResources } from './types';

export interface MemoryConfigEffectsDeps {
  savedConfig: SavedConfigInfo | null;
  verifiedResources: VerifiedResources | null;
  setEndpointStatuses: Dispatch<SetStateAction<Record<string, EndpointInfo>>>;
  loadExistingConfig: () => Promise<void>;
  detectWorkspaceUrl: () => Promise<void>;
  verifyActualResources: () => Promise<void>;
  fetchIndexInfo: (indexName: string, endpointName: string) => Promise<void>;
}

/**
 * Lifecycle effects for the memory configuration. Declared in the original order
 * so effects run in the same sequence as before.
 */
export const useMemoryConfigEffects = (deps: MemoryConfigEffectsDeps) => {
  const {
    savedConfig,
    verifiedResources,
    setEndpointStatuses,
    loadExistingConfig,
    detectWorkspaceUrl,
    verifyActualResources,
    fetchIndexInfo,
  } = deps;

  // Load existing configuration and detect workspace URL on mount
  useEffect(() => {
    loadExistingConfig();
    detectWorkspaceUrl();
  }, []); // eslint-disable-line react-hooks/exhaustive-deps

  // Verify resources after config is loaded
  useEffect(() => {
    if (savedConfig?.workspace_url && savedConfig.backend_id) {
      // Small delay to ensure config is fully loaded
      const timer = setTimeout(() => {
        verifyActualResources();
      }, 500);
      return () => clearTimeout(timer);
    }
  }, [savedConfig?.backend_id]); // eslint-disable-line react-hooks/exhaustive-deps

  // Debug savedConfig changes
  useEffect(() => {
    console.log('savedConfig changed:', savedConfig);
  }, [savedConfig]);

  // Check endpoint statuses and verify resources when config changes
  useEffect(() => {
    const checkResources = async () => {
      if (savedConfig?.workspace_url) {
        // Individual endpoint status checks are skipped: verify resources already has the data
        await verifyActualResources();
      }
    };
    checkResources();
  }, [savedConfig]); // eslint-disable-line react-hooks/exhaustive-deps

  // Update endpoint statuses from verified resources
  useEffect(() => {
    if (verifiedResources && savedConfig?.endpoints) {
      setEndpointStatuses(buildEndpointStatuses(verifiedResources, savedConfig.endpoints));
    }
  }, [verifiedResources, savedConfig, setEndpointStatuses]); // setEndpointStatuses is a stable useState setter

  // Fetch index info when savedConfig changes
  useEffect(() => {
    if (savedConfig?.indexes && savedConfig?.workspace_url) {
      const indexes = savedConfig.indexes;

      // Fetch info for each configured index
      if (indexes.unified?.name && savedConfig.endpoints?.memory?.name) {
        fetchIndexInfo(indexes.unified.name, savedConfig.endpoints.memory.name);
      }
      if (indexes.document?.name && savedConfig.endpoints?.document?.name) {
        fetchIndexInfo(indexes.document.name, savedConfig.endpoints.document.name);
      }
    }
  }, [savedConfig?.indexes, savedConfig?.workspace_url]); // eslint-disable-line react-hooks/exhaustive-deps
};
