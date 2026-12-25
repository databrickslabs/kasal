import { useState } from 'react';
import { useShallow } from 'zustand/react/shallow';
import { useMemoryBackendStore } from '../../../../store/memoryBackend';
import type { EndpointInfo, IndexInfoState, SavedConfigInfo } from '../../../../types/config/memoryBackend';
import { useLakebaseMemory } from './useLakebaseMemory';
import { useMemoryConfigLoader } from './useMemoryConfigLoader';
import { useResourceVerification } from './useResourceVerification';
import { useMemoryConfigEffects } from './useMemoryConfigEffects';
import { useMemoryModeActions } from './useMemoryModeActions';
import type { MemoryMode, VerifiedResources } from './types';

/** Orchestrates the memory configuration screen: backend mode, saved config and Lakebase state. */
export const useMemoryConfiguration = () => {
  const [mode, setMode] = useState<MemoryMode>('disabled');
  const [, setDetectedWorkspaceUrl] = useState<string | null>(null);
  const [error, setError] = useState('');
  const [savedConfig, setSavedConfig] = useState<SavedConfigInfo | null>(null);
  const [, setEndpointStatuses] = useState<Record<string, EndpointInfo>>({});
  const [verifiedResources, setVerifiedResources] = useState<VerifiedResources | null>(null);
  const [, setIndexInfoMap] = useState<Record<string, IndexInfoState>>({});
  const [hasCheckedInitialConfig, setHasCheckedInitialConfig] = useState(false);
  const [memoryBrowserOpen, setMemoryBrowserOpen] = useState(false);

  const { updateConfig, config } = useMemoryBackendStore(useShallow(state => ({
    updateConfig: state.updateConfig,
    config: state.config,
  })));

  const lakebase = useLakebaseMemory({
    cognitiveConfig: config.cognitive_config,
    updateConfig,
    setSavedConfig,
  });
  const { loadExistingConfig, detectWorkspaceUrl } = useMemoryConfigLoader({
    updateConfig,
    setMode,
    setSavedConfig,
    setHasCheckedInitialConfig,
    setDetectedWorkspaceUrl,
    lakebase,
  });
  const { verifyActualResources, fetchIndexInfo } = useResourceVerification({
    savedConfig,
    setSavedConfig,
    setVerifiedResources,
    setIndexInfoMap,
  });
  useMemoryConfigEffects({
    savedConfig,
    verifiedResources,
    setEndpointStatuses,
    loadExistingConfig,
    detectWorkspaceUrl,
    verifyActualResources,
    fetchIndexInfo,
  });
  const { handleModeChange, handleSaveLocalMemoryConfig } = useMemoryModeActions({
    config,
    updateConfig,
    setMode,
    setSavedConfig,
    setError,
    lakebase,
  });

  return {
    mode,
    error,
    setError,
    savedConfig,
    hasCheckedInitialConfig,
    memoryBrowserOpen,
    setMemoryBrowserOpen,
    lakebase,
    handleModeChange,
    handleSaveLocalMemoryConfig,
  };
};

export type MemoryConfigurationState = ReturnType<typeof useMemoryConfiguration>;
