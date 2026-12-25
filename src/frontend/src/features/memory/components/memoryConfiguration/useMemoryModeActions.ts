import type { ChangeEvent, Dispatch, SetStateAction } from 'react';
import { MemoryBackendService } from '../../../../api/memory/MemoryBackendService';
import {
  DEFAULT_LAKEBASE_CONFIG,
  MemoryBackendType,
  type MemoryBackendConfig,
} from '../../../../types/config/memoryBackend';
import type { UpdateMemoryConfig } from './lakebaseFlows';
import type { LakebaseController } from './useLakebaseMemory';
import type { MemoryMode, SetSavedConfig } from './types';

export interface MemoryModeActionDeps {
  config: MemoryBackendConfig;
  updateConfig: UpdateMemoryConfig;
  setMode: Dispatch<SetStateAction<MemoryMode>>;
  setSavedConfig: SetSavedConfig;
  setError: Dispatch<SetStateAction<string>>;
  lakebase: Pick<LakebaseController, 'setLakebaseStatus' | 'setLakebaseConfig' | 'loadLakebaseInstances'>;
}

/**
 * Persists the LOCAL (DEFAULT / SQLite) memory backend as an ACTIVE config so
 * crew execution loads its tuning (memory LLM, recall thresholds) via
 * get_active_config. Local has no connection step, so this creates the active
 * config AND saves the tuning in one call.
 */
const saveLocalMemoryConfig = async (
  config: MemoryBackendConfig,
  setSavedConfig: SetSavedConfig,
  setError: Dispatch<SetStateAction<string>>,
) => {
  try {
    const result = await MemoryBackendService.saveDefaultConfig(config);
    if (!result.success) {
      setError(result.message || 'Failed to save local memory configuration');
      return;
    }
    if (result.backend_id) {
      setSavedConfig({ backend_id: result.backend_id });
    }
    window.dispatchEvent(
      new CustomEvent('show-notification', {
        detail: { message: 'Local memory settings saved', severity: 'success' },
      }),
    );
  } catch (saveError) {
    setError(
      `Failed to save local memory configuration: ${saveError instanceof Error ? saveError.message : 'Unknown error'}`,
    );
  }
};

/** Mode switch handler and the local-memory save action. */
export const useMemoryModeActions = (deps: MemoryModeActionDeps) => {
  const { config, updateConfig, setMode, setSavedConfig, setError, lakebase } = deps;

  const switchToDisabled = async () => {
    // Update store to use DEFAULT backend with all memory types disabled
    updateConfig({
      backend_type: MemoryBackendType.DEFAULT,
    });

    // Delete all configurations from the memory backend table and create disabled config
    try {
      // Use the new endpoint that deletes all configs and creates a disabled one
      const result = await MemoryBackendService.switchToDisabledMode();
      console.log('Switched to disabled mode:', result);

      // Keep the new disabled (local) config's id so memory tuning can be
      // persisted against it via PUT /configs/{id}.
      setSavedConfig(result?.id ? { backend_id: result.id } : null);

      // Show success message
      setError(''); // Clear any previous errors
    } catch (error) {
      console.error('Failed to save disabled mode:', error);
      setError('Failed to save disabled mode. Please try again.');
    }
  };

  const handleModeChange = async (event: ChangeEvent<HTMLInputElement>) => {
    const newMode = event.target.value as MemoryMode;
    setMode(newMode);

    if (newMode === 'disabled') {
      await switchToDisabled();
    } else if (newMode === 'lakebase') {
      // Reset lakebase status when switching to lakebase and load instances
      lakebase.setLakebaseStatus(null);
      lakebase.setLakebaseConfig(DEFAULT_LAKEBASE_CONFIG);
      lakebase.loadLakebaseInstances();
    }
  };

  const handleSaveLocalMemoryConfig = () => saveLocalMemoryConfig(config, setSavedConfig, setError);

  return { handleModeChange, handleSaveLocalMemoryConfig };
};
