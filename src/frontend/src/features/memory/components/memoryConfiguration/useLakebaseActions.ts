import type { Dispatch, SetStateAction } from 'react';
import { MemoryBackendService } from '../../../../api/memory/MemoryBackendService';
import type { LakebaseMemoryConfig, MemoryBackendConfig } from '../../../../types/config/memoryBackend';
import {
  initializeLakebaseTablesFlow,
  saveLakebaseConfigFlow,
  type UpdateMemoryConfig,
} from './lakebaseFlows';
import type { SetSavedConfig, StatusMessage } from './types';

export interface LakebaseActionDeps {
  lakebaseConfig: LakebaseMemoryConfig;
  setLakebaseConfig: Dispatch<SetStateAction<LakebaseMemoryConfig>>;
  setLakebaseStatus: Dispatch<SetStateAction<StatusMessage | null>>;
  setLakebaseLoading: Dispatch<SetStateAction<boolean>>;
  cognitiveConfig: MemoryBackendConfig['cognitive_config'];
  updateConfig: UpdateMemoryConfig;
  setSavedConfig: SetSavedConfig;
  loadTableStats: (instanceName: string) => Promise<void>;
}

/** Button handlers for the Lakebase section: save, connection test, table setup and status refresh. */
export const useLakebaseActions = (deps: LakebaseActionDeps) => {
  const {
    lakebaseConfig,
    setLakebaseConfig,
    setLakebaseStatus,
    setLakebaseLoading,
    cognitiveConfig,
    updateConfig,
    setSavedConfig,
    loadTableStats,
  } = deps;
  const persistDeps = { cognitiveConfig, updateConfig, setSavedConfig };

  const handleSaveLakebaseConfig = async () => {
    setLakebaseStatus(await saveLakebaseConfigFlow(lakebaseConfig, persistDeps));
  };

  const handleTestConnection = async () => {
    setLakebaseLoading(true);
    try {
      const result = await MemoryBackendService.testLakebaseConnection(lakebaseConfig.instance_name);
      setLakebaseStatus(result);
    } catch {
      setLakebaseStatus({ success: false, message: 'Connection test failed' });
    } finally {
      setLakebaseLoading(false);
    }
  };

  const handleInitializeTables = async () => {
    setLakebaseLoading(true);
    try {
      const status = await initializeLakebaseTablesFlow(lakebaseConfig, {
        ...persistDeps,
        setLakebaseConfig,
        loadTableStats,
      });
      setLakebaseStatus(status);
    } catch {
      setLakebaseStatus({ success: false, message: 'Failed to initialize tables' });
    } finally {
      setLakebaseLoading(false);
    }
  };

  const handleRefreshTableStatus = async () => {
    setLakebaseLoading(true);
    try {
      await loadTableStats(lakebaseConfig.instance_name!);
    } finally {
      setLakebaseLoading(false);
    }
  };

  return {
    handleSaveLakebaseConfig,
    handleTestConnection,
    handleInitializeTables,
    handleRefreshTableStatus,
  };
};
