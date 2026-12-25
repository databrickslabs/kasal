import { useState } from 'react';
import {
  DEFAULT_LAKEBASE_CONFIG,
  type LakebaseMemoryConfig,
  type MemoryBackendConfig,
} from '../../../../types/config/memoryBackend';
import { useLakebaseActions } from './useLakebaseActions';
import { useLakebaseInstances } from './useLakebaseInstances';
import { useInstanceSearchHandlers } from './useInstanceSearchHandlers';
import { useLakebaseTableStats } from './useLakebaseTableStats';
import type { UpdateMemoryConfig } from './lakebaseFlows';
import type { SetSavedConfig, StatusMessage } from './types';

export interface LakebaseMemoryDeps {
  cognitiveConfig: MemoryBackendConfig['cognitive_config'];
  updateConfig: UpdateMemoryConfig;
  setSavedConfig: SetSavedConfig;
}

/** All state and handlers behind the Lakebase (pgvector) panel. */
export const useLakebaseMemory = ({ cognitiveConfig, updateConfig, setSavedConfig }: LakebaseMemoryDeps) => {
  const [lakebaseConfig, setLakebaseConfig] = useState<LakebaseMemoryConfig>(DEFAULT_LAKEBASE_CONFIG);
  const [lakebaseStatus, setLakebaseStatus] = useState<StatusMessage | null>(null);
  const [lakebaseLoading, setLakebaseLoading] = useState(false);

  const instances = useLakebaseInstances();
  const searchHandlers = useInstanceSearchHandlers(instances);
  const tables = useLakebaseTableStats(setLakebaseConfig);
  const actions = useLakebaseActions({
    lakebaseConfig,
    setLakebaseConfig,
    setLakebaseStatus,
    setLakebaseLoading,
    cognitiveConfig,
    updateConfig,
    setSavedConfig,
    loadTableStats: tables.loadLakebaseTableStats,
  });

  const handleSelectInstance = (name: string) => {
    setLakebaseConfig(prev => ({ ...prev, instance_name: name, tables_initialized: false }));
    setLakebaseStatus(null);
    tables.setLakebaseTableStats(null);
  };

  return {
    lakebaseConfig,
    setLakebaseConfig,
    lakebaseStatus,
    setLakebaseStatus,
    lakebaseLoading,
    ...instances,
    ...searchHandlers,
    ...tables,
    ...actions,
    handleSelectInstance,
  };
};

export type LakebaseController = ReturnType<typeof useLakebaseMemory>;
