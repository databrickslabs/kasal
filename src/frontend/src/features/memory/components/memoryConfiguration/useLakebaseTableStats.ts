import { useState } from 'react';
import type { Dispatch, SetStateAction } from 'react';
import { MemoryBackendService } from '../../../../api/memory/MemoryBackendService';
import type { LakebaseMemoryConfig } from '../../../../types/config/memoryBackend';
import type { LakebaseTableStats } from './types';

/** Table status for the Lakebase memory tables; keeps tables_initialized in sync with the live instance. */
export const useLakebaseTableStats = (setLakebaseConfig: Dispatch<SetStateAction<LakebaseMemoryConfig>>) => {
  const [lakebaseTableStats, setLakebaseTableStats] = useState<LakebaseTableStats | null>(null);

  const loadLakebaseTableStats = async (instanceName: string) => {
    try {
      const stats = await MemoryBackendService.getLakebaseTableStats(instanceName);
      setLakebaseTableStats(stats);
      const allExist = Object.values(stats).every((s: { exists: boolean }) => s.exists);
      setLakebaseConfig(prev => ({ ...prev, tables_initialized: allExist }));
    } catch {
      setLakebaseTableStats(null);
    }
  };

  return { lakebaseTableStats, setLakebaseTableStats, loadLakebaseTableStats };
};
