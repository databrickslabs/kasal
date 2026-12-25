import type { Dispatch, SetStateAction } from 'react';
import type {
  DatabricksMemoryConfig,
  EndpointInfo,
  IndexInfo,
  IndexInfoState,
  LakebaseMemoryConfig,
  MemoryTuningConfig,
  SavedConfigInfo,
} from '../../../../types/config/memoryBackend';

export type MemoryMode = 'disabled' | 'lakebase';

export type SetSavedConfig = Dispatch<SetStateAction<SavedConfigInfo | null>>;

export interface LakebaseInstance {
  name: string;
  state: string;
  capacity?: string;
  read_write_dns?: string;
  type?: 'provisioned' | 'autoscaling';
}

export interface LakebaseInstancesPage {
  items: LakebaseInstance[];
  total: number;
  page: number;
  total_pages: number;
}

export interface LakebaseTableStat {
  table_name: string;
  exists: boolean;
  row_count: number;
}

export type LakebaseTableStats = Record<string, LakebaseTableStat>;

export interface StatusMessage {
  success: boolean;
  message: string;
}

export interface VerifiedResources {
  endpoints: Record<string, EndpointInfo>;
  indexes: Record<string, IndexInfo>;
}

/** Shape of a memory backend config as returned by the /memory-backend/configs endpoints. */
export interface MemoryConfigData {
  backend_type?: string;
  databricks_config?: DatabricksMemoryConfig;
  lakebase_config?: LakebaseMemoryConfig;
  cognitive_config?: MemoryTuningConfig;
  id?: string;
}

export interface IndexInfoResponse {
  success: boolean;
  doc_count?: number;
  status?: string;
  ready?: boolean;
  index_type?: string;
  message?: string;
}

export type IndexInfoMap = Record<string, IndexInfoState>;
