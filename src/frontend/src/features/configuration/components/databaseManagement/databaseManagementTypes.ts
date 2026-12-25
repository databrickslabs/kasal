export interface BackupFile {
  filename: string;
  size_mb: number;
  created_at: string;
}

export interface ExportResult {
  success: boolean;
  backup_path?: string;
  backup_filename?: string;
  volume_path?: string;
  volume_browse_url?: string;
  export_files?: BackupFile[];
  size_mb?: number;
  original_size_mb?: number;
  timestamp?: string;
  catalog?: string;
  schema?: string;
  volume?: string;
  error?: string;
}

export interface ImportResult {
  success: boolean;
  imported_from?: string;
  backup_filename?: string;
  volume_path?: string;
  size_mb?: number;
  tables?: string[];
  table_counts?: Record<string, number>;
  timestamp?: string;
  error?: string;
}

export interface BackupList {
  success: boolean;
  backups?: Array<{
    filename: string;
    size_mb: number;
    created_at: string;
    databricks_url: string;
  }>;
  volume_path?: string;
  total_backups?: number;
  error?: string;
}

export interface LakebaseInstance {
  name: string;
  state: string;
  capacity: string;
  read_write_dns: string;
  created_at: string;
  node_count?: number;
}

export interface LakebaseInstanceOption {
  name: string;
  state: string | null;
  capacity: string | null;
  read_write_dns: string | null;
  node_count: number | null;
  type?: 'provisioned' | 'autoscaling';
}

export interface FailedTableDetail {
  table: string;
  error_type: string;
  error_message: string;
}

export interface HousekeepingResult {
  success: boolean;
  deleted?: Record<string, number>;
  total_deleted?: number;
  cutoff_date?: string;
  error?: string;
}

export type LakebaseBackendChoice = 'disabled' | 'lakebase';
