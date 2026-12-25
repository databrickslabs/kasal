import { apiClient } from '../../../../shared/api/client';
import { apiErrorMessage } from '../apiErrorMessage';
import type { BackupList, ExportResult, ImportResult } from './databaseManagementTypes';

export interface BackupTarget {
  catalog: string;
  schema: string;
  volumeName: string;
}

export interface BackupActionDeps {
  target: BackupTarget;
  selectedBackup: string | null;
  setLoading: (loading: boolean) => void;
  setError: (message: string | null) => void;
  setSuccess: (message: string | null) => void;
  setBackups: (list: BackupList | null) => void;
  setExportResult: (result: ExportResult | null) => void;
  setExportDialog: (open: boolean) => void;
  setImportDialog: (open: boolean) => void;
  reloadDatabaseInfo: () => Promise<void>;
}

/** Lists the backups in the configured volume. */
export async function listBackups(deps: BackupActionDeps): Promise<void> {
  try {
    deps.setLoading(true);
    const response = await apiClient.post<BackupList>('/database-management/list-backups', {
      catalog: deps.target.catalog,
      schema: deps.target.schema,
      volume_name: deps.target.volumeName
    });
    deps.setBackups(response.data);
  } catch (err: unknown) {
    deps.setError(apiErrorMessage(err, 'Failed to load backups'));
  } finally {
    deps.setLoading(false);
  }
}

/** Exports the database as a file to the configured volume. */
export async function exportBackup(deps: BackupActionDeps): Promise<void> {
  const exportFormat = 'sqlite'; // Fixed format for database export
  try {
    deps.setLoading(true);
    deps.setError(null);
    const response = await apiClient.post<ExportResult>('/database-management/export', {
      catalog: deps.target.catalog,
      schema: deps.target.schema,
      volume_name: deps.target.volumeName,
      export_format: exportFormat
    });
    deps.setExportResult(response.data);
    if (response.data.success) {
      deps.setSuccess('Database exported successfully!');
      deps.setExportDialog(false);
      listBackups(deps);
    } else {
      deps.setError(response.data.error || 'Export failed');
    }
  } catch (err: unknown) {
    deps.setError(apiErrorMessage(err, 'Failed to export database'));
  } finally {
    deps.setLoading(false);
  }
}

/** Imports the selected backup into the current database (merge). */
export async function importBackup(deps: BackupActionDeps): Promise<void> {
  if (!deps.selectedBackup) {
    deps.setError('Please select a backup file to import');
    return;
  }

  try {
    deps.setLoading(true);
    deps.setError(null);
    const response = await apiClient.post<ImportResult>('/database-management/import', {
      catalog: deps.target.catalog,
      schema: deps.target.schema,
      volume_name: deps.target.volumeName,
      backup_filename: deps.selectedBackup
    });

    if (response.data.success) {
      deps.setSuccess(`Database imported successfully from ${response.data.backup_filename}!`);
      deps.setImportDialog(false);
      deps.reloadDatabaseInfo();
    } else {
      deps.setError(response.data.error || 'Import failed');
    }
  } catch (err: unknown) {
    deps.setError(apiErrorMessage(err, 'Failed to import database'));
  } finally {
    deps.setLoading(false);
  }
}
