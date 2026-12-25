import { useState } from 'react';
import { useDatabaseStore } from '../../../../store/databaseStore';
import type { BackupList, ExportResult } from './databaseManagementTypes';
import { exportBackup, importBackup, listBackups, type BackupTarget } from './backupActions';

/** The backup list, the export/import dialogs and the selected backup. */
export function useBackupRestore(target: BackupTarget, reloadDatabaseInfo: () => Promise<void>) {
  const { setLoading, setError, setSuccess } = useDatabaseStore();
  const [backups, setBackups] = useState<BackupList | null>(null);
  const [exportDialog, setExportDialog] = useState(false);
  const [importDialog, setImportDialog] = useState(false);
  const [selectedBackup, setSelectedBackup] = useState<string | null>(null);
  const [exportResult, setExportResult] = useState<ExportResult | null>(null);

  const deps = {
    target,
    selectedBackup,
    setLoading,
    setError,
    setSuccess,
    setBackups,
    setExportResult,
    setExportDialog,
    setImportDialog,
    reloadDatabaseInfo,
  };

  return {
    backups,
    exportDialog,
    setExportDialog,
    importDialog,
    setImportDialog,
    selectedBackup,
    setSelectedBackup,
    exportResult,
    setExportResult,
    loadBackups: () => listBackups(deps),
    handleExport: () => exportBackup(deps),
    handleImport: () => importBackup(deps),
  };
}

export type BackupRestore = ReturnType<typeof useBackupRestore>;
