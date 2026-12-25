import React, { useEffect } from 'react';
import { Alert, Box, CircularProgress, Typography } from '@mui/material';
import { useDatabaseStore } from '../../../store/databaseStore';
import DatabaseOverview from './DatabaseOverview';
import { formatDate, formatSize } from './databaseManagement/databaseManagementModel';
import { useDatabaseInfo } from './databaseManagement/useDatabaseInfo';
import { useMigrationLogs } from './databaseManagement/useMigrationLogs';
import { useLakebaseConnection } from './databaseManagement/useLakebaseConnection';
import { useLakebaseInstanceOptions } from './databaseManagement/useLakebaseInstanceOptions';
import { useLakebaseSetup } from './databaseManagement/useLakebaseSetup';
import { useBackupLocation } from './databaseManagement/useBackupLocation';
import { useBackupRestore } from './databaseManagement/useBackupRestore';
import { useHousekeeping } from './databaseManagement/useHousekeeping';
import { LakebaseConnectionAccordion } from './databaseManagement/LakebaseConnectionAccordion';
import { BackupRestoreAccordion } from './databaseManagement/BackupRestoreAccordion';
import { HousekeepingAccordion } from './databaseManagement/HousekeepingAccordion';
import { BackupDialogs } from './databaseManagement/BackupDialogs';
import { MigrationOptionsDialog } from './databaseManagement/MigrationOptionsDialog';
import { DisableLakebaseDialog } from './databaseManagement/DisableLakebaseDialog';
import { MigrationLogsDialog } from './databaseManagement/MigrationLogsDialog';

function LoadingPlaceholder() {
  return (
    <Box sx={{ display: 'flex', justifyContent: 'center', alignItems: 'center', minHeight: 200 }}>
      <CircularProgress />
      <Typography variant="body2" sx={{ ml: 2 }}>
        Loading database management...
      </Typography>
    </Box>
  );
}

const DatabaseManagement: React.FC = () => {
  const { databaseInfo, loading, error, success, setError, setSuccess, lakebaseConfig } = useDatabaseStore();

  // Feature flag - set to true to enable Lakebase feature
  const showLakebase = true;

  // Hook order matters: the migration logs' auto-scroll effect runs before the mount effect.
  const logs = useMigrationLogs();
  const { loadDatabaseInfo } = useDatabaseInfo();
  const connection = useLakebaseConnection(loadDatabaseInfo);
  const instances = useLakebaseInstanceOptions();
  const setup = useLakebaseSetup({ connection, logs, reloadDatabaseInfo: loadDatabaseInfo });
  const backupLocation = useBackupLocation();
  const backups = useBackupRestore(backupLocation, loadDatabaseInfo);
  const housekeeping = useHousekeeping(loadDatabaseInfo);

  // Load database info on mount
  useEffect(() => {
    loadDatabaseInfo();
    connection.loadConfig();
    backupLocation.checkDatabricksApiKey();
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  if (loading && !databaseInfo) {
    return <LoadingPlaceholder />;
  }

  return (
    <Box sx={{ maxWidth: 880, '& > .MuiAccordion-root': { mb: 1 }, '& .MuiAccordionSummary-content': { my: 1 } }}>
      <Typography data-settings-page-title variant="h6" fontWeight={600} sx={{ mb: 0.5 }}>
        Database Management
      </Typography>

      {/* Success/Error Messages */}
      {success && (
        <Alert severity="success" onClose={() => setSuccess(null)} sx={{ mb: 2 }}>
          {success}
        </Alert>
      )}
      {error && (
        <Alert severity="error" onClose={() => setError(null)} sx={{ mb: 2 }}>
          <Typography sx={{ whiteSpace: 'pre-line' }}>{error}</Typography>
        </Alert>
      )}

      {databaseInfo && <DatabaseOverview info={databaseInfo} formatSize={formatSize} formatDate={formatDate} />}
      {lakebaseConfig.installation_managed && (
        <Alert severity="info" sx={{ my: 2 }}>
          Lakebase is connected through the Databricks App installation. Database: {lakebaseConfig.database_name}.
          Connection changes are managed in the app resources. Memory and knowledge storage use this database automatically.
        </Alert>
      )}
      {showLakebase && !lakebaseConfig.installation_managed && (
        <LakebaseConnectionAccordion connection={connection} instances={instances} setup={setup} logs={logs} />
      )}

      <BackupRestoreAccordion backupLocation={backupLocation} backups={backups} />
      <HousekeepingAccordion housekeeping={housekeeping} />

      <BackupDialogs backupLocation={backupLocation} backups={backups} />
      <MigrationOptionsDialog setup={setup} />
      <DisableLakebaseDialog connection={connection} />
      <MigrationLogsDialog logs={logs} />
    </Box>
  );
};

export default DatabaseManagement;
