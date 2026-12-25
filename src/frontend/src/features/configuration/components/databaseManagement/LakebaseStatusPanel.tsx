import { Box, Button, Chip, CircularProgress, Grid, Typography } from '@mui/material';
import {
  CheckCircle as CheckIcon,
  Error as ErrorIcon,
  Info as InfoIcon,
  OpenInNew as OpenInNewIcon,
  Refresh as RefreshIcon,
  Warning as WarningIcon,
  DataObject as DataObjectIcon,
} from '@mui/icons-material';
import { useDatabaseStore } from '../../../../store/databaseStore';
import LakebasePreflightPanel from '../LakebasePreflightPanel';
import { openLakebaseInDatabricks } from './lakebaseConsoleUrl';
import type { LakebaseConnection } from './useLakebaseConnection';
import type { useMigrationLogs } from './useMigrationLogs';

type MigrationLogs = ReturnType<typeof useMigrationLogs>;

function getStatusIcon(status?: string) {
  switch (status) {
    case 'READY':
      return <CheckIcon color="success" />;
    case 'CREATING':
      return <CircularProgress size={16} />;
    case 'STOPPED':
      return <WarningIcon color="warning" />;
    case 'ERROR':
      return <ErrorIcon color="error" />;
    default:
      return <InfoIcon color="info" />;
  }
}

interface LakebaseStatusPanelProps {
  connection: LakebaseConnection;
  logs: MigrationLogs;
}

/** Status chip, instance details and the actions for a connected Lakebase instance. */
export function LakebaseStatusPanel({ connection, logs }: LakebaseStatusPanelProps) {
  const { lakebaseConfig, checkingInstance } = useDatabaseStore();

  return (
    <Box sx={{ mb: 2 }}>

      <Grid container spacing={2} alignItems="center">
        <Grid item>
          <Chip
            icon={getStatusIcon(lakebaseConfig.instance_status)}
            label={lakebaseConfig.instance_status || 'NOT_CONFIGURED'}
            color={lakebaseConfig.instance_status === 'READY' ? 'success' : 'default'}
          />
        </Grid>
        {lakebaseConfig.instance_name && lakebaseConfig.instance_status === 'READY' && (
          <Grid item>
            <Typography variant="body2" color="text.secondary">
              Instance: {lakebaseConfig.instance_name}
            </Typography>
          </Grid>
        )}
        {lakebaseConfig.endpoint && lakebaseConfig.instance_status === 'READY' && (
          <Grid item xs={12}>
            <Typography variant="body2" color="text.secondary">
              Endpoint: {lakebaseConfig.endpoint}
            </Typography>
          </Grid>
        )}
      </Grid>

      {/* Connection diagnostics: verify the app SP can operate the
          schema, or show the exact remediation. */}
      {(lakebaseConfig.enabled || lakebaseConfig.instance_status === 'READY') && (
        <LakebasePreflightPanel
          instanceName={lakebaseConfig.instance_name}
          autoRun={!!lakebaseConfig.enabled}
        />
      )}

      {/* View in Databricks Button */}
      {lakebaseConfig.instance_status === 'READY' && (
        <Box sx={{ mt: 2, display: 'flex', flexWrap: 'wrap', gap: 1 }}>
          <Button
            variant="outlined"
            size="small"
            startIcon={<OpenInNewIcon />}
            onClick={() => openLakebaseInDatabricks(lakebaseConfig.instance_name)}
          >
            View in Databricks
          </Button>
          <Button
            variant="outlined"
            size="small"
            startIcon={<RefreshIcon />}
            onClick={() => connection.checkInstance(lakebaseConfig.instance_name)}
            disabled={checkingInstance}
            sx={{ ml: 1 }}
          >
            Refresh Status
          </Button>
          {logs.logs.length > 0 && (
            <Button
              variant="outlined"
              size="small"
              startIcon={<DataObjectIcon />}
              onClick={() => logs.setDialogOpen(true)}
              sx={{ ml: 1 }}
            >
              Migration Logs
            </Button>
          )}
        </Box>
      )}
    </Box>
  );
}
