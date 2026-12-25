import { Box, Divider, Typography } from '@mui/material';
import { OpenInNew as OpenInNewIcon } from '@mui/icons-material';
import { useDatabaseStore } from '../../../../store/databaseStore';
import { LakebaseConnectForm } from './LakebaseConnectForm';
import { LakebaseStatusPanel } from './LakebaseStatusPanel';
import type { LakebaseInstanceOptions } from './useLakebaseInstanceOptions';
import type { LakebaseConnection } from './useLakebaseConnection';
import type { LakebaseSetup } from './useLakebaseSetup';
import type { useMigrationLogs } from './useMigrationLogs';

type MigrationLogs = ReturnType<typeof useMigrationLogs>;

/** Prerequisites for the App's service principal, shown until connected. */
function LakebasePrerequisites() {
  return (
    <Box component="details" sx={{ mb: 2, typography: 'body2', color: 'text.secondary', '& summary': { cursor: 'pointer', py: 0.5, color: 'text.primary' } }}>
      <Box component="summary">Before you connect</Box>
      <Typography variant="body2" component="div">
        Before connecting, ensure your App&apos;s service principal has Lakebase access:
        <ol style={{ margin: '4px 0 0 0', paddingLeft: '20px' }}>
          <li>Add a <strong>Database</strong> resource to your App in the Databricks UI</li>
          <li>Create a PostgreSQL role for the service principal on the Lakebase instance</li>
        </ol>
        <a
          href="https://docs.databricks.com/aws/en/dev-tools/databricks-apps/lakebase"
          target="_blank"
          rel="noopener noreferrer"
          style={{ fontSize: '0.85em' }}
        >
          Databricks Lakebase App docs <OpenInNewIcon sx={{ fontSize: 14, verticalAlign: 'middle', ml: 0.5 }} />
        </a>
      </Typography>
    </Box>
  );
}

interface LakebaseSetupPanelProps {
  connection: LakebaseConnection;
  instances: LakebaseInstanceOptions;
  setup: LakebaseSetup;
  logs: MigrationLogs;
}

/** The Lakebase configuration shown when the Lakebase backend is selected. */
export function LakebaseSetupPanel({ connection, instances, setup, logs }: LakebaseSetupPanelProps) {
  const { lakebaseConfig } = useDatabaseStore();
  const connected = lakebaseConfig.enabled && lakebaseConfig.instance_status === 'READY';

  return (
    <>
      <Divider sx={{ mb: 3 }} />

      {/* Databricks App Setup Prerequisites - only show when not connected */}
      {!connected && <LakebasePrerequisites />}

      {/* Current Status Section */}
      {lakebaseConfig.enabled && <LakebaseStatusPanel connection={connection} logs={logs} />}

      {!connected && <LakebaseConnectForm instances={instances} setup={setup} />}
    </>
  );
}
