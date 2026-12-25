import { Box, Button, CircularProgress, Divider, Grid, TextField, Typography } from '@mui/material';
import { useDatabaseStore } from '../../../../store/databaseStore';
import LakebaseSetupOptions from '../LakebaseSetupOptions';
import { connectButtonLabel } from './databaseManagementModel';
import { LakebaseInstancePicker } from './LakebaseInstancePicker';
import type { LakebaseInstanceOptions } from './useLakebaseInstanceOptions';
import type { LakebaseSetup } from './useLakebaseSetup';

function ConnectButton({ setup }: { setup: LakebaseSetup }) {
  const { lakebaseConfig, loading, migrationOption } = useDatabaseStore();
  return (
    <Button
      variant="contained"
      onClick={setup.connect}
      disabled={!lakebaseConfig.instance_name || loading}
    >
      {loading ? <CircularProgress size={20} sx={{ mr: 1 }} /> : null}
      {connectButtonLabel(migrationOption)}
    </Button>
  );
}

/** The form for connecting to (or creating) a Lakebase instance. */
export function LakebaseConnectForm({ instances, setup }: { instances: LakebaseInstanceOptions; setup: LakebaseSetup }) {
  const { lakebaseConfig, setLakebaseConfig, migrationOption, setMigrationOption } = useDatabaseStore();
  return (
    <>
      <Divider sx={{ mb: 3 }} />

      {/* Connect to Existing Instance Form */}
      <Box sx={{ mb: 3 }}>
          <Box>
            <Typography variant="subtitle2" sx={{ mb: 2, fontWeight: 'bold' }}>
              Connect a Lakebase instance
            </Typography>
            <Grid container spacing={2}>
              <Grid item xs={12}>
                <LakebaseInstancePicker instances={instances} />
              </Grid>
              <Grid item xs={12}>
                <TextField
                  fullWidth
                  label="Endpoint (Optional)"
                  value={lakebaseConfig.endpoint || ''}
                  onChange={(e) => setLakebaseConfig({
                    ...lakebaseConfig,
                    endpoint: e.target.value,
                    instance_status: e.target.value ? 'READY' : 'NOT_CREATED'
                  })}
                  helperText="Filled from your instance. Override only if needed."
                  placeholder="instance-xxxx.database.cloud.databricks.com"
                />
              </Grid>

              {/* Setup Option */}
              <Grid item xs={12}>
                <LakebaseSetupOptions value={migrationOption} onChange={setMigrationOption} />
              </Grid>

              <Grid item xs={12}>
                <ConnectButton setup={setup} />
              </Grid>
            </Grid>
          </Box>
        </Box>
    </>
  );
}
