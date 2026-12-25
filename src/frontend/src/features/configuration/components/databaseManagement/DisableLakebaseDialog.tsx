import { Alert, Box, Button, Dialog, DialogActions, DialogContent, DialogTitle, Typography } from '@mui/material';
import { Storage as StorageIcon, Warning as WarningIcon } from '@mui/icons-material';
import type { LakebaseConnection } from './useLakebaseConnection';

/** Confirmation before switching the database backend away from Lakebase. */
export function DisableLakebaseDialog({ connection }: { connection: LakebaseConnection }) {
  return (
    <Dialog
      open={connection.disableDialogOpen}
      onClose={() => connection.setDisableDialogOpen(false)}
      maxWidth="sm"
      fullWidth
    >
      <DialogTitle>
        <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
          <WarningIcon color="warning" />
          Disable Databricks Lakebase
        </Box>
      </DialogTitle>
      <DialogContent>
        <Typography variant="body1" sx={{ mb: 2 }}>
          Are you sure you want to disable Databricks Lakebase?
        </Typography>
        <Alert severity="info" sx={{ mb: 2 }}>
          <Typography variant="body2" component="div">
            This action will:
            <ul style={{ margin: '8px 0', paddingLeft: '20px' }}>
              <li>Delete the Lakebase configuration from your database</li>
              <li>Revert all database operations to <strong>SQLite</strong> (in Databricks Apps) or <strong>PostgreSQL</strong> (in local development)</li>
              <li>Keep your Lakebase instance running (if created) - you can re-enable it later</li>
              <li>Preserve any data already migrated to Lakebase</li>
            </ul>
          </Typography>
        </Alert>
        <Typography variant="body2" color="text.secondary">
          Note: You can re-enable Lakebase at any time by selecting it again.
        </Typography>
      </DialogContent>
      <DialogActions>
        <Button onClick={() => connection.setDisableDialogOpen(false)}>
          Cancel
        </Button>
        <Button
          onClick={connection.confirmDisableLakebase}
          color="warning"
          variant="contained"
          startIcon={<StorageIcon />}
        >
          Disable and Use SQLite/PostgreSQL
        </Button>
      </DialogActions>
    </Dialog>
  );
}
