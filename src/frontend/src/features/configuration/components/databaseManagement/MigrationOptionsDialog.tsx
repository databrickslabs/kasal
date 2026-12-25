import { Alert, Box, Button, Dialog, DialogActions, DialogContent, DialogTitle, Typography } from '@mui/material';
import { CheckCircle as CheckIcon, CloudUpload as UploadIcon, DataObject as DataObjectIcon, Storage as StorageIcon } from '@mui/icons-material';
import { useDatabaseStore } from '../../../../store/databaseStore';
import type { LakebaseSetup } from './useLakebaseSetup';

/** "Setup Lakebase" dialog offering migrate, schema-only, or use-existing. */
export function MigrationOptionsDialog({ setup }: { setup: LakebaseSetup }) {
  const { showMigrationDialog, setShowMigrationDialog, schemaExists, loading } = useDatabaseStore();
  return (
    <Dialog
      open={showMigrationDialog}
      onClose={() => setShowMigrationDialog(false)}
      maxWidth="sm"
      fullWidth
    >
      <DialogTitle>
        <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
          <DataObjectIcon color="primary" />
          Setup Lakebase
        </Box>
      </DialogTitle>
      <DialogContent>
        <Typography variant="body2" color="text.secondary" sx={{ mb: 3 }}>
          {schemaExists
            ? 'A kasal schema already exists in Lakebase. Choose how to proceed.'
            : 'Choose how to set up your Lakebase instance.'}
        </Typography>

        <Box sx={{ display: 'flex', flexDirection: 'column', gap: 1.5 }}>
          {/* Primary action: Migrate Data */}
          <Button
            variant="contained"
            color="primary"
            fullWidth
            disabled={loading}
            startIcon={<UploadIcon />}
            onClick={() => setup.migrateFromDialog(true, true)}
            sx={{ justifyContent: 'flex-start', py: 1.5, px: 2, textTransform: 'none' }}
          >
            <Box sx={{ textAlign: 'left' }}>
              <Typography variant="body1" fontWeight="bold">
                {schemaExists ? 'Recreate and Migrate Data' : 'Migrate Data'}
              </Typography>
              <Typography variant="caption" sx={{ opacity: 0.85 }}>
                {schemaExists
                  ? 'Drops the existing Lakebase schema, then copies all data from current database'
                  : 'Create schema and copy all data from current database'}
              </Typography>
            </Box>
          </Button>

          {/* Secondary action: Schema Only */}
          <Button
            variant="outlined"
            fullWidth
            disabled={loading}
            startIcon={<StorageIcon />}
            onClick={() => setup.migrateFromDialog(true, false)}
            sx={{ justifyContent: 'flex-start', py: 1.5, px: 2, textTransform: 'none' }}
          >
            <Box sx={{ textAlign: 'left' }}>
              <Typography variant="body1" fontWeight="bold">
                {schemaExists ? 'Recreate Schema Only' : 'Schema Only'}
              </Typography>
              <Typography variant="caption" color={schemaExists ? 'error' : 'text.secondary'}>
                {schemaExists
                  ? 'Drops the existing Lakebase schema and recreates it EMPTY — no data is copied'
                  : 'Create empty tables without migrating data'}
              </Typography>
            </Box>
          </Button>

          {/* Use Existing / Connect without migration */}
          {schemaExists ? (
            <Button
              variant="outlined"
              fullWidth
              startIcon={<CheckIcon />}
              onClick={() => setup.useExistingFromDialog()}
              sx={{ justifyContent: 'flex-start', py: 1.5, px: 2, textTransform: 'none' }}
            >
              <Box sx={{ textAlign: 'left' }}>
                <Typography variant="body1" fontWeight="bold">
                  Use Existing Schema
                </Typography>
                <Typography variant="caption" color="text.secondary">
                  Connect to the existing kasal schema as-is
                </Typography>
              </Box>
            </Button>
          ) : null}
        </Box>

        {schemaExists && (
          <Alert severity="warning" sx={{ mt: 2 }}>
            Recreate options will delete existing data in the kasal schema.
          </Alert>
        )}
      </DialogContent>
      <DialogActions>
        <Button onClick={() => setShowMigrationDialog(false)}>
          Cancel
        </Button>
      </DialogActions>
    </Dialog>
  );
}
