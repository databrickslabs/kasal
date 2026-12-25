import { Alert, Box, Button, CircularProgress, Dialog, DialogActions, DialogContent, DialogTitle, List, ListItem, ListItemText, Typography } from '@mui/material';
import { OpenInNew as OpenInNewIcon } from '@mui/icons-material';
import { useDatabaseStore } from '../../../../store/databaseStore';
import { formatDate, formatSize } from './databaseManagementModel';
import type { BackupLocation } from './useBackupLocation';
import type { BackupRestore } from './useBackupRestore';

interface BackupDialogsProps {
  backupLocation: BackupLocation;
  backups: BackupRestore;
}

/** Export, import and export-result dialogs for in-app backups. */
export function BackupDialogs({ backupLocation, backups }: BackupDialogsProps) {
  const { loading } = useDatabaseStore();
  const { catalog, schema, volumeName } = backupLocation;
  const {
    exportDialog,
    setExportDialog,
    importDialog,
    setImportDialog,
    selectedBackup,
    setSelectedBackup,
    exportResult,
    setExportResult,
    handleExport,
    handleImport,
  } = backups;

  return (
    <>
      {/* Export Dialog */}
      <Dialog open={exportDialog} onClose={() => setExportDialog(false)} maxWidth="sm" fullWidth>
        <DialogTitle>Export Database to Databricks Volume</DialogTitle>
        <DialogContent>
          <Box sx={{ pt: 2 }}>
            <Alert severity="info">
              Database will be exported as a .db file to: /Volumes/{catalog}/{schema}/{volumeName}/
            </Alert>
          </Box>
        </DialogContent>
        <DialogActions>
          <Button onClick={() => setExportDialog(false)}>Cancel</Button>
          <Button onClick={handleExport} variant="contained" disabled={loading}>
            {loading ? <CircularProgress size={20} /> : 'Export'}
          </Button>
        </DialogActions>
      </Dialog>

      {/* Import Dialog */}
      <Dialog open={importDialog} onClose={() => setImportDialog(false)} maxWidth="md" fullWidth>
        <DialogTitle>Import Database from Databricks Volume</DialogTitle>
        <DialogContent>
          {backups.backups && backups.backups.backups && backups.backups.backups.length > 0 ? (
            <Box sx={{ pt: 2 }}>
              <Typography variant="body2" sx={{ mb: 2 }}>
                Select a backup to import:
              </Typography>
              <List>
                {backups.backups.backups.map((backup) => (
                  <ListItem
                    key={backup.filename}
                    sx={{
                      cursor: 'pointer',
                      backgroundColor: selectedBackup === backup.filename ? 'action.selected' : 'transparent',
                      '&:hover': {
                        backgroundColor: 'action.hover'
                      }
                    }}
                    onClick={() => setSelectedBackup(backup.filename)}
                  >
                    <ListItemText
                      primary={backup.filename}
                      secondary={`${formatSize(backup.size_mb)} • ${formatDate(backup.created_at)}`}
                    />
                  </ListItem>
                ))}
              </List>
              <Alert severity="info" sx={{ mt: 2 }}>
                The selected backup will be added to the current database (data will be merged, not replaced).
              </Alert>
            </Box>
          ) : (
            <Box sx={{ pt: 2 }}>
              <Alert severity="info">No backups found in the specified volume.</Alert>
            </Box>
          )}
        </DialogContent>
        <DialogActions>
          <Button onClick={() => setImportDialog(false)}>Cancel</Button>
          <Button
            onClick={handleImport}
            variant="contained"
            color="warning"
            disabled={loading || !selectedBackup}
          >
            {loading ? <CircularProgress size={20} /> : 'Import'}
          </Button>
        </DialogActions>
      </Dialog>

      {/* Export Result Dialog */}
      {exportResult && (
        <Dialog open={true} onClose={() => setExportResult(null)} maxWidth="md" fullWidth>
          <DialogTitle>Export Complete</DialogTitle>
          <DialogContent>
            <Box sx={{ pt: 2 }}>
              <Alert severity="success" sx={{ mb: 2 }}>
                Database exported successfully!
              </Alert>
              <Typography variant="body2" sx={{ mb: 1 }}>
                <strong>Backup Path:</strong> {exportResult.volume_path}
              </Typography>
              {exportResult.backup_filename && (
                <Typography variant="body2" sx={{ mb: 1 }}>
                  <strong>Filename:</strong> {exportResult.backup_filename}
                </Typography>
              )}
              {exportResult.size_mb && (
                <Typography variant="body2" sx={{ mb: 1 }}>
                  <strong>Size:</strong> {formatSize(exportResult.size_mb)}
                </Typography>
              )}
              {exportResult.volume_browse_url && (
                <Button
                  variant="outlined"
                  startIcon={<OpenInNewIcon />}
                  onClick={() => window.open(exportResult.volume_browse_url, '_blank')}
                  sx={{ mt: 2 }}
                >
                  View in Databricks
                </Button>
              )}
            </Box>
          </DialogContent>
          <DialogActions>
            <Button onClick={() => setExportResult(null)}>Close</Button>
          </DialogActions>
        </Dialog>
      )}
    </>
  );
}
