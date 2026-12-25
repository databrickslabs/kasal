import { Accordion, AccordionDetails, AccordionSummary, Alert, Box, Button, Grid, IconButton, List, ListItem, ListItemSecondaryAction, ListItemText, TextField, Typography } from '@mui/material';
import {
  CloudUpload as UploadIcon,
  CloudDownload as DownloadIcon,
  Refresh as RefreshIcon,
  ExpandMore as ExpandMoreIcon,
  OpenInNew as OpenInNewIcon,
  CloudQueue as CloudIcon,
} from '@mui/icons-material';
import { useDatabaseStore } from '../../../../store/databaseStore';
import { formatDate, formatSize } from './databaseManagementModel';
import type { BackupLocation } from './useBackupLocation';
import type { BackupRestore } from './useBackupRestore';

/** Backups & restore accordion: volume location, export/import actions and the backup list. */
interface BackupRestoreAccordionProps {
  backupLocation: BackupLocation;
  backups: BackupRestore;
}

export function BackupRestoreAccordion({ backupLocation, backups }: BackupRestoreAccordionProps) {
  const { databaseInfo } = useDatabaseStore();
  // In-app backup covers SQLite and PostgreSQL 'public'; the server refuses Lakebase (400).
  const onLakebase = databaseInfo?.database_type === 'lakebase';
  return (
      <Accordion disableGutters variant="outlined" sx={{ mt: 1.5, borderRadius: 2, '&:before': { display: 'none' } }}>
        <AccordionSummary expandIcon={<ExpandMoreIcon />}>
          <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
            <CloudIcon fontSize="small" color="action" />
            <Typography fontWeight={600}>Backups &amp; restore</Typography>
            <Typography variant="caption" color="text.secondary">
              import or export a database snapshot
            </Typography>
          </Box>
        </AccordionSummary>
        <AccordionDetails>
        <Box>
            <Grid container spacing={2} sx={{ mb: 3 }}>
              <Grid item xs={12} md={4}>
                <TextField
                  fullWidth
                  label="Catalog"
                  value={backupLocation.catalog}
                  onChange={(e) => backupLocation.setCatalog(e.target.value)}
                />
              </Grid>
              <Grid item xs={12} md={4}>
                <TextField
                  fullWidth
                  label="Schema"
                  value={backupLocation.schema}
                  onChange={(e) => backupLocation.setSchema(e.target.value)}
                />
              </Grid>
              <Grid item xs={12} md={4}>
                <TextField
                  fullWidth
                  label="Volume Name"
                  value={backupLocation.volumeName}
                  onChange={(e) => backupLocation.setVolumeName(e.target.value)}
                />
              </Grid>
            </Grid>

            {!backupLocation.hasDatabricksApiKey && <Typography variant="body2" color="text.secondary" sx={{ mb: 2 }}>
              Add a Databricks API key in API Keys to import or export backups.
            </Typography>}
            {onLakebase && <Alert severity="info" sx={{ mb: 2 }}>
              In-app backup and restore do not cover Lakebase. Protect this database with Lakebase point-in-time restore.
            </Alert>}
            <Box sx={{ display: 'flex', gap: 1, mb: 2, flexWrap: 'wrap', alignItems: 'flex-start' }}>
              <Box sx={{ display: 'flex', flexDirection: 'column' }}>
                <Button
                  variant="contained"
                  startIcon={<UploadIcon />}
                  onClick={() => backups.setExportDialog(true)}
                  disabled={!backupLocation.hasDatabricksApiKey || onLakebase}
                >
                  Export to Volume
                </Button>
              </Box>
              <Box sx={{ display: 'flex', flexDirection: 'column' }}>
                <Button
                  variant="outlined"
                  startIcon={<DownloadIcon />}
                  onClick={() => {
                    backups.loadBackups();
                    backups.setImportDialog(true);
                  }}
                  disabled={!backupLocation.hasDatabricksApiKey || onLakebase}
                >
                  Import from Volume
                </Button>
              </Box>
              <Button
                variant="outlined"
                startIcon={<RefreshIcon />}
                onClick={backups.loadBackups}
              >
                List Backups
              </Button>
            </Box>

            {backups.backups && backups.backups.backups && backups.backups.backups.length > 0 && (
              <Box>
                <Typography variant="subtitle1" gutterBottom>
                  Available Backups ({backups.backups.total_backups})
                </Typography>
                {backups.backups.volume_path && (
                  <Typography variant="body2" color="text.secondary" sx={{ mb: 2 }}>
                    Volume Path: {backups.backups.volume_path}
                  </Typography>
                )}
                <List>
                  {backups.backups.backups.map((backup) => (
                    <ListItem key={backup.filename} divider>
                      <ListItemText
                        primary={backup.filename}
                        secondary={`${formatSize(backup.size_mb)} • ${formatDate(backup.created_at)}`}
                      />
                      <ListItemSecondaryAction>
                        {backup.databricks_url && (
                          <IconButton
                            edge="end"
                            onClick={() => window.open(backup.databricks_url, '_blank')}
                            title="View in Databricks"
                          >
                            <OpenInNewIcon />
                          </IconButton>
                        )}
                      </ListItemSecondaryAction>
                    </ListItem>
                  ))}
                </List>
              </Box>
            )}
        </Box>
        </AccordionDetails>
      </Accordion>
  );
}
