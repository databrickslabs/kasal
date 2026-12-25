import { Box, Button, CircularProgress, Dialog, DialogActions, DialogContent, DialogTitle, Typography } from '@mui/material';
import { DataObject as DataObjectIcon } from '@mui/icons-material';
import { useDatabaseStore } from '../../../../store/databaseStore';
import type { useMigrationLogs } from './useMigrationLogs';

type MigrationLogs = ReturnType<typeof useMigrationLogs>;

function downloadMigrationLogs(lines: string[]): void {
  const logText = lines.join('\n');
  const blob = new Blob([logText], { type: 'text/plain' });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = `migration-logs-${new Date().toISOString()}.txt`;
  a.click();
  URL.revokeObjectURL(url);
}

/** Live migration progress: scrolling monospace log with a download button. */
export function MigrationLogsDialog({ logs }: { logs: MigrationLogs }) {
  const { loading } = useDatabaseStore();
  return (
    <Dialog
      open={logs.dialogOpen}
      onClose={() => logs.setDialogOpen(false)}
      maxWidth="lg"
      fullWidth
      PaperProps={{
        sx: { height: '80vh' }
      }}
    >
      <DialogTitle>
        <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
          <DataObjectIcon />
          Migration Logs
          {loading && <CircularProgress size={20} sx={{ ml: 1 }} />}
        </Box>
      </DialogTitle>
      <DialogContent dividers>
        <Box
          sx={{
            fontFamily: 'monospace',
            fontSize: '0.875rem',
            whiteSpace: 'pre-wrap',
            bgcolor: 'grey.900',
            color: 'grey.100',
            p: 2,
            borderRadius: 1,
            height: '100%',
            overflow: 'auto',
            '&::-webkit-scrollbar': {
              width: '8px',
            },
            '&::-webkit-scrollbar-track': {
              bgcolor: 'grey.800',
            },
            '&::-webkit-scrollbar-thumb': {
              bgcolor: 'grey.600',
              borderRadius: '4px',
              '&:hover': {
                bgcolor: 'grey.500',
              },
            },
          }}
        >
          {logs.logs.length === 0 ? (
            <Typography color="grey.400">
              Waiting for migration to start...
            </Typography>
          ) : (
            logs.logs.map((log, index) => (
              <Box key={index} sx={{ mb: 0.5 }}>
                {log}
              </Box>
            ))
          )}
          <div ref={logs.endRef} />
        </Box>
      </DialogContent>
      <DialogActions>
        <Button
          onClick={() => downloadMigrationLogs(logs.logs)}
          disabled={logs.logs.length === 0}
        >
          Download Logs
        </Button>
        <Button onClick={() => logs.setDialogOpen(false)}>
          Close
        </Button>
      </DialogActions>
    </Dialog>
  );
}
