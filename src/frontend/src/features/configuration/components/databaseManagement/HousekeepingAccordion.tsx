import { Accordion, AccordionDetails, AccordionSummary, Alert, Box, Button, Chip, CircularProgress, Dialog, DialogActions, DialogContent, DialogContentText, DialogTitle, TextField, Typography } from '@mui/material';
import { DeleteSweep as DeleteSweepIcon, ExpandMore as ExpandMoreIcon } from '@mui/icons-material';
import { useDatabaseStore } from '../../../../store/databaseStore';
import type { Housekeeping } from './useHousekeeping';

/** Data cleanup accordion: delete old execution history, traces, logs and LLM logs. */
export function HousekeepingAccordion({ housekeeping }: { housekeeping: Housekeeping }) {
  const { loading, databaseInfo } = useDatabaseStore();
  const {
    housekeepingDate,
    setHousekeepingDate,
    housekeepingLoading,
    housekeepingResult,
    setHousekeepingResult,
    showHousekeepingConfirm,
    setShowHousekeepingConfirm,
    runHousekeeping,
  } = housekeeping;

  return (
      <Accordion disableGutters variant="outlined" sx={{ borderRadius: 2, '&:before': { display: 'none' } }}>
        <AccordionSummary expandIcon={<ExpandMoreIcon />}>
          <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
            <DeleteSweepIcon fontSize="small" color="action" />
            <Typography fontWeight={600}>Data cleanup</Typography>
            <Typography variant="caption" color="text.secondary">
              remove older activity
            </Typography>
          </Box>
        </AccordionSummary>
        <AccordionDetails>
        {loading && !databaseInfo && (
          <Box sx={{ display: 'flex', alignItems: 'center', gap: 2, py: 4, justifyContent: 'center' }}>
            <CircularProgress size={24} />
            <Typography color="text.secondary">Loading database information...</Typography>
          </Box>
        )}
        <Box>
            <Typography variant="body2" color="text.secondary" sx={{ mb: 2 }}>
              Delete execution history, traces, logs, and LLM logs older than a specified date.
              This can reduce database size and speed up migrations.
            </Typography>
            <Box sx={{ display: 'flex', gap: 2, alignItems: 'flex-start', flexWrap: 'wrap' }}>
              <TextField
                type="date"
                label="Cutoff Date"
                value={housekeepingDate}
                onChange={(e) => {
                  setHousekeepingDate(e.target.value);
                  setHousekeepingResult(null);
                }}
                InputLabelProps={{ shrink: true }}
                helperText="Records older than this date will be deleted"
                sx={{ minWidth: 200 }}
              />
              <Button
                variant="outlined"
                color="warning"
                startIcon={housekeepingLoading ? <CircularProgress size={18} /> : <DeleteSweepIcon />}
                onClick={() => setShowHousekeepingConfirm(true)}
                disabled={housekeepingLoading || !housekeepingDate}
                sx={{ mt: 1 }}
              >
                {housekeepingLoading ? 'Running...' : 'Run Housekeeping'}
              </Button>
            </Box>
            {housekeepingResult && housekeepingResult.success && (
              <Alert severity="success" sx={{ mt: 2 }}>
                <Typography variant="body2" fontWeight="bold">
                  Housekeeping completed — {housekeepingResult.total_deleted} records deleted
                </Typography>
                <Box sx={{ mt: 1 }}>
                  {housekeepingResult.deleted && Object.entries(housekeepingResult.deleted).map(([table, count]) => (
                    <Chip
                      key={table}
                      label={`${table}: ${count}`}
                      size="small"
                      sx={{ m: 0.5 }}
                      color={count > 0 ? 'primary' : 'default'}
                      variant={count > 0 ? 'filled' : 'outlined'}
                    />
                  ))}
                </Box>
              </Alert>
            )}
            {housekeepingResult && !housekeepingResult.success && (
              <Alert severity="error" sx={{ mt: 2 }}>
                {housekeepingResult.error || 'Housekeeping failed'}
              </Alert>
            )}
        </Box>

        {/* Housekeeping Confirmation Dialog */}
        <Dialog open={showHousekeepingConfirm} onClose={() => setShowHousekeepingConfirm(false)}>
          <DialogTitle>Confirm Data Housekeeping</DialogTitle>
          <DialogContent>
            <DialogContentText>
              This will permanently delete all records older than <strong>{housekeepingDate}</strong> from the following tables:
            </DialogContentText>
            <Box sx={{ mt: 1, ml: 2 }}>
              <Typography variant="body2">• executionhistory (+ taskstatus, errortrace)</Typography>
              <Typography variant="body2">• execution_trace</Typography>
              <Typography variant="body2">• execution_logs</Typography>
              <Typography variant="body2">• llmlog</Typography>
            </Box>
            <DialogContentText sx={{ mt: 2 }}>
              This action cannot be undone. Are you sure?
            </DialogContentText>
          </DialogContent>
          <DialogActions>
            <Button onClick={() => setShowHousekeepingConfirm(false)}>Cancel</Button>
            <Button
              color="warning"
              variant="contained"
              onClick={runHousekeeping}
            >
              Delete Old Data
            </Button>
          </DialogActions>
        </Dialog>
        </AccordionDetails>
      </Accordion>
  );
}
