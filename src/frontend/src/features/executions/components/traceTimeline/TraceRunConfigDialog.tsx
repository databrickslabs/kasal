import { Box, Button, Chip, Dialog, DialogActions, DialogContent, DialogTitle, IconButton, Paper, Typography } from '@mui/material';
import CloseIcon from '@mui/icons-material/Close';
import TuneIcon from '@mui/icons-material/Tune';
import type { RunConfig } from '../../../../types/execution/trace';
import { RunConfigAgentsSection, RunConfigTasksSection } from './TraceRunConfigSections';

export interface TraceRunConfigDialogProps {
  open: boolean;
  onClose: () => void;
  runConfig?: RunConfig;
}

// The Run Configuration dialog: the crew, its agents and tasks, and the inputs
// the run was started with.
export function TraceRunConfigDialog({ open, onClose, runConfig }: TraceRunConfigDialogProps) {
  return (
    <Dialog
      open={open}
      onClose={onClose}
      maxWidth="md"
      fullWidth
    >
      <DialogTitle sx={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
        <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
          <TuneIcon color="primary" />
          <Typography variant="h6">Run Configuration</Typography>
        </Box>
        <IconButton onClick={onClose} size="small">
          <CloseIcon />
        </IconButton>
      </DialogTitle>
      <DialogContent dividers>
        {runConfig && (
          <Box sx={{ maxHeight: '60vh', overflow: 'auto' }}>
            {/* Run Name from crew_inputs */}
            {runConfig.crew_inputs?.run_name != null && (
              <Box sx={{ mb: 2 }}>
                <Typography variant="caption" color="text.secondary">Run Name</Typography>
                <Typography variant="subtitle1" fontWeight="bold">
                  {String(runConfig.crew_inputs.run_name)}
                </Typography>
              </Box>
            )}

            {/* Crew Info */}
            {(runConfig.crew_key || runConfig.crew_id) && (
              <Box sx={{ display: 'flex', gap: 1, mb: 2, flexWrap: 'wrap' }}>
                {runConfig.crew_key && (
                  <Chip label={`Crew: ${runConfig.crew_key}`} size="small" color="primary" variant="outlined" />
                )}
                {runConfig.crew_id && (
                  <Chip label={`ID: ${runConfig.crew_id.substring(0, 8)}...`} size="small" variant="outlined" />
                )}
              </Box>
            )}

            {runConfig.crew_agents.length > 0 && (
              <RunConfigAgentsSection agents={runConfig.crew_agents} />
            )}

            {runConfig.crew_tasks.length > 0 && (
              <RunConfigTasksSection tasks={runConfig.crew_tasks} />
            )}

            {/* Additional Inputs Section */}
            {runConfig.crew_inputs && Object.keys(runConfig.crew_inputs).filter(k => k !== 'run_name').length > 0 && (
              <Box>
                <Typography variant="subtitle1" fontWeight="bold" sx={{ mb: 1 }}>
                  Crew Inputs
                </Typography>
                <Paper sx={{ p: 1.5, bgcolor: 'action.hover', borderRadius: 1 }}>
                  <pre style={{ margin: 0, whiteSpace: 'pre-wrap', wordBreak: 'break-word', fontSize: '0.8rem' }}>
                    {JSON.stringify(
                      Object.fromEntries(
                        Object.entries(runConfig.crew_inputs).filter(([k]) => k !== 'run_name')
                      ),
                      null,
                      2
                    )}
                  </pre>
                </Paper>
              </Box>
            )}
          </Box>
        )}
      </DialogContent>
      <DialogActions>
        <Button onClick={onClose} size="small">
          Close
        </Button>
      </DialogActions>
    </Dialog>
  );
}
