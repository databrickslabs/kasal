import React from 'react';
import { Alert, Box, Chip, TextField } from '@mui/material';
import type { PromptOptimizationRun } from '../../../../../api/config/PromptOptimizationService';
import { fieldLabel } from './optimizeHelpers';

interface RunDetailsProps {
  run: PromptOptimizationRun;
  changed: string[];
}

/** The expanded body of a run: its error, and a current/proposed pair per changed field. */
const RunDetails: React.FC<RunDetailsProps> = ({ run, changed }) => (
  <Box sx={{ mt: 1.5 }}>
    {run.error && (
      <Alert severity="error" sx={{ mb: 1.5, whiteSpace: 'pre-wrap' }}>
        {run.error}
      </Alert>
    )}
    {run.status === 'completed' && changed.length === 0 && (
      <Alert severity="info">
        No field changes proposed — the baseline prompts won this
        run&apos;s search.
      </Alert>
    )}
    {changed.map((key) => (
      <Box key={key} sx={{ mb: 2 }}>
        <Chip
          size="small"
          variant="outlined"
          label={fieldLabel(key)}
          sx={{ mb: 0.5 }}
        />
        <Box sx={{ display: 'flex', gap: 2, flexWrap: 'wrap' }}>
          <TextField
            fullWidth
            multiline
            maxRows={6}
            size="small"
            label="Current"
            value={run.baseline_fields?.[key] || ''}
            InputProps={{ readOnly: true, sx: { fontSize: 13 } }}
            sx={{ flex: 1, minWidth: 260 }}
          />
          <TextField
            fullWidth
            multiline
            maxRows={6}
            size="small"
            label="Proposed"
            value={run.optimized_fields?.[key] || ''}
            InputProps={{ readOnly: true, sx: { fontSize: 13 } }}
            sx={{ flex: 1, minWidth: 260 }}
          />
        </Box>
      </Box>
    ))}
  </Box>
);

export default RunDetails;
