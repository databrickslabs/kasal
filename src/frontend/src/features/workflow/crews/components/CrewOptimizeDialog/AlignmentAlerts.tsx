import React from 'react';
import { Alert, Box, Typography } from '@mui/material';
import type { JudgeAlignment } from '../../../../../api/config/PromptOptimizationService';

interface AlignmentAlertsProps {
  alignments: Record<string, JudgeAlignment>;
  onDismiss: (fullName: string) => void;
}

/** One dismissible "learned from your grades" notice per aligned judge. */
const AlignmentAlerts: React.FC<AlignmentAlertsProps> = ({ alignments, onDismiss }) => (
  <>
    {Object.values(alignments).map((a) => (
      <Alert
        key={a.full_name}
        severity="success"
        variant="outlined"
        sx={{ mt: 1 }}
        onClose={() => onDismiss(a.full_name)}
      >
        <Typography variant="body2" sx={{ fontWeight: 600 }}>
          {a.name} learned from {a.traces_used} graded answer
          {a.traces_used === 1 ? '' : 's'}
        </Typography>
        {a.guidelines.length > 0 ? (
          <Box component="ul" sx={{ m: 0, mt: 0.5, pl: 2 }}>
            {a.guidelines.map((g, i) => (
              <Typography key={`${a.full_name}-${i}`} component="li" variant="body2">
                {g}
              </Typography>
            ))}
          </Box>
        ) : (
          <Typography variant="body2" color="text.secondary">
            No new guidelines — the judge already agreed with your grades. Grade more
            answers with it selected and align again.
          </Typography>
        )}
      </Alert>
    ))}
  </>
);

export default AlignmentAlerts;
