import React from 'react';
import { Alert, Box, Button, CircularProgress, Typography } from '@mui/material';
import AutoFixHighIcon from '@mui/icons-material/AutoFixHigh';
import type { JudgeRegistryInfo } from '../../../../../api/config/PromptOptimizationService';

interface StartOptimizationBarProps {
  starting: boolean;
  hasActiveRun: boolean;
  crewId: string | null;
  budget: number;
  judgeRegistry: JudgeRegistryInfo | null;
  onStart: () => Promise<void>;
}

/** The start button and its caption, and the notice when no prompt registry is connected. */
const StartOptimizationBar: React.FC<StartOptimizationBarProps> = ({
  starting,
  hasActiveRun,
  crewId,
  budget,
  judgeRegistry,
  onStart,
}) => (
  <>
    <Box sx={{ display: 'flex', alignItems: 'center', flexWrap: 'wrap', gap: 2, mt: 2.5 }}>
      <Button variant="contained" color="inherit" onClick={onStart} disabled={starting || hasActiveRun || !crewId || Boolean(judgeRegistry && !judgeRegistry.kind)}
        startIcon={starting ? <CircularProgress size={16} /> : <AutoFixHighIcon />}
        sx={{ borderRadius: 2.5, boxShadow: 'none', bgcolor: 'text.primary', color: 'background.paper', '&:hover': { bgcolor: 'text.secondary', boxShadow: 'none' } }}>
        {starting ? 'Starting…' : hasActiveRun ? 'Run in progress…' : 'Start optimization'}
      </Button>
      <Typography variant="caption" color="text.secondary">Up to {budget} evaluations · GEPA prompt optimization</Typography>
    </Box>
    {judgeRegistry && !judgeRegistry.kind && <Alert severity="info" icon={false} sx={{ mt: 2, bgcolor: 'action.hover', color: 'text.secondary', borderRadius: 3 }}>
      <Typography variant="body2" sx={{ fontWeight: 600, mb: 0.5 }}>Connect a prompt registry to start</Typography>
      <Typography variant="body2">Configure MLflow for this workspace to store prompt versions and optimization results.</Typography>
      {judgeRegistry.message && <Box component="details" sx={{ mt: 1, fontSize: 12 }}><summary>Setup details</summary><Typography variant="caption" component="p">{judgeRegistry.message}</Typography></Box>}
    </Alert>}
  </>
);

export default StartOptimizationBar;
