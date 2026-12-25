import React from 'react';
import { Box, Paper } from '@mui/material';
import type { PromptOptimizationRun } from '../../../../../api/config/PromptOptimizationService';
import RunActionButtons from './RunActionButtons';
import RunDetails from './RunDetails';
import RunStatusChips from './RunStatusChips';
import { changedFields } from './optimizeHelpers';
import type { OptimizeRuns } from './useOptimizeRuns';

interface RunCardProps {
  run: PromptOptimizationRun;
  optimize: OptimizeRuns;
}

/** One optimization run: a summary row, and its details when expanded. */
const RunCard: React.FC<RunCardProps> = ({ run, optimize }) => {
  const changed = changedFields(run);
  const expanded = optimize.expandedRun === run.run_id;
  return (
    <Paper variant="outlined" sx={{ p: 1.5, mb: 1 }}>
      <Box sx={{ display: 'flex', alignItems: 'center', gap: 1.5, flexWrap: 'wrap' }}>
        <RunStatusChips run={run} />
        <Box sx={{ flexGrow: 1 }} />
        <RunActionButtons
          run={run}
          changedCount={changed.length}
          expanded={expanded}
          applying={optimize.applying}
          cancelling={optimize.cancelling}
          deleting={optimize.deleting}
          onCancel={optimize.handleCancel}
          onDelete={optimize.handleDelete}
          onApply={optimize.handleApply}
          onRevert={optimize.handleRevert}
          onToggleExpand={() =>
            optimize.setExpandedRun(expanded ? null : run.run_id)
          }
        />
      </Box>
      {expanded && <RunDetails run={run} changed={changed} />}
    </Paper>
  );
};

export default RunCard;
