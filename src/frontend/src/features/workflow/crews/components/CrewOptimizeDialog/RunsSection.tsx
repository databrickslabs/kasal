import React from 'react';
import { Typography } from '@mui/material';
import RunCard from './RunCard';
import SectionHeader from './SectionHeader';
import type { OptimizeRuns } from './useOptimizeRuns';

/** The "Optimization runs" list. */
const RunsSection: React.FC<{ optimize: OptimizeRuns }> = ({ optimize }) => (
  <>
    <SectionHeader title="Optimization runs" />
    {optimize.runs.length === 0 && (
      <Typography variant="body2" color="text.secondary">
        No optimizations yet. Start an evaluation to compare prompt quality and review proposed improvements.
      </Typography>
    )}
    {optimize.runs.map((run) => (
      <RunCard key={run.run_id} run={run} optimize={optimize} />
    ))}
  </>
);

export default RunsSection;
