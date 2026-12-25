import React from 'react';
import { Chip, CircularProgress, Tooltip, Typography } from '@mui/material';
import type { PromptOptimizationRun } from '../../../../../api/config/PromptOptimizationService';
import { statusColor } from './optimizeHelpers';

/** Status, progress, score and provenance chips for one run (the row's left side). */
const RunStatusChips: React.FC<{ run: PromptOptimizationRun }> = ({ run }) => (
  <>
    <Chip size="small" label={run.status} color={statusColor(run.status)} />
    {run.status === 'running' && <CircularProgress size={14} />}
    {typeof run.executions_used === 'number' &&
      typeof run.execution_cap === 'number' && (
        <Chip
          size="small"
          variant="outlined"
          label={`${run.executions_used}/${run.execution_cap} executions`}
        />
      )}
    {typeof run.candidates_tried === 'number' && run.candidates_tried > 1 && (
      <Tooltip title="Distinct prompt variants executed (baseline + GEPA candidates). Re-evaluations of an already-executed variant are cached and free.">
        <Chip
          size="small"
          variant="outlined"
          label={`${run.candidates_tried} variants tried`}
        />
      </Tooltip>
    )}
    {typeof run.human_feedback_count === 'number' &&
      run.human_feedback_count > 0 && (
        <Tooltip title="Your grades, comments and expectations on past evaluation answers — folded into this run's judge rubric AND into what the GEPA reflection model sees.">
          <Chip
            size="small"
            variant="outlined"
            color="secondary"
            label={`guided by ${run.human_feedback_count} human notes`}
          />
        </Tooltip>
      )}
    {typeof run.initial_score === 'number' &&
      typeof run.final_score === 'number' && (
        <Chip
          size="small"
          variant="outlined"
          label={`score ${run.initial_score.toFixed(2)} → ${run.final_score.toFixed(2)}`}
        />
      )}
    {run.applied && (
      <Chip size="small" color="success" variant="outlined" label="applied" />
    )}
    <Typography variant="caption" color="text.secondary">
      {run.created_at ? new Date(run.created_at).toLocaleString() : ''}
    </Typography>
  </>
);

export default RunStatusChips;
