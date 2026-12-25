import React from 'react';
import { Button, Chip, IconButton, Tooltip } from '@mui/material';
import ExpandLessIcon from '@mui/icons-material/ExpandLess';
import ExpandMoreIcon from '@mui/icons-material/ExpandMore';
import type { PromptOptimizationRun } from '../../../../../api/config/PromptOptimizationService';

interface RunActionButtonsProps {
  run: PromptOptimizationRun;
  changedCount: number;
  expanded: boolean;
  applying: string | null;
  cancelling: string | null;
  deleting: string | null;
  onCancel: (runId: string) => void;
  onDelete: (runId: string) => void;
  onApply: (runId: string) => void;
  onRevert: (runId: string) => void;
  onToggleExpand: () => void;
}

/** Stop / delete / apply / revert buttons for one run, and its expand toggle. */
const RunActionButtons: React.FC<RunActionButtonsProps> = ({
  run,
  changedCount,
  expanded,
  applying,
  cancelling,
  deleting,
  onCancel,
  onDelete,
  onApply,
  onRevert,
  onToggleExpand,
}) => (
  <>
    {(run.status === 'running' || run.status === 'pending') && (
      <Button
        size="small"
        color="error"
        variant="outlined"
        disabled={cancelling === run.run_id}
        onClick={() => onCancel(run.run_id)}
      >
        {cancelling === run.run_id ? 'Stopping…' : 'Stop'}
      </Button>
    )}
    <Button
      size="small"
      color="error"
      variant="text"
      disabled={deleting === run.run_id}
      onClick={() => onDelete(run.run_id)}
    >
      {deleting === run.run_id ? 'Deleting…' : 'Delete'}
    </Button>
    {run.judge_model && run.model && run.judge_model === run.model && (
      <Tooltip title="This run was graded by the same model the crew ran on. A model judging its own deliverables prefers them, so treat the score gain as unverified.">
        <Chip
          size="small"
          color="warning"
          variant="outlined"
          label="judged itself"
        />
      </Tooltip>
    )}
    {run.status === 'completed' && changedCount > 0 && !run.applied && (
      <Button
        size="small"
        variant="outlined"
        disabled={applying === run.run_id}
        onClick={() => onApply(run.run_id)}
      >
        {applying === run.run_id
          ? 'Applying…'
          : `Apply ${changedCount} changes`}
      </Button>
    )}
    {run.applied && run.revertible && (
      <Tooltip title="Restore the agent and task prompts exactly as they were immediately before this apply. Worth doing if the crew got WORSE — optimization gain shrinks and can invert as a crew grows. Works once: the snapshot is consumed.">
        <Button
          size="small"
          color="warning"
          variant="outlined"
          disabled={applying === run.run_id}
          onClick={() => onRevert(run.run_id)}
        >
          {applying === run.run_id ? 'Reverting…' : 'Revert'}
        </Button>
      </Tooltip>
    )}
    <IconButton size="small" onClick={onToggleExpand}>
      {expanded ? (
        <ExpandLessIcon fontSize="small" />
      ) : (
        <ExpandMoreIcon fontSize="small" />
      )}
    </IconButton>
  </>
);

export default RunActionButtons;
