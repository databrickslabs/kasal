import React, { useId, useState } from 'react';
import { Alert, Box, DialogContent, DialogTitle, IconButton, Typography } from '@mui/material';
import AutoFixHighIcon from '@mui/icons-material/AutoFixHigh';
import CloseIcon from '@mui/icons-material/Close';
import CrewOptimizeFrame from './CrewOptimizeFrame';
import { useBuiltinJudges } from '../hooks/useBuiltinJudges';
import { useCrewLabels } from '../hooks/useCrewLabels';
import DeleteJudgeDialog from './CrewOptimizeDialog/DeleteJudgeDialog';
import EditJudgeDialog from './CrewOptimizeDialog/EditJudgeDialog';
import EvalAnswersSection from './CrewOptimizeDialog/EvalAnswersSection';
import type { RunConfigValues } from './CrewOptimizeDialog/RunConfigFields';
import RunConfigSection from './CrewOptimizeDialog/RunConfigSection';
import RunsSection from './CrewOptimizeDialog/RunsSection';
import { errorSummary } from './CrewOptimizeDialog/optimizeHelpers';
import { useCrewJudges } from './CrewOptimizeDialog/useCrewJudges';
import { useCrewOptimizeLoader } from './CrewOptimizeDialog/useCrewOptimizeLoader';
import { useEvalGrading } from './CrewOptimizeDialog/useEvalGrading';
import { useJudgeEditor } from './CrewOptimizeDialog/useJudgeEditor';
import { useOptimizeRuns } from './CrewOptimizeDialog/useOptimizeRuns';

interface CrewOptimizeDialogProps {
  open: boolean;
  embedded?: boolean;
  crewId: string | null;
  crewName?: string;
  onClose: () => void;
}

/**
 * GEPA optimization for a saved crew: every evaluation EXECUTES the crew for
 * real and judges score the final deliverable. Evaluation answers are graded
 * here (per judge) and proposals are applied back to the crew's records.
 */
const CrewOptimizeDialog: React.FC<CrewOptimizeDialogProps> = ({
  open,
  embedded = false,
  crewId,
  crewName,
  onClose,
}) => {
  const titleId = useId();
  const optimizerLabelId = useId();
  const judgeLabelId = useId();
  const [model, setModel] = useState('');
  // One evaluator selection drives the run and newly created criteria.
  const [runJudgeModel, setRunJudgeModel] = useState('');
  const [budget, setBudget] = useState(10);
  const [guidance, setGuidance] = useState('');
  const [error, setError] = useState<string | null>(null);
  // MLflow built-in judges picked for the next run.
  const labels = useCrewLabels(open, crewId);
  const builtin = useBuiltinJudges(open, labels.present);
  const runs = useOptimizeRuns({ crewId, setError });
  const judges = useCrewJudges({ crewId, setError, runJudgeModel });
  const evalState = useEvalGrading({ crewId, setError, assignedJudges: judges.assignedJudges });
  const editor = useJudgeEditor({ setError, refreshJudges: judges.refreshJudges });
  const hasActiveRun = runs.runs.some((r) => r.status === 'pending' || r.status === 'running');
  const { models } = useCrewOptimizeLoader({
    open,
    setError,
    hasActiveRun,
    runs,
    evals: evalState,
    judges,
  });
  const config: RunConfigValues = {
    model,
    setModel,
    runJudgeModel,
    setRunJudgeModel,
    budget,
    setBudget,
    guidance,
    setGuidance,
  };

  return (
    <CrewOptimizeFrame open={open} onClose={onClose} titleId={titleId} embedded={embedded}>
      <DialogTitle id={`${titleId}-header`} sx={{ display: 'flex', alignItems: 'flex-start', gap: 1.5, px: 3, pt: 3, pb: 1.5 }}>
        <AutoFixHighIcon sx={{ fontSize: 23, color: 'text.secondary', mt: 0.5 }} />
        <Box sx={{ flex: 1, minWidth: 0 }}>
          <Typography id={titleId} variant="h6" component="h2" sx={{ fontWeight: 600 }}>Optimize crew</Typography>
          {crewName && <Typography variant="body2" color="text.secondary" sx={{ mt: 0.5 }}>{crewName}</Typography>}
        </Box>
        {!embedded && <IconButton aria-label="Close optimization" onClick={onClose} size="small"><CloseIcon fontSize="small" /></IconButton>}
      </DialogTitle>
      <DialogContent sx={{ px: 3, pb: 3 }}>
        <Typography variant="body2" color="text.secondary" sx={{ mb: 3, maxWidth: 760 }}>
          Improve this crew’s agent and task prompts. Each evaluation runs the crew and scores its deliverable. Review the results before applying any changes.
        </Typography>
        {error && (
          <Alert severity="error" sx={{ mb: 2 }} onClose={() => setError(null)}>
            {errorSummary(error)}
            {error.includes('\n') && (
              <Typography
                variant="caption"
                component="div"
                sx={{ mt: 0.5, opacity: 0.8 }}
              >
                Expand the failed run below for the full details.
              </Typography>
            )}
          </Alert>
        )}
        <RunConfigSection
          embedded={embedded}
          optimizerLabelId={optimizerLabelId}
          judgeLabelId={judgeLabelId}
          crewId={crewId}
          models={models}
          config={config}
          judges={judges}
          editor={editor}
          labels={labels}
          builtin={builtin}
          starting={runs.starting}
          hasActiveRun={hasActiveRun}
          onStart={() =>
            runs.start({ model, judgeModel: runJudgeModel, guidance, budget, builtin, labels })
          }
        />
        <RunsSection optimize={runs} />
        <EvalAnswersSection evalState={evalState} assignedJudges={judges.assignedJudges} />
      </DialogContent>
      <EditJudgeDialog editor={editor} models={models} />
      <DeleteJudgeDialog editor={editor} />
    </CrewOptimizeFrame>
  );
};

export default CrewOptimizeDialog;
