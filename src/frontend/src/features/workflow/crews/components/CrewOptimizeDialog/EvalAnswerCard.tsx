import React from 'react';
import { Box, Button, Chip, Paper, Typography } from '@mui/material';
import type {
  CrewEval,
  LLMJudge,
} from '../../../../../api/config/PromptOptimizationService';
import EvalAnswerDetail from './EvalAnswerDetail';
import EvalGradingForm from './EvalGradingForm';
import type { EvalGrading } from './useEvalGrading';

interface EvalAnswerCardProps {
  ev: CrewEval;
  assignedJudges: LLMJudge[];
  evalState: EvalGrading;
}

/** One evaluation answer: a one-line summary, and the grading form when expanded. */
const EvalAnswerCard: React.FC<EvalAnswerCardProps> = ({ ev, assignedJudges, evalState }) => {
  const expanded = evalState.expandedEval === ev.trace_id;
  return (
    <Paper variant="outlined" sx={{ p: 1.5, mb: 1 }}>
      <Box sx={{ display: 'flex', alignItems: 'center', gap: 1.5 }}>
        <Typography variant="body2" sx={{ flex: 1 }} noWrap>
          {ev.deliverable.slice(0, 110) || '(empty deliverable)'}
        </Typography>
        {ev.assessment_count > 0 && (
          <Chip
            size="small"
            color="success"
            variant="outlined"
            label={`${ev.assessment_count} graded`}
          />
        )}
        <Button
          size="small"
          onClick={() =>
            evalState.setExpandedEval(expanded ? null : ev.trace_id)
          }
        >
          {expanded ? 'Hide' : 'Grade'}
        </Button>
      </Box>
      {expanded && (
        <Box sx={{ mt: 1.5 }}>
          <EvalAnswerDetail deliverable={ev.deliverable} />
          <EvalGradingForm
            traceId={ev.trace_id}
            assignedJudges={assignedJudges}
            evalState={evalState}
          />
        </Box>
      )}
    </Paper>
  );
};

export default EvalAnswerCard;
