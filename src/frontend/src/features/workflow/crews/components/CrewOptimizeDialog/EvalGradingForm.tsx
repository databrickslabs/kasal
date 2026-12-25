import React from 'react';
import {
  Box,
  Button,
  FormControl,
  InputLabel,
  MenuItem,
  Select,
  TextField,
} from '@mui/material';
import type { LLMJudge } from '../../../../../api/config/PromptOptimizationService';
import type { EvalGrading } from './useEvalGrading';

interface EvalGradingFormProps {
  traceId: string;
  assignedJudges: LLMJudge[];
  evalState: EvalGrading;
}

/** The grading controls for one evaluation answer: judge, grade, comment, expectation, save. */
const EvalGradingForm: React.FC<EvalGradingFormProps> = ({ traceId, assignedJudges, evalState }) => {
  const { grading } = evalState;
  return (
    <>
      <Box
        sx={{
          display: 'flex',
          gap: 2,
          mt: 1.5,
          alignItems: 'center',
          flexWrap: 'wrap',
        }}
      >
        <FormControl size="small" sx={{ minWidth: 170 }}>
          <InputLabel>Grading for</InputLabel>
          <Select
            value={grading.judge[traceId] ?? 'overall'}
            label="Grading for"
            onChange={(e) =>
              grading.setJudge((j) => ({ ...j, [traceId]: e.target.value }))
            }
          >
            <MenuItem value="overall">Overall quality</MenuItem>
            {assignedJudges.map((j) => (
              <MenuItem key={j.full_name || j.name} value={j.name}>
                {j.name}
              </MenuItem>
            ))}
          </Select>
        </FormControl>
        <TextField
          size="small"
          type="number"
          label="Grade (0-10)"
          value={grading.grade[traceId] ?? ''}
          onChange={(e) =>
            grading.setGrade((g) => ({
              ...g,
              [traceId]: Math.max(0, Math.min(10, Number(e.target.value) || 0)),
            }))
          }
          sx={{ width: 120 }}
        />
        <TextField
          size="small"
          label="What's wrong / right? (optional)"
          value={grading.comment[traceId] ?? ''}
          onChange={(e) =>
            grading.setComment((c) => ({ ...c, [traceId]: e.target.value }))
          }
          sx={{ flex: 1, minWidth: 200 }}
        />
        <Button
          size="small"
          variant="contained"
          disabled={
            (grading.grade[traceId] === undefined &&
              !(grading.expectation[traceId] || '').trim()) ||
            evalState.submittingEval === traceId
          }
          onClick={() => evalState.handleEvalFeedback(traceId)}
        >
          {evalState.submittingEval === traceId ? 'Saving…' : 'Save'}
        </Button>
      </Box>
      <TextField
        fullWidth
        multiline
        minRows={2}
        size="small"
        label="Expectation — what SHOULD this answer contain? (optional)"
        placeholder="e.g. Must list the 4-3-3 formation with player roles, include FIFA 2026 defensive tricks, and cite at least two sources. No implementation action plan."
        value={grading.expectation[traceId] ?? ''}
        onChange={(e) =>
          grading.setExpectation((x) => ({
            ...x,
            [traceId]: e.target.value,
          }))
        }
        sx={{ mt: 1.5 }}
      />
    </>
  );
};

export default EvalGradingForm;
