import React from 'react';
import { Box, Button, TextField } from '@mui/material';

interface JudgeCriteriaFormProps {
  judgeName: string;
  setJudgeName: (value: string) => void;
  judgeCriteria: string;
  setJudgeCriteria: (value: string) => void;
  savingJudge: boolean;
  onCreate: () => Promise<void>;
}

/** Inline form that adds a crew-scoped judge from a name and plain-language criteria. */
const JudgeCriteriaForm: React.FC<JudgeCriteriaFormProps> = ({
  judgeName,
  setJudgeName,
  judgeCriteria,
  setJudgeCriteria,
  savingJudge,
  onCreate,
}) => (
  <Box sx={{ mt: 1.5 }}>
    <Box sx={{ display: 'flex', gap: 2, flexWrap: 'wrap', mb: 1 }}>
      <TextField
        size="small"
        label="Criteria name"
        value={judgeName}
        onChange={(e) => setJudgeName(e.target.value)}
        sx={{ width: 200 }}
      />

    </Box>
    <TextField
      fullWidth
      multiline
      minRows={2}
      size="small"
      label="Evaluation criteria (plain language)"
      placeholder="e.g. Score 0-10: the answer must cite at least three named sources and include a structured summary table."
      value={judgeCriteria}
      onChange={(e) => setJudgeCriteria(e.target.value)}
    />
    <Box sx={{ mt: 1, textAlign: 'right' }}>
      <Button
        size="small"
        variant="contained"
        disabled={savingJudge || !judgeName.trim() || !judgeCriteria.trim()}
        onClick={onCreate}
      >
        {savingJudge ? 'Creating…' : 'Add criteria'}
      </Button>
    </Box>
  </Box>
);

export default JudgeCriteriaForm;
