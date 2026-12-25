import React from 'react';
import {
  Box,
  FormControl,
  FormHelperText,
  MenuItem,
  Select,
  TextField,
  Typography,
} from '@mui/material';
import { ELLIPSIS_SELECT_SX } from './constants';
import SectionHeader from './SectionHeader';

export interface RunConfigValues {
  model: string;
  setModel: (value: string) => void;
  runJudgeModel: string;
  setRunJudgeModel: (value: string) => void;
  budget: number;
  setBudget: (value: number) => void;
  guidance: string;
  setGuidance: (value: string) => void;
}

interface RunConfigFieldsProps {
  embedded: boolean;
  optimizerLabelId: string;
  judgeLabelId: string;
  models: string[];
  config: RunConfigValues;
}

const RunConfigFields: React.FC<RunConfigFieldsProps> = ({
  embedded,
  optimizerLabelId,
  judgeLabelId,
  models,
  config,
}) => {
  const { model, setModel, runJudgeModel, setRunJudgeModel, budget, setBudget, guidance, setGuidance } = config;
  return (
    <>
      <Box sx={{ display: 'grid', gridTemplateColumns: embedded ? '1fr' : { xs: '1fr', sm: '1fr 1fr' }, gap: 2.5 }}>
        <FormControl fullWidth size="small">
          <Typography id={optimizerLabelId} variant="body2" sx={{ mb: 1, fontWeight: 600 }}>Optimizer model</Typography>
          <Select value={model} displayEmpty labelId={optimizerLabelId} onChange={event => setModel(event.target.value)} sx={ELLIPSIS_SELECT_SX}>
            <MenuItem value="">Use crew’s model</MenuItem>
            {models.map(key => <MenuItem key={key} value={key}>{key}</MenuItem>)}
          </Select>
          <FormHelperText sx={{ mx: 0 }}>Writes improved prompts. Agents keep their execution models.</FormHelperText>
        </FormControl>

        <TextField size="small" type="number" label="Max crew executions" value={budget}
          onChange={event => setBudget(Math.max(4, Math.min(40, Number(event.target.value) || 10)))}
          inputProps={{ min: 4, max: 40 }} InputLabelProps={{ shrink: true }}
          helperText="A hard limit of 4–40 real crew executions, including the baseline." />
      </Box>
      <SectionHeader title="Evaluation" hint="The built-in quality check is included. Add criteria only when you need more specific scoring." />
      <Box sx={{ display: 'grid', gridTemplateColumns: embedded ? '1fr' : { xs: '1fr', sm: '1fr 1fr' }, gap: 2.5, alignItems: 'start' }}>
        <FormControl fullWidth size="small">
          <Typography id={judgeLabelId} variant="body2" sx={{ mb: 1, fontWeight: 600 }}>Judge model</Typography>
          <Select value={runJudgeModel} displayEmpty labelId={judgeLabelId} onChange={event => setRunJudgeModel(event.target.value)} sx={ELLIPSIS_SELECT_SX}>
            <MenuItem value="">Use configured judge</MenuItem>
            {models.map(key => <MenuItem key={key} value={key}>{key}</MenuItem>)}
          </Select>
          <FormHelperText sx={{ mx: 0 }}>Evaluates the quality of each deliverable.</FormHelperText>
        </FormControl>
        <TextField size="small" label="Judging guidance (optional)" placeholder="What should a good deliverable include?"
          value={guidance} onChange={event => setGuidance(event.target.value)} multiline minRows={2} InputLabelProps={{ shrink: true }} />
      </Box>
    </>
  );
};

export default RunConfigFields;
