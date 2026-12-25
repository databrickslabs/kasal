/**
 * How the agent runs: its LLM and its execution limits.
 */
import React from 'react';
import {
  Accordion,
  AccordionDetails,
  AccordionSummary,
  Box,
  CircularProgress,
  FormControl,
  Grid,
  InputLabel,
  MenuItem,
  Select,
  TextField,
  Typography,
} from '@mui/material';
import ExpandMoreIcon from '@mui/icons-material/ExpandMore';
import { formatModelLabel } from '../../../../../utils/modelDisplay';
import type { Models } from '../../../../../types/config/models';
import AgentModelSettings from '../AgentModelSettings';
import type { AgentFormData, AgentSectionProps } from './agentFormModel';

// The Select reads each option's value, so these stay MenuItems, not a wrapper.
const modelOptions = (loadingModels: boolean, models: Models, llm: string) => {
  if (loadingModels) {
    return (
      <MenuItem key="loading-models" value="" disabled>
        <Box sx={{ display: 'flex', alignItems: 'center' }}>
          <CircularProgress size={20} sx={{ mr: 1 }} />
          Loading models...
        </Box>
      </MenuItem>
    );
  }
  if (Object.keys(models).length === 0) {
    // Fallback option when no models are available
    return (
      <MenuItem key="no-models" value={llm}>
        {llm || 'Default Model'} (No models available)
      </MenuItem>
    );
  }
  return Object.entries(models).map(([key, model]) => (
    <MenuItem key={`llm-model-${key}`} value={key}>
      {formatModelLabel(model.name)}
      {model.provider && (
        <Typography variant="caption" sx={{ ml: 1, color: 'text.secondary' }}>
          ({model.provider})
        </Typography>
      )}
    </MenuItem>
  ));
};

interface AgentLlmSectionProps extends AgentSectionProps {
  models: Models;
  loadingModels: boolean;
  onPatch: (patch: Partial<AgentFormData>) => void;
}

/**
 * The catalogue row for the model this agent is set to use.
 *
 * Every model-specific control below is gated on it, because what an endpoint
 * accepts varies per model and does not follow families — claude-sonnet-4-5
 * takes `temperature` while claude-opus-5 rejects it, and the two Anthropic
 * thinking shapes (token budget vs effort level) are mutually exclusive.
 * Offering the wrong control means a 400 at run time, so the capability fields
 * (`refused_params`, `thinking_mode`, `allowed_efforts`) are derived
 * server-side from the same registry that builds the request.
 */
export const AgentLlmSection: React.FC<AgentLlmSectionProps> = ({ formData, onChange, models, loadingModels, onPatch }) => {
  const selectedModel = formData.llm ? models[formData.llm] : undefined;
  // Whether the selected model accepts a sampling parameter. Defaults to true so
  // a model that declares nothing behaves exactly as it did before this existed.
  const acceptsTemperature = !(selectedModel?.refused_params ?? []).includes('temperature');

  return (
    <Accordion>
      <AccordionSummary expandIcon={<ExpandMoreIcon />}>
        <Typography>LLM Configuration</Typography>
      </AccordionSummary>
      <AccordionDetails>
        <Grid container spacing={2}>
          <Grid item xs={12}>
            <FormControl fullWidth>
              <InputLabel>LLM Model</InputLabel>
              <Select
                value={loadingModels ? '' : formData.llm}
                onChange={(e) => onChange('llm', e.target.value)}
                label="LLM Model"
                disabled={loadingModels}
              >
                {modelOptions(loadingModels, models, formData.llm)}
              </Select>
            </FormControl>
          </Grid>
          <AgentModelSettings
            agent={formData} model={selectedModel}
            acceptsTemperature={acceptsTemperature}
            onPatch={onPatch}
          />
        </Grid>
      </AccordionDetails>
    </Accordion>
  );
};

const parseOr = <T,>(value: string, fallback: T): number | T => (value ? parseInt(value) : fallback);

export const AgentExecutionSettings: React.FC<AgentSectionProps> = ({ formData, onChange }) => (
  <Accordion>
    <AccordionSummary expandIcon={<ExpandMoreIcon />}>
      <Typography>Execution Settings</Typography>
    </AccordionSummary>
    <AccordionDetails>
      <Grid container spacing={2}>
        <Grid item xs={12} md={4}>
          <TextField
            fullWidth
            type="number"
            label="Max Iterations"
            value={formData.max_iter}
            onChange={(e) => onChange('max_iter', parseInt(e.target.value))}
          />
        </Grid>
        <Grid item xs={12} md={4}>
          <TextField
            fullWidth
            type="number"
            label="Max RPM"
            value={formData.max_rpm ?? 10}
            onChange={(e) => onChange('max_rpm', parseOr(e.target.value, 10))}
            helperText="Maximum requests per minute (default: 10)"
          />
        </Grid>
        <Grid item xs={12} md={4}>
          <TextField
            fullWidth
            type="number"
            label="Max Execution Time (s)"
            value={formData.max_execution_time || ''}
            onChange={(e) => onChange('max_execution_time', parseOr(e.target.value, undefined))}
          />
        </Grid>
        <Grid item xs={12} md={4}>
          <TextField
            fullWidth
            type="number"
            label="Max Retry Limit"
            value={formData.max_retry_limit}
            onChange={(e) => onChange('max_retry_limit', parseInt(e.target.value))}
          />
        </Grid>
      </Grid>
    </AccordionDetails>
  </Accordion>
);
