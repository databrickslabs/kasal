/**
 * The agent's behaviour switches, and the date format when the date is injected.
 */
import React from 'react';
import {
  Accordion,
  AccordionDetails,
  AccordionSummary,
  FormControlLabel,
  Grid,
  Switch,
  TextField,
  Tooltip,
  Typography,
} from '@mui/material';
import ExpandMoreIcon from '@mui/icons-material/ExpandMore';
import type { AgentSectionProps } from './agentFormModel';

const stopPropagation = (e: React.SyntheticEvent) => {
  e.stopPropagation();
};

interface BehaviorSwitchProps {
  label: string;
  checked?: boolean;
  onToggle: () => void;
  tooltip?: string;
}

// The switch toggles on click only; every other event stops here so the
// canvas underneath the dialog never sees it.
const BehaviorSwitch: React.FC<BehaviorSwitchProps> = ({ label, checked, onToggle, tooltip }) => {
  const control = (
    <FormControlLabel
      control={
        <Switch
          checked={checked}
          onClick={(e) => {
            e.stopPropagation();
            e.preventDefault();
            onToggle();
          }}
          onChange={stopPropagation}
          onMouseDown={stopPropagation}
          onTouchStart={stopPropagation}
        />
      }
      label={label}
      onClick={stopPropagation}
    />
  );
  return (
    <Grid item xs={12} md={6}>
      {tooltip ? <Tooltip title={tooltip} arrow>{control}</Tooltip> : control}
    </Grid>
  );
};

type BooleanField = 'memory' | 'verbose' | 'allow_delegation' | 'use_system_prompt' | 'respect_context_window';

const SWITCHES: ReadonlyArray<{ field: BooleanField; label: string }> = [
  { field: 'memory', label: 'Enable Memory' },
  { field: 'verbose', label: 'Verbose Mode' },
  { field: 'allow_delegation', label: 'Allow Delegation' },
  // "Enable Cache" was here. It set agent.cache, which reaches
  // the runtime Agent and is read by NOBODY — there is no tool
  // cache in the engine, so the switch promised a saving it
  // could not make. The column and the field stay (a cache is
  // designed, not built); the control comes back when there is
  // something behind it.
  // TODO: Re-enable code execution in the future (an "Allow Code Execution"
  // switch on allow_code_execution sat here).
  { field: 'use_system_prompt', label: 'Use System Prompt' },
  { field: 'respect_context_window', label: 'Respect Context Window' },
];

const INJECT_DATE_TOOLTIP = 'When enabled, the agent will know the current date. This helps with time-sensitive tasks and prevents the agent from thinking past dates are in the future.';

const DateFormatField: React.FC<AgentSectionProps> = ({ formData, onChange }) => (
  <Grid item xs={12} md={6}>
    <TextField
      fullWidth
      label="Date Format (Optional)"
      value={formData.date_format || ''}
      onChange={(e) => onChange('date_format', e.target.value || undefined)}
      placeholder="%B %d, %Y"
      helperText="Custom date format (e.g., %B %d, %Y for 'February 05, 2026'). Leave empty for ISO format."
      size="small"
    />
  </Grid>
);

export const AgentBehaviorSettings: React.FC<AgentSectionProps> = ({ formData, onChange }) => {
  const injectDate = formData.inject_date ?? true;
  return (
    <Accordion>
      <AccordionSummary expandIcon={<ExpandMoreIcon />}>
        <Typography>Behavior Settings</Typography>
      </AccordionSummary>
      <AccordionDetails>
        <Grid container spacing={2}>
          {SWITCHES.map(({ field, label }) => (
            <BehaviorSwitch
              key={field}
              label={label}
              checked={formData[field]}
              onToggle={() => onChange(field, !formData[field])}
            />
          ))}
          <BehaviorSwitch
            label="Inject Current Date"
            checked={injectDate}
            onToggle={() => onChange('inject_date', !injectDate)}
            tooltip={INJECT_DATE_TOOLTIP}
          />
          {injectDate && <DateFormatField formData={formData} onChange={onChange} />}
        </Grid>
      </AccordionDetails>
    </Accordion>
  );
};
