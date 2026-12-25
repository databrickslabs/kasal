import React from 'react';
import { Box, FormControl, FormLabel, MenuItem, Select, Typography } from '@mui/material';
import type { FlowLogicType } from './edgeConfigTypes';

interface LogicOption {
  value: FlowLogicType;
  title: string;
  hint: string;
}

const LOGIC_OPTIONS: LogicOption[] = [
  { value: 'NONE', title: 'None (Default)', hint: '— Sequential' },
  { value: 'AND', title: 'AND Logic', hint: '— Wait for all' },
  { value: 'OR', title: 'OR Logic', hint: '— Execute when any completes' },
  { value: 'ROUTER', title: 'Router', hint: '— Conditional routing' },
];

const SELECTED_LABELS: Record<FlowLogicType, string> = {
  NONE: 'None (Default) — Sequential',
  AND: 'AND Logic — Wait for all',
  OR: 'OR Logic — Execute when any completes',
  ROUTER: 'Router — Conditional routing',
};

interface UnavailableNote {
  text: string;
  color: 'error' | 'text.secondary';
}

// Sequential needs a single source; AND and OR need several joining here.
const unavailableNote = (value: FlowLogicType, isJoin: boolean): UnavailableNote | null => {
  if (value === 'NONE') {
    return isJoin ? { text: 'Not available when several connections join here', color: 'error' } : null;
  }
  if (value === 'AND' || value === 'OR') {
    return isJoin ? null : { text: 'Requires several connections joining here', color: 'text.secondary' };
  }
  return null;
};

// MUI Select reads `value` off its direct children, so options stay MenuItems.
const renderOption = (option: LogicOption, isJoin: boolean) => {
  const note = unavailableNote(option.value, isJoin);
  return (
    <MenuItem key={option.value} value={option.value} disabled={note !== null}>
      <Box>
        <Typography variant="body2" sx={{ fontSize: '0.85rem', fontWeight: 500 }}>
          {option.title} <Typography component="span" variant="caption" color="text.secondary">{option.hint}</Typography>
        </Typography>
        {note && (
          <Typography variant="caption" color={note.color} sx={{ fontSize: '0.7rem', display: 'block' }}>
            {note.text}
          </Typography>
        )}
      </Box>
    </MenuItem>
  );
};

interface LogicTypeSelectProps {
  value: FlowLogicType;
  isJoin: boolean;
  onChange: (value: FlowLogicType) => void;
}

/** Picks how the connection fires: sequential, AND/OR join, or router. */
const LogicTypeSelect: React.FC<LogicTypeSelectProps> = ({ value, isJoin, onChange }) => (
  <FormControl fullWidth size="small">
    <FormLabel component="legend" sx={{ fontSize: '0.875rem', fontWeight: 600, mb: 0.5 }}>
      Flow Logic Type
    </FormLabel>
    <Select
      value={value}
      onChange={(e) => onChange(e.target.value as FlowLogicType)}
      sx={{ fontSize: '0.85rem' }}
      renderValue={(selected) => (
        <Typography variant="body2" sx={{ fontSize: '0.85rem', fontWeight: 500 }}>
          {SELECTED_LABELS[selected as FlowLogicType]}
        </Typography>
      )}
    >
      {LOGIC_OPTIONS.map(option => renderOption(option, isJoin))}
    </Select>
  </FormControl>
);

export default LogicTypeSelect;
