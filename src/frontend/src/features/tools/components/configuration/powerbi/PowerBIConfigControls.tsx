/**
 * Form controls shared by the Power BI tool selectors: the mode and
 * auth-method toggles, labelled dividers, spec-driven text fields and the
 * output-option inputs.
 */

import React from 'react';
import {
  Box,
  Typography,
  TextField,
  FormControlLabel,
  Checkbox,
  Divider,
  ToggleButtonGroup,
  ToggleButton,
  Accordion,
  AccordionSummary,
  AccordionDetails,
  FormControl,
  InputLabel,
  Select,
  MenuItem,
  type SxProps,
  type Theme
} from '@mui/material';
import ExpandMoreIcon from '@mui/icons-material/ExpandMore';
import LoginIcon from '@mui/icons-material/Login';
import SecurityIcon from '@mui/icons-material/Security';
import PersonIcon from '@mui/icons-material/Person';
import type {
  PowerBIAuthMethod,
  PowerBIConfigMode,
  PowerBIConfigValue,
  PowerBITextFieldSpec
} from './powerbiConfigModel';
import type { PowerBIFieldChange, PowerBIToggleChange } from './usePowerBIToolConfig';

const MODE_OPTIONS: ReadonlyArray<[PowerBIConfigMode, string, string]> = [
  ['static', 'Static', 'Configure all parameters in UI'],
  ['dynamic', 'Dynamic', 'Parameters from execution inputs'],
];

const AUTH_OPTIONS: ReadonlyArray<[PowerBIAuthMethod, React.ElementType, string]> = [
  ['service_principal', SecurityIcon, 'Service Principal'],
  ['service_account', PersonIcon, 'Service Account'],
  ['user_oauth', LoginIcon, 'User OAuth'],
];

export const PowerBIModeToggle: React.FC<{
  mode: PowerBIConfigMode;
  onChange: PowerBIToggleChange<PowerBIConfigMode>;
  disabled: boolean;
}> = ({ mode, onChange, disabled }) => (
  <Box sx={{ display: 'flex', flexDirection: 'column', gap: 1 }}>
    <Typography variant="subtitle2" sx={{ fontWeight: 600 }}>
      Configuration Mode
    </Typography>
    <ToggleButtonGroup value={mode} exclusive onChange={onChange} disabled={disabled} fullWidth size="small">
      {MODE_OPTIONS.map(([optionValue, title, caption]) => (
        <ToggleButton key={optionValue} value={optionValue}>
          <Box sx={{ textAlign: 'center', py: 0.5 }}>
            <Typography variant="body2" sx={{ fontWeight: 600 }}>
              {title}
            </Typography>
            <Typography variant="caption" color="text.secondary">
              {caption}
            </Typography>
          </Box>
        </ToggleButton>
      ))}
    </ToggleButtonGroup>
  </Box>
);

export const PowerBIAuthMethodToggle: React.FC<{
  authMethod: PowerBIAuthMethod;
  onChange: PowerBIToggleChange<PowerBIAuthMethod>;
  disabled: boolean;
}> = ({ authMethod, onChange, disabled }) => (
  <ToggleButtonGroup value={authMethod} exclusive onChange={onChange} disabled={disabled} fullWidth size="small">
    {AUTH_OPTIONS.map(([optionValue, Icon, title]) => (
      <ToggleButton key={optionValue} value={optionValue}>
        <Box sx={{ display: 'flex', flexDirection: 'column', alignItems: 'center', py: 0.5 }}>
          <Icon sx={{ fontSize: 18, mb: 0.5 }} />
          <Typography variant="body2" sx={{ fontWeight: 600 }}>
            {title}
          </Typography>
        </Box>
      </ToggleButton>
    ))}
  </ToggleButtonGroup>
);

/** A `my: 1` divider carrying a caption, used between form sections. */
export const PowerBISectionDivider: React.FC<{ label: string }> = ({ label }) => (
  <Divider sx={{ my: 1 }}>
    <Typography variant="caption" color="text.secondary">
      {label}
    </Typography>
  </Divider>
);

/** A column of form inputs with the selectors' standard spacing. */
export const PowerBIFieldStack: React.FC<{ children: React.ReactNode }> = ({ children }) => (
  <Box sx={{ display: 'flex', flexDirection: 'column', gap: 2 }}>{children}</Box>
);

export interface PowerBIFieldsProps {
  value: PowerBIConfigValue;
  onFieldChange: PowerBIFieldChange;
  disabled: boolean;
}

/** One small full-width TextField per spec. */
export const PowerBITextFields: React.FC<PowerBIFieldsProps & { specs: readonly PowerBITextFieldSpec[] }> = ({
  specs,
  value,
  onFieldChange,
  disabled
}) => (
  <>
    {specs.map((spec) => (
      <TextField
        key={spec.field}
        label={spec.label}
        value={value[spec.field] || spec.fallback || ''}
        onChange={(e) => onFieldChange(spec.field, e.target.value)}
        disabled={disabled}
        required={spec.required}
        type={spec.password ? 'password' : undefined}
        fullWidth
        helperText={spec.helperText}
        size="small"
      />
    ))}
  </>
);

/** A small checkbox with a body2 label. */
export const PowerBICheckboxOption: React.FC<{
  checked: boolean;
  onChange: (checked: boolean) => void;
  disabled: boolean;
  label: string;
}> = ({ checked, onChange, disabled, label }) => (
  <FormControlLabel
    control={
      <Checkbox
        checked={checked}
        onChange={(e) => onChange(e.target.checked)}
        disabled={disabled}
        size="small"
      />
    }
    label={<Typography variant="body2">{label}</Typography>}
  />
);

/** A small labelled Select over `[value, label]` options. */
export const PowerBISelectOption: React.FC<{
  label: string;
  value: string;
  options: ReadonlyArray<[string, string]>;
  onChange: (value: string) => void;
  disabled: boolean;
  fullWidth?: boolean;
  sx?: SxProps<Theme>;
}> = ({ label, value, options, onChange, disabled, fullWidth = true, sx }) => (
  <FormControl fullWidth={fullWidth} size="small" sx={sx}>
    <InputLabel>{label}</InputLabel>
    <Select value={value} label={label} onChange={(e) => onChange(e.target.value)} disabled={disabled}>
      {options.map(([optionValue, optionLabel]) => (
        <MenuItem key={optionValue} value={optionValue}>
          {optionLabel}
        </MenuItem>
      ))}
    </Select>
  </FormControl>
);

/** The collapsible "Output Options" panel shown in both modes. */
export const PowerBIOutputAccordion: React.FC<{
  gap: number;
  defaultExpanded?: boolean;
  children: React.ReactNode;
}> = ({ gap, defaultExpanded, children }) => (
  <Accordion sx={{ mt: 1 }} defaultExpanded={defaultExpanded}>
    <AccordionSummary expandIcon={<ExpandMoreIcon />}>
      <Typography variant="subtitle2">Output Options</Typography>
    </AccordionSummary>
    <AccordionDetails>
      <Box sx={{ display: 'flex', flexDirection: 'column', gap }}>{children}</Box>
    </AccordionDetails>
  </Accordion>
);

/** A bold caption over a compact bullet list, used in the "what this tool does" notes. */
export const PowerBIInfoList: React.FC<{
  title: string;
  items: readonly string[];
  mb: number;
  sx?: SxProps<Theme>;
}> = ({ title, items, mb, sx }) => (
  <Box sx={sx}>
    <Typography variant="caption" sx={{ fontWeight: 600 }}>
      {title}
    </Typography>
    <Box component="ul" sx={{ pl: 2, mt: 0.5, mb, fontSize: '0.75rem' }}>
      {items.map((item) => (
        <li key={item}>{item}</li>
      ))}
    </Box>
  </Box>
);
