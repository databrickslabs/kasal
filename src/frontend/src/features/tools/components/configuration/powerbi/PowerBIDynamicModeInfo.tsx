/**
 * The dynamic-mode explainer shared by the Power BI tool selectors: which
 * execution inputs the tool resolves at runtime and how it authenticates.
 */

import React from 'react';
import { Box, Typography, Alert, Chip } from '@mui/material';

const INPUT_PANEL_SX = { mt: 1.5, p: 1, bgcolor: 'rgba(0,0,0,0.04)', borderRadius: 1 } as const;

/** "Required inputs" panel: required chips, optional extra rows, then optional chips. */
export const PowerBIRequiredInputs: React.FC<{
  required: readonly string[];
  optional?: readonly string[];
  children?: React.ReactNode;
}> = ({ required, optional, children }) => (
  <Box sx={INPUT_PANEL_SX}>
    <Typography variant="caption" sx={{ fontWeight: 600 }}>
      Required inputs:
    </Typography>
    <Box sx={{ display: 'flex', flexWrap: 'wrap', gap: 0.5, mt: 0.5 }}>
      {required.map((name) => (
        <Chip key={name} label={name} size="small" color="primary" variant="outlined" />
      ))}
    </Box>
    {children}
    {optional && (
      <Typography variant="caption" color="text.secondary" sx={{ mt: 0.5, display: 'block' }}>
        Optional: {optional.map((name) => (
          <Chip key={name} label={name} size="small" variant="outlined" sx={{ ml: 0.5 }} />
        ))}
      </Typography>
    )}
  </Box>
);

interface PowerBIDynamicModeAlertProps {
  /** The tool's `PowerBIRequiredInputs` panel. */
  children: React.ReactNode;
  oauthLabel: string;
  servicePrincipalLabel: string;
  /** A sample execution-inputs JSON, shown under the panels. */
  example?: string;
}

/** The info alert shown in place of the form while the selector is in dynamic mode. */
export const PowerBIDynamicModeAlert: React.FC<PowerBIDynamicModeAlertProps> = ({
  children,
  oauthLabel,
  servicePrincipalLabel,
  example
}) => (
  <Alert severity="info" sx={{ mb: 1 }}>
    <Typography variant="body2" sx={{ fontWeight: 600, mb: 1 }}>
      Dynamic Parameters Mode
    </Typography>
    <Typography variant="caption" component="div">
      Parameters will be resolved from execution inputs at runtime.
      Use this when calling from external apps (e.g., Databricks Apps).
    </Typography>

    {children}

    <Box sx={INPUT_PANEL_SX}>
      <Typography variant="caption" sx={{ fontWeight: 600 }}>
        Authentication (choose one):
      </Typography>
      <Box sx={{ mt: 0.5 }}>
        <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, mb: 0.5 }}>
          <Chip label="access_token" size="small" color="success" />
          <Typography variant="caption">{oauthLabel}</Typography>
        </Box>
        <Typography variant="caption" color="text.secondary" sx={{ pl: 1, display: 'block', mb: 0.5 }}>
          <em>or</em>
        </Typography>
        <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
          <Chip label="tenant_id" size="small" variant="outlined" />
          <Chip label="client_id" size="small" variant="outlined" />
          <Chip label="client_secret" size="small" variant="outlined" />
          <Typography variant="caption">{servicePrincipalLabel}</Typography>
        </Box>
      </Box>
    </Box>

    {example && (
      <Typography variant="caption" color="text.secondary" sx={{ mt: 1, display: 'block' }}>
        <strong>Example with OAuth:</strong>{' '}
        <code style={{ fontSize: '0.7rem' }}>{example}</code>
      </Typography>
    )}
  </Alert>
);
