/**
 * Power BI DAX Executor Configuration Selector Component
 *
 * Provides configuration UI for the Power BI DAX Executor Tool.
 * Takes a pre-written DAX EVALUATE statement and executes it — no LLM involved.
 */

import React from 'react';
import { Box, Typography, TextField, Divider, Alert } from '@mui/material';
import type { PowerBIAuthMethod } from './powerbi/powerbiConfigModel';
import {
  SERVICE_ACCOUNT_FIELDS,
  servicePrincipalFields,
  type PowerBIModeRules,
  type PowerBITextFieldSpec
} from './powerbi/powerbiConfigModel';
import { usePowerBIToolConfig, type PowerBIToolConfig } from './powerbi/usePowerBIToolConfig';
import {
  PowerBIAuthMethodToggle,
  PowerBIFieldStack,
  PowerBIModeToggle,
  PowerBISectionDivider,
  PowerBISelectOption,
  PowerBITextFields,
  type PowerBIFieldsProps
} from './powerbi/PowerBIConfigControls';
import { PowerBIUserOAuthFields } from './powerbi/PowerBIAuthFields';
import { PowerBIDynamicModeAlert, PowerBIRequiredInputs } from './powerbi/PowerBIDynamicModeInfo';

export type { PowerBIAuthMethod } from './powerbi/powerbiConfigModel';

export interface PowerBIDaxExecutorConfig {
  mode?: 'static' | 'dynamic';
  workspace_id?: string;
  dataset_id?: string;
  dax_query?: string;
  auth_method?: PowerBIAuthMethod;
  tenant_id?: string;
  client_id?: string;
  client_secret?: string;
  username?: string;
  password?: string;
  oauth_client_id?: string;
  access_token?: string;
  output_format?: string;
  max_rows?: string;
  [key: string]: string | boolean | undefined;
}

interface PowerBIDaxExecutorConfigSelectorProps {
  value: PowerBIDaxExecutorConfig;
  onChange: (config: PowerBIDaxExecutorConfig) => void;
  disabled?: boolean;
}

// Dynamic mode reads the model, query and auth from execution inputs; output
// options stay static. Switching back to static keeps the values as they are.
const MODE_RULES: PowerBIModeRules = {
  placeholders: [
    'workspace_id', 'dataset_id', 'dax_query',
    'tenant_id', 'client_id', 'client_secret', 'access_token',
  ],
  dynamicDefaults: (value) => ({
    output_format: value.output_format || 'markdown',
    max_rows: value.max_rows || '1000',
  }),
};

const MODEL_FIELDS: readonly PowerBITextFieldSpec[] = [
  {
    field: 'workspace_id',
    label: 'Workspace ID',
    helperText: 'Power BI workspace ID containing the semantic model',
    required: true,
  },
  {
    field: 'dataset_id',
    label: 'Dataset ID (Semantic Model ID)',
    helperText: 'Semantic model/dataset ID to execute the DAX query against',
    required: true,
  },
];
const SERVICE_PRINCIPAL_FIELDS = servicePrincipalFields('Application/Client ID (must be workspace member)');
const EXECUTE_QUERIES_TRY_IT_URL =
  'https://learn.microsoft.com/en-us/rest/api/power-bi/datasets/execute-queries?tryIt=true';
const OUTPUT_FORMATS: ReadonlyArray<[string, string]> = [
  ['markdown', 'Markdown'],
  ['json', 'JSON'],
  ['table', 'Table'],
];

const DaxDynamicInfo: React.FC = () => (
  <PowerBIDynamicModeAlert oauthLabel="User OAuth (recommended)" servicePrincipalLabel="Service Principal">
    <PowerBIRequiredInputs required={['workspace_id', 'dataset_id', 'dax_query']} />
  </PowerBIDynamicModeAlert>
);

const DaxAuthSection: React.FC<PowerBIFieldsProps & { config: PowerBIToolConfig }> = ({ config, ...fields }) => (
  <>
    <PowerBISectionDivider label="Authentication" />

    {/* Auth Method Toggle */}
    <PowerBIAuthMethodToggle
      authMethod={config.authMethod}
      onChange={config.handleAuthMethodChange}
      disabled={fields.disabled}
    />

    {config.authMethod === 'service_principal' && (
      <PowerBIFieldStack>
        <Alert severity="info" variant="outlined" sx={{ py: 0.5 }}>
          <Typography variant="caption">
            The Service Principal must be a <strong>member of the workspace</strong> with at least read permissions.
          </Typography>
        </Alert>
        <PowerBITextFields specs={SERVICE_PRINCIPAL_FIELDS} {...fields} />
      </PowerBIFieldStack>
    )}

    {config.authMethod === 'service_account' && (
      <PowerBIFieldStack>
        <Alert severity="warning" variant="outlined" sx={{ py: 0.5 }}>
          <Typography variant="caption">
            Use service account when Service Principal lacks permissions.
            Requires an Azure AD app with delegated permissions.
          </Typography>
        </Alert>
        <PowerBITextFields specs={SERVICE_ACCOUNT_FIELDS} {...fields} />
      </PowerBIFieldStack>
    )}

    {config.authMethod === 'user_oauth' && (
      <PowerBIUserOAuthFields oauth={config.oauth} tryItUrl={EXECUTE_QUERIES_TRY_IT_URL} {...fields} />
    )}
  </>
);

const DaxOutputOptions: React.FC<PowerBIFieldsProps> = ({ value, onFieldChange, disabled }) => (
  <>
    <PowerBISectionDivider label="Output Options" />

    <Box sx={{ display: 'flex', flexDirection: 'row', gap: 2 }}>
      <PowerBISelectOption
        label="Output Format"
        value={String(value.output_format || 'markdown')}
        options={OUTPUT_FORMATS}
        onChange={(format) => onFieldChange('output_format', format)}
        disabled={disabled}
        fullWidth={false}
        sx={{ flex: 1 }}
      />

      <TextField
        label="Max Rows"
        value={value.max_rows || '1000'}
        onChange={(e) => onFieldChange('max_rows', e.target.value)}
        disabled={disabled}
        type="number"
        helperText="Maximum rows to return"
        size="small"
        sx={{ flex: 1 }}
        inputProps={{ min: 1, max: 100000 }}
      />
    </Box>
  </>
);

const DaxStaticForm: React.FC<PowerBIFieldsProps & { config: PowerBIToolConfig }> = ({ config, ...fields }) => (
  <>
    {/* DAX Query — prominent, top of form */}
    <Typography variant="subtitle2" color="primary" sx={{ fontWeight: 600 }}>
      DAX Query
    </Typography>
    <TextField
      label="DAX EVALUATE Statement"
      value={fields.value.dax_query || ''}
      onChange={(e) => fields.onFieldChange('dax_query', e.target.value)}
      disabled={fields.disabled}
      required
      fullWidth
      multiline
      minRows={5}
      helperText="The DAX EVALUATE statement to execute (e.g., EVALUATE SUMMARIZECOLUMNS(...))"
      size="small"
      inputProps={{ style: { fontFamily: 'monospace', fontSize: '0.8rem' } }}
    />

    <PowerBISectionDivider label="Power BI Semantic Model" />

    {/* Power BI Model Identification */}
    <PowerBIFieldStack>
      <PowerBITextFields specs={MODEL_FIELDS} {...fields} />
    </PowerBIFieldStack>

    <DaxAuthSection config={config} {...fields} />

    <DaxOutputOptions {...fields} />
  </>
);

const DaxToolInfo: React.FC = () => (
  <Alert severity="info" variant="outlined" sx={{ mt: 1 }}>
    <Typography variant="body2" sx={{ fontWeight: 600, mb: 0.5 }}>
      What this tool does:
    </Typography>
    <Typography variant="caption">
      Executes a pre-written DAX EVALUATE statement directly against a Power BI semantic model.
      No LLM is used — provide a working DAX query and this tool runs it and returns the results.
    </Typography>
    <Box component="ul" sx={{ pl: 2, mt: 0.5, mb: 0, fontSize: '0.75rem' }}>
      <li>Runs any valid DAX EVALUATE statement</li>
      <li>Returns results as markdown table or JSON</li>
      <li>Supports Service Principal, Service Account, and User OAuth authentication</li>
      <li>Caps results at max_rows to prevent large payloads</li>
    </Box>
  </Alert>
);

export const PowerBIDaxExecutorConfigSelector: React.FC<PowerBIDaxExecutorConfigSelectorProps> = ({
  value = {},
  onChange,
  disabled = false
}) => {
  const config = usePowerBIToolConfig(value, onChange, MODE_RULES);
  const fields = { value, onFieldChange: config.handleFieldChange, disabled };

  return (
    <Box sx={{ display: 'flex', flexDirection: 'column', gap: 2 }}>
      <PowerBIModeToggle mode={config.mode} onChange={config.handleModeChange} disabled={disabled} />

      <Divider sx={{ my: 1 }} />

      {config.mode === 'dynamic' && <DaxDynamicInfo />}

      {/* Static Mode: Configuration Forms */}
      {config.mode === 'static' && <DaxStaticForm config={config} {...fields} />}

      {/* Info about what the tool does */}
      <DaxToolInfo />
    </Box>
  );
};
