/**
 * Power BI Field Parameters & Calculation Groups Configuration Selector Component
 *
 * Provides configuration UI for the Power BI Field Parameters & Calculation Groups Tool.
 * Extracts Field Parameters (NAMEOF patterns) and Calculation Groups (SELECTEDMEASURE patterns)
 * from Power BI/Fabric semantic models using the Fabric API getDefinition endpoint (TMDL format).
 */

import React from 'react';
import { Box, Typography, Divider, Alert } from '@mui/material';
import type { PowerBIAuthMethod } from './powerbi/powerbiConfigModel';
import { semanticModelFields, unityCatalogTargetFields, type PowerBIModeRules } from './powerbi/powerbiConfigModel';
import { usePowerBIToolConfig, type PowerBIToolConfig } from './powerbi/usePowerBIToolConfig';
import {
  PowerBICheckboxOption,
  PowerBIFieldStack,
  PowerBIInfoList,
  PowerBIModeToggle,
  PowerBIOutputAccordion,
  PowerBISectionDivider,
  PowerBISelectOption,
  PowerBITextFields,
  type PowerBIFieldsProps
} from './powerbi/PowerBIConfigControls';
import { PowerBIDefinitionAuthSection } from './powerbi/PowerBIAuthFields';
import { PowerBIDynamicModeAlert, PowerBIRequiredInputs } from './powerbi/PowerBIDynamicModeInfo';

// Authentication method type
export type { PowerBIAuthMethod } from './powerbi/powerbiConfigModel';

// Output format type
export type OutputFormat = 'markdown' | 'json' | 'sql';

export interface PowerBIFieldParametersConfig {
  // Configuration mode
  mode?: 'static' | 'dynamic';
  // Power BI / Fabric Configuration
  workspace_id?: string;
  dataset_id?: string;
  // Authentication method
  auth_method?: PowerBIAuthMethod;
  // Service Principal authentication (must have SemanticModel.ReadWrite.All permission)
  tenant_id?: string;
  client_id?: string;
  client_secret?: string;
  // Service Account authentication (username + password)
  username?: string;
  password?: string;
  // User OAuth authentication
  oauth_client_id?: string; // Azure AD app client ID for OAuth
  access_token?: string;
  // Unity Catalog Target
  target_catalog?: string;
  target_schema?: string;
  // Output Options
  output_format?: OutputFormat;
  skip_system_tables?: boolean;
  include_hidden?: boolean;
  // Index signature for compatibility
  [key: string]: string | boolean | undefined;
}

interface PowerBIFieldParametersConfigSelectorProps {
  value: PowerBIFieldParametersConfig;
  onChange: (config: PowerBIFieldParametersConfig) => void;
  disabled?: boolean;
}

// Dynamic mode reads the model, auth and Unity Catalog target from execution
// inputs; output options stay static. Static mode clears leftover placeholders.
const MODE_RULES: PowerBIModeRules = {
  placeholders: [
    'workspace_id', 'dataset_id',
    'tenant_id', 'client_id', 'client_secret', 'access_token',
    'target_catalog', 'target_schema',
  ],
  dynamicDefaults: (value) => ({
    output_format: value.output_format || 'markdown',
    skip_system_tables: value.skip_system_tables !== false,
    include_hidden: value.include_hidden || false,
  }),
  staticResets: {
    workspace_id: '', dataset_id: '',
    tenant_id: '', client_id: '', client_secret: '', access_token: '',
    target_catalog: 'main', target_schema: 'default',
  },
};

const MODEL_FIELDS = semanticModelFields(
  'Semantic model/dataset ID to extract field parameters and calculation groups from'
);
const TARGET_FIELDS = unityCatalogTargetFields('metadata tables');
const TMDL_TRY_IT_URL =
  'https://learn.microsoft.com/en-us/rest/api/fabric/semanticmodel/items/get-semantic-model-definition?tryIt=true';
const OUTPUT_FORMATS: ReadonlyArray<[string, string]> = [
  ['markdown', 'Markdown (Human-readable report)'],
  ['json', 'JSON (Structured data)'],
  ['sql', 'SQL (Unity Catalog DDL statements)'],
];

const FieldParametersDynamicInfo: React.FC = () => (
  <PowerBIDynamicModeAlert
    oauthLabel="← User OAuth (recommended for user context)"
    servicePrincipalLabel="← Service Principal"
    example={`{ "workspace_id": "...", "dataset_id": "...", "access_token": "eyJ..." }`}
  >
    <PowerBIRequiredInputs
      required={['workspace_id', 'dataset_id']}
      optional={['target_catalog', 'target_schema', 'output_format']}
    />
  </PowerBIDynamicModeAlert>
);

const FieldParametersStaticForm: React.FC<PowerBIFieldsProps & { config: PowerBIToolConfig }> = ({
  config,
  ...fields
}) => (
  <>
    {/* Power BI / Fabric Configuration */}
    <Typography variant="subtitle2" color="primary" sx={{ fontWeight: 600 }}>
      Power BI / Fabric Configuration
    </Typography>
    <PowerBIFieldStack>
      <PowerBITextFields specs={MODEL_FIELDS} {...fields} />
    </PowerBIFieldStack>

    <PowerBIDefinitionAuthSection
      config={config}
      permission="SemanticModel.ReadWrite.All"
      definitionKind="TMDL"
      tryItUrl={TMDL_TRY_IT_URL}
      {...fields}
    />

    <PowerBISectionDivider label="Unity Catalog Target" />

    <PowerBIFieldStack>
      <PowerBITextFields specs={TARGET_FIELDS} {...fields} />
    </PowerBIFieldStack>
  </>
);

const FieldParametersOutputOptions: React.FC<PowerBIFieldsProps> = ({ value, onFieldChange, disabled }) => (
  <PowerBIOutputAccordion gap={2}>
    <PowerBISelectOption
      label="Output Format"
      value={String(value.output_format || 'markdown')}
      options={OUTPUT_FORMATS}
      onChange={(format) => onFieldChange('output_format', format)}
      disabled={disabled}
    />
    <PowerBICheckboxOption
      checked={value.skip_system_tables !== false}
      onChange={(checked) => onFieldChange('skip_system_tables', checked)}
      disabled={disabled}
      label="Skip system tables (LocalDateTable, DateTableTemplate, etc.)"
    />
    <PowerBICheckboxOption
      checked={Boolean(value.include_hidden || false)}
      onChange={(checked) => onFieldChange('include_hidden', checked)}
      disabled={disabled}
      label="Include hidden field parameters and calculation groups"
    />
  </PowerBIOutputAccordion>
);

const FieldParametersToolInfo: React.FC = () => (
  <Alert severity="info" variant="outlined" sx={{ mt: 1 }}>
    <Typography variant="body2" sx={{ fontWeight: 600, mb: 0.5 }}>
      What this tool extracts:
    </Typography>
    <Typography variant="caption">
      Extracts <strong>Field Parameters</strong> and <strong>Calculation Groups</strong> from Power BI/Fabric
      semantic models using the Fabric API <code>getDefinition</code> endpoint (TMDL format).
    </Typography>

    <PowerBIInfoList
      title="Field Parameters (NAMEOF patterns):"
      items={['Dynamic measure switching in reports', 'KPI selectors, metric pickers', 'Tuples with label, measure reference, ordinal']}
      mb={1}
      sx={{ mt: 1 }}
    />

    <PowerBIInfoList
      title="Calculation Groups (SELECTEDMEASURE patterns):"
      items={['Time Intelligence (YTD, PY, YoY%, MTD)', 'Reusable calculations across measures', 'DAX expressions with precedence ordering']}
      mb={0}
    />

    <Typography variant="caption" color="text.secondary" sx={{ mt: 1, display: 'block' }}>
      Generates Unity Catalog metadata tables and SQL patterns for equivalent logic.
    </Typography>
  </Alert>
);

export const PowerBIFieldParametersConfigSelector: React.FC<PowerBIFieldParametersConfigSelectorProps> = ({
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

      {config.mode === 'dynamic' && <FieldParametersDynamicInfo />}

      {/* Static Mode: Full Configuration Forms */}
      {config.mode === 'static' && <FieldParametersStaticForm config={config} {...fields} />}

      {/* Advanced Options (shown in both modes) */}
      <FieldParametersOutputOptions {...fields} />

      {/* Info about what the tool does */}
      <FieldParametersToolInfo />
    </Box>
  );
};
