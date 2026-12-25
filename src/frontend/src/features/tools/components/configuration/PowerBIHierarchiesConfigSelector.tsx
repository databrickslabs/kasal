/**
 * Power BI Hierarchies Configuration Selector Component
 *
 * Provides configuration UI for the Power BI Hierarchies Tool.
 * Extracts hierarchies from Power BI/Fabric semantic models using the Fabric API getDefinition
 * endpoint (TMDL format) and generates Unity Catalog dimension views.
 */

import React from 'react';
import { Box, Typography, Divider, Alert } from '@mui/material';
import type { PowerBIAuthMethod } from './powerbi/powerbiConfigModel';
import { semanticModelFields, unityCatalogTargetFields, type PowerBIModeRules } from './powerbi/powerbiConfigModel';
import { usePowerBIToolConfig, type PowerBIToolConfig } from './powerbi/usePowerBIToolConfig';
import {
  PowerBICheckboxOption,
  PowerBIFieldStack,
  PowerBIModeToggle,
  PowerBIOutputAccordion,
  PowerBISectionDivider,
  PowerBITextFields,
  type PowerBIFieldsProps
} from './powerbi/PowerBIConfigControls';
import { PowerBIDefinitionAuthSection } from './powerbi/PowerBIAuthFields';
import { PowerBIDynamicModeAlert, PowerBIRequiredInputs } from './powerbi/PowerBIDynamicModeInfo';

// Authentication method type
export type { PowerBIAuthMethod } from './powerbi/powerbiConfigModel';

export interface PowerBIHierarchiesConfig {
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
  skip_system_tables?: boolean;
  include_hidden?: boolean;
  // Index signature for compatibility
  [key: string]: string | boolean | undefined;
}

interface PowerBIHierarchiesConfigSelectorProps {
  value: PowerBIHierarchiesConfig;
  onChange: (config: PowerBIHierarchiesConfig) => void;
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
    skip_system_tables: value.skip_system_tables !== false,
    include_hidden: value.include_hidden || false,
  }),
  staticResets: {
    workspace_id: '', dataset_id: '',
    tenant_id: '', client_id: '', client_secret: '', access_token: '',
    target_catalog: 'main', target_schema: 'default',
  },
};

const MODEL_FIELDS = semanticModelFields('Semantic model/dataset ID to extract hierarchies from');
const TARGET_FIELDS = unityCatalogTargetFields('dimension views');
const TMDL_TRY_IT_URL =
  'https://learn.microsoft.com/en-us/rest/api/fabric/semanticmodel/items/get-semantic-model-definition?tryIt=true';

const HierarchiesDynamicInfo: React.FC = () => (
  <PowerBIDynamicModeAlert
    oauthLabel="← User OAuth (recommended for user context)"
    servicePrincipalLabel="← Service Principal"
    example={`{ "workspace_id": "...", "dataset_id": "...", "access_token": "eyJ..." }`}
  >
    <PowerBIRequiredInputs required={['workspace_id', 'dataset_id']} optional={['target_catalog', 'target_schema']} />
  </PowerBIDynamicModeAlert>
);

const HierarchiesStaticForm: React.FC<PowerBIFieldsProps & { config: PowerBIToolConfig }> = ({ config, ...fields }) => (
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

const HierarchiesOutputOptions: React.FC<PowerBIFieldsProps> = ({ value, onFieldChange, disabled }) => (
  <PowerBIOutputAccordion gap={1}>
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
      label="Include hidden hierarchies"
    />
  </PowerBIOutputAccordion>
);

const HierarchiesToolInfo: React.FC = () => (
  <Alert severity="info" variant="outlined" sx={{ mt: 1 }}>
    <Typography variant="body2" sx={{ fontWeight: 600, mb: 0.5 }}>
      What this tool does:
    </Typography>
    <Typography variant="caption">
      Extracts hierarchies from Power BI/Fabric semantic models using the Fabric API
      <code>getDefinition</code> endpoint which returns TMDL format. Generates Unity Catalog
      dimension views with <code>hierarchy_path</code> column and metadata tables.
    </Typography>
    <Box component="ul" sx={{ pl: 2, mt: 0.5, mb: 0, fontSize: '0.75rem' }}>
      <li>Extracts all hierarchy definitions (levels, columns, ordinals)</li>
      <li>Generates CREATE VIEW statements with CONCAT-based hierarchy_path</li>
      <li>Creates _metadata_hierarchies table DDL and INSERT statements</li>
      <li>Supports drill-down path visualization</li>
      <li>Filters system date hierarchies by default</li>
    </Box>
  </Alert>
);

export const PowerBIHierarchiesConfigSelector: React.FC<PowerBIHierarchiesConfigSelectorProps> = ({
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

      {config.mode === 'dynamic' && <HierarchiesDynamicInfo />}

      {/* Static Mode: Full Configuration Forms */}
      {config.mode === 'static' && <HierarchiesStaticForm config={config} {...fields} />}

      {/* Advanced Options (shown in both modes) */}
      <HierarchiesOutputOptions {...fields} />

      {/* Info about what the tool does */}
      <HierarchiesToolInfo />
    </Box>
  );
};
