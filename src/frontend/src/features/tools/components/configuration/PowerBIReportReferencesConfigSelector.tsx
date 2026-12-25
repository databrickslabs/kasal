/**
 * Power BI Report References Configuration Selector Component
 *
 * Provides configuration UI for the Power BI Report References Tool.
 * Extracts visual-to-measure/table references from Power BI/Fabric reports
 * using the Fabric Report Definition API (PBIR format).
 */

import React from 'react';
import { Box, Typography, TextField, Divider, Alert, Chip } from '@mui/material';
import type { PowerBIAuthMethod } from './powerbi/powerbiConfigModel';
import type { PowerBIModeRules, PowerBITextFieldSpec } from './powerbi/powerbiConfigModel';
import { usePowerBIToolConfig, type PowerBIToolConfig } from './powerbi/usePowerBIToolConfig';
import {
  PowerBICheckboxOption,
  PowerBIFieldStack,
  PowerBIInfoList,
  PowerBIModeToggle,
  PowerBIOutputAccordion,
  PowerBISelectOption,
  PowerBITextFields,
  type PowerBIFieldsProps
} from './powerbi/PowerBIConfigControls';
import { PowerBIDefinitionAuthSection } from './powerbi/PowerBIAuthFields';
import { PowerBIDynamicModeAlert, PowerBIRequiredInputs } from './powerbi/PowerBIDynamicModeInfo';

// Authentication method type
export type { PowerBIAuthMethod } from './powerbi/powerbiConfigModel';

// Output format type
export type OutputFormat = 'markdown' | 'json' | 'matrix';

// Group by type
export type GroupByOption = 'page' | 'measure' | 'table';

export interface PowerBIReportReferencesConfig {
  // Configuration mode
  mode?: 'static' | 'dynamic';
  // Power BI / Fabric Configuration
  workspace_id?: string;
  dataset_id?: string;  // Recommended: Discovers ALL reports using this dataset
  report_id?: string;   // Alternative: Single specific report
  // Authentication method
  auth_method?: PowerBIAuthMethod;
  // Service Principal authentication (must have Report.ReadWrite.All permission)
  tenant_id?: string;
  client_id?: string;
  client_secret?: string;
  // Service Account authentication (username + password)
  username?: string;
  password?: string;
  // User OAuth authentication
  oauth_client_id?: string; // Azure AD app client ID for OAuth
  access_token?: string;
  // Output Options
  output_format?: OutputFormat;
  include_visual_details?: boolean;
  group_by?: GroupByOption;
  // Index signature for compatibility
  [key: string]: string | boolean | undefined;
}

interface PowerBIReportReferencesConfigSelectorProps {
  value: PowerBIReportReferencesConfig;
  onChange: (config: PowerBIReportReferencesConfig) => void;
  disabled?: boolean;
}

// Dynamic mode reads the workspace, dataset or report, and auth from execution
// inputs; output options stay static. Static mode clears leftover placeholders.
const MODE_RULES: PowerBIModeRules = {
  placeholders: [
    'workspace_id', 'dataset_id', 'report_id',
    'tenant_id', 'client_id', 'client_secret', 'access_token',
  ],
  dynamicDefaults: (value) => ({
    output_format: value.output_format || 'markdown',
    include_visual_details: value.include_visual_details !== false,
    group_by: value.group_by || 'page',
  }),
  staticResets: {
    workspace_id: '', dataset_id: '', report_id: '',
    tenant_id: '', client_id: '', client_secret: '', access_token: '',
  },
};

const WORKSPACE_FIELD: readonly PowerBITextFieldSpec[] = [
  { field: 'workspace_id', label: 'Workspace ID', helperText: 'Power BI/Fabric workspace ID (GUID)', required: true },
];
const PBIR_TRY_IT_URL =
  'https://learn.microsoft.com/en-us/rest/api/fabric/report/items/get-report-definition?tryIt=true';
const OUTPUT_FORMATS: ReadonlyArray<[string, string]> = [
  ['markdown', 'Markdown (Human-readable report)'],
  ['json', 'JSON (Structured data)'],
  ['matrix', 'Matrix (Usage grid: measures x pages)'],
];
const GROUP_BY_OPTIONS: ReadonlyArray<[string, string]> = [
  ['page', 'By Page (show measures/tables per page)'],
  ['measure', 'By Measure (show which pages use each measure)'],
  ['table', 'By Table (show which pages reference each table)'],
];

const ReportReferencesDynamicInfo: React.FC = () => (
  <PowerBIDynamicModeAlert
    oauthLabel="User OAuth (recommended for user context)"
    servicePrincipalLabel="Service Principal"
    example={`{ "workspace_id": "...", "report_id": "...", "access_token": "eyJ..." }`}
  >
    <PowerBIRequiredInputs required={['workspace_id']} optional={['output_format', 'group_by']}>
      <Typography variant="caption" sx={{ mt: 0.5, display: 'block', fontWeight: 600 }}>
        Plus one of:
      </Typography>
      <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, mt: 0.5 }}>
        <Chip label="dataset_id" size="small" color="success" />
        <Typography variant="caption">Recommended - discovers ALL reports using this dataset</Typography>
      </Box>
      <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, mt: 0.5 }}>
        <Chip label="report_id" size="small" variant="outlined" />
        <Typography variant="caption">Alternative - analyze single report</Typography>
      </Box>
    </PowerBIRequiredInputs>
  </PowerBIDynamicModeAlert>
);

/** Workspace plus either a dataset (all its reports) or a single report. */
const ReportSourceFields: React.FC<PowerBIFieldsProps> = (fields) => {
  const { value, onFieldChange, disabled } = fields;
  return (
    <PowerBIFieldStack>
      <PowerBITextFields specs={WORKSPACE_FIELD} {...fields} />

      <Alert severity="info" variant="outlined" sx={{ py: 0.5 }}>
        <Typography variant="caption">
          <strong>Choose one:</strong> Enter Dataset ID to discover ALL reports, or Report ID for a single report.
        </Typography>
      </Alert>

      <TextField
        label="Dataset ID (Recommended)"
        value={value.dataset_id || ''}
        onChange={(e) => onFieldChange('dataset_id', e.target.value)}
        disabled={disabled}
        fullWidth
        helperText="Semantic Model/Dataset ID - discovers ALL reports using this dataset"
        size="small"
        sx={{
          '& .MuiOutlinedInput-root': {
            backgroundColor: value.dataset_id ? 'rgba(46, 125, 50, 0.04)' : 'inherit'
          }
        }}
      />
      <TextField
        label="Report ID (Alternative)"
        value={value.report_id || ''}
        onChange={(e) => onFieldChange('report_id', e.target.value)}
        disabled={disabled || !!value.dataset_id}
        fullWidth
        helperText={value.dataset_id ? "Disabled when Dataset ID is provided" : "Single Report ID (GUID) - use if you only want one specific report"}
        size="small"
      />
    </PowerBIFieldStack>
  );
};

const ReportReferencesStaticForm: React.FC<PowerBIFieldsProps & { config: PowerBIToolConfig }> = ({
  config,
  ...fields
}) => (
  <>
    {/* Power BI / Fabric Configuration */}
    <Typography variant="subtitle2" color="primary" sx={{ fontWeight: 600 }}>
      Power BI / Fabric Configuration
    </Typography>
    <ReportSourceFields {...fields} />

    <PowerBIDefinitionAuthSection
      config={config}
      permission="Report.ReadWrite.All"
      definitionKind="PBIR report"
      tryItUrl={PBIR_TRY_IT_URL}
      {...fields}
    />
  </>
);

const ReportReferencesOutputOptions: React.FC<PowerBIFieldsProps> = ({ value, onFieldChange, disabled }) => (
  <PowerBIOutputAccordion gap={2} defaultExpanded>
    <PowerBISelectOption
      label="Output Format"
      value={String(value.output_format || 'markdown')}
      options={OUTPUT_FORMATS}
      onChange={(format) => onFieldChange('output_format', format)}
      disabled={disabled}
    />

    <PowerBISelectOption
      label="Group Results By"
      value={String(value.group_by || 'page')}
      options={GROUP_BY_OPTIONS}
      onChange={(groupBy) => onFieldChange('group_by', groupBy)}
      disabled={disabled}
    />

    <PowerBICheckboxOption
      checked={value.include_visual_details !== false}
      onChange={(checked) => onFieldChange('include_visual_details', checked)}
      disabled={disabled}
      label="Include visual details (type, name, individual bindings)"
    />
  </PowerBIOutputAccordion>
);

const ReportReferencesToolInfo: React.FC = () => (
  <Alert severity="info" variant="outlined" sx={{ mt: 1 }}>
    <Typography variant="body2" sx={{ fontWeight: 600, mb: 0.5 }}>
      What this tool extracts:
    </Typography>
    <Typography variant="caption">
      Extracts <strong>visual-to-measure/table references</strong> from Power BI/Fabric
      reports using the Fabric Report Definition API (PBIR format).
    </Typography>

    <PowerBIInfoList
      title="Report Structure:"
      items={['Pages and visuals hierarchy', 'Visual types (chart, table, card, slicer, etc.)', 'Data bindings per visual']}
      mb={1}
      sx={{ mt: 1 }}
    />

    <PowerBIInfoList
      title="Reference Mappings:"
      items={['Which measures are used in each visual/page', 'Which tables are referenced by visuals', 'Cross-reference matrix (measure/table usage across pages)']}
      mb={0}
    />

    <Typography variant="caption" color="text.secondary" sx={{ mt: 1, display: 'block' }}>
      <strong>Use Cases:</strong> Impact analysis, unused measure detection, report documentation,
      dependency mapping for migrations.
    </Typography>

    <Alert severity="warning" variant="outlined" sx={{ mt: 1 }}>
      <Typography variant="caption">
        <strong>Note:</strong> Only works with Fabric reports in <strong>PBIR format</strong>.
        Legacy .pbix files are not supported by the Report Definition API.
      </Typography>
    </Alert>
  </Alert>
);

export const PowerBIReportReferencesConfigSelector: React.FC<PowerBIReportReferencesConfigSelectorProps> = ({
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

      {config.mode === 'dynamic' && <ReportReferencesDynamicInfo />}

      {/* Static Mode: Full Configuration Forms */}
      {config.mode === 'static' && <ReportReferencesStaticForm config={config} {...fields} />}

      {/* Output Options (shown in both modes) */}
      <ReportReferencesOutputOptions {...fields} />

      {/* Info about what the tool does */}
      <ReportReferencesToolInfo />
    </Box>
  );
};
