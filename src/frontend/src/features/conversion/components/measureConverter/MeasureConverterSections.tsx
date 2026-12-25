/**
 * Sections of the Measure Conversion Pipeline form: source, target, general
 * options and the run/save actions.
 */

import React from 'react';
import {
  Box,
  Typography,
  FormControl,
  InputLabel,
  Select,
  MenuItem,
  TextField,
  Switch,
  FormControlLabel,
  Button,
  CircularProgress,
  Grid,
  Chip,
} from '@mui/material';
import { PlayArrow as RunIcon, Save as SaveIcon } from '@mui/icons-material';
import type {
  InboundFormat,
  MeasureConversionConfig,
  OutboundFormat,
  SQLDialect,
} from '../../../../types/config/converter';
import type { MeasureConfigUpdate } from './measureConverterModel';
import type { MeasureConverterState } from './useMeasureConverter';
import { PowerBISourceFields } from './PowerBISourceFields';

interface ConfigFieldsProps {
  config: MeasureConversionConfig;
  update: MeasureConfigUpdate;
}

/** A labelled on/off switch bound to one boolean config field. */
const ConfigSwitch: React.FC<{ checked: boolean; onChange: (checked: boolean) => void; label: string }> = ({
  checked,
  onChange,
  label
}) => (
  <FormControlLabel
    control={<Switch checked={checked} onChange={(e) => onChange(e.target.checked)} />}
    label={label}
  />
);

const SectionHeading: React.FC<{ step: string; children: React.ReactNode }> = ({ step, children }) => (
  <Typography variant="h6" gutterBottom>
    <Chip label={step} size="small" sx={{ mr: 1 }} /> {children}
  </Typography>
);

const YamlSourceFields: React.FC<ConfigFieldsProps> = ({ config, update }) => (
  <Grid container spacing={2} sx={{ mt: 1 }}>
    <Grid item xs={12}>
      <TextField
        fullWidth
        label="YAML Content"
        value={config.yaml_content || ''}
        onChange={(e) => update({ yaml_content: e.target.value })}
        multiline
        rows={10}
        helperText="Paste YAML KPI definition content here"
      />
    </Grid>
    <Grid item xs={12}>
      <TextField
        fullWidth
        label="YAML File Path (Alternative)"
        value={config.yaml_file_path || ''}
        onChange={(e) => update({ yaml_file_path: e.target.value })}
        helperText="Or provide path to YAML file"
      />
    </Grid>
  </Grid>
);

export const InboundSection: React.FC<{ converter: MeasureConverterState }> = ({ converter }) => {
  const { config, update, oauth } = converter;
  return (
    <Box sx={{ mb: 3 }}>
      <SectionHeading step="1">Inbound Connector (Source)</SectionHeading>

      <FormControl fullWidth margin="normal">
        <InputLabel>Source Format</InputLabel>
        <Select
          value={config.inbound_connector}
          onChange={(event) => update({ inbound_connector: event.target.value as InboundFormat })}
          label="Source Format"
        >
          <MenuItem value="powerbi">Power BI</MenuItem>
          <MenuItem value="yaml">YAML Definition</MenuItem>
          <MenuItem value="tableau" disabled>Tableau (Coming Soon)</MenuItem>
          <MenuItem value="excel" disabled>Excel (Coming Soon)</MenuItem>
        </Select>
      </FormControl>

      {/* Power BI Configuration */}
      {config.inbound_connector === 'powerbi' && <PowerBISourceFields config={config} update={update} oauth={oauth} />}

      {/* YAML Configuration */}
      {config.inbound_connector === 'yaml' && <YamlSourceFields config={config} update={update} />}
    </Box>
  );
};

const SqlTargetOptions: React.FC<ConfigFieldsProps> = ({ config, update }) => (
  <Grid container spacing={2} sx={{ mt: 1 }}>
    <Grid item xs={12} md={6}>
      <FormControl fullWidth>
        <InputLabel>SQL Dialect</InputLabel>
        <Select
          value={config.sql_dialect || 'databricks'}
          onChange={(e) => update({ sql_dialect: e.target.value as SQLDialect })}
          label="SQL Dialect"
        >
          <MenuItem value="databricks">Databricks</MenuItem>
        </Select>
      </FormControl>
    </Grid>
    <Grid item xs={12} md={6}>
      <ConfigSwitch
        checked={config.sql_include_comments !== false}
        onChange={(checked) => update({ sql_include_comments: checked })}
        label="Include Comments"
      />
      <ConfigSwitch
        checked={config.sql_process_structures !== false}
        onChange={(checked) => update({ sql_process_structures: checked })}
        label="Process Time Intelligence Structures"
      />
    </Grid>
  </Grid>
);

const DaxTargetOptions: React.FC<ConfigFieldsProps> = ({ config, update }) => (
  <Grid container spacing={2} sx={{ mt: 1 }}>
    <Grid item xs={12}>
      <ConfigSwitch
        checked={config.dax_process_structures !== false}
        onChange={(checked) => update({ dax_process_structures: checked })}
        label="Process Time Intelligence Structures"
      />
    </Grid>
  </Grid>
);

export const OutboundSection: React.FC<ConfigFieldsProps> = ({ config, update }) => (
  <Box sx={{ mb: 3 }}>
    <SectionHeading step="2">Outbound Format (Target)</SectionHeading>

    <FormControl fullWidth margin="normal">
      <InputLabel>Target Format</InputLabel>
      <Select
        value={config.outbound_format}
        onChange={(event) => update({ outbound_format: event.target.value as OutboundFormat })}
        label="Target Format"
      >
        <MenuItem value="dax">DAX (Power BI)</MenuItem>
        <MenuItem value="sql">SQL (Multiple Dialects)</MenuItem>
        <MenuItem value="uc_metrics">Unity Catalog Metrics</MenuItem>
      </Select>
    </FormControl>

    {/* SQL Configuration */}
    {config.outbound_format === 'sql' && <SqlTargetOptions config={config} update={update} />}

    {/* DAX Configuration */}
    {config.outbound_format === 'dax' && <DaxTargetOptions config={config} update={update} />}
  </Box>
);

export const GeneralOptionsSection: React.FC<ConfigFieldsProps> = ({ config, update }) => (
  <Box sx={{ mb: 3 }}>
    <Typography variant="h6" gutterBottom>
      General Options
    </Typography>

    <Grid container spacing={2}>
      <Grid item xs={12} md={6}>
        <TextField
          fullWidth
          label="Definition Name (Optional)"
          value={config.definition_name || ''}
          onChange={(e) => update({ definition_name: e.target.value })}
          helperText="Custom name for the KPI definition"
        />
      </Grid>
      <Grid item xs={12} md={6}>
        <ConfigSwitch
          checked={config.result_as_answer || false}
          onChange={(checked) => update({ result_as_answer: checked })}
          label="Return Result as Answer"
        />
      </Grid>
    </Grid>
  </Box>
);

const SaveConfigurationControls: React.FC<{ converter: MeasureConverterState }> = ({ converter }) => {
  const { isLoading, configName, setConfigName, showSaveDialog } = converter;
  if (!showSaveDialog) {
    return (
      <Button
        variant="outlined"
        startIcon={<SaveIcon />}
        onClick={converter.openSaveDialog}
        disabled={isLoading}
      >
        Save Configuration
      </Button>
    );
  }
  return (
    <Box sx={{ display: 'flex', gap: 1, alignItems: 'center', flexGrow: 1 }}>
      <TextField
        size="small"
        label="Configuration Name"
        value={configName}
        onChange={(e) => setConfigName(e.target.value)}
        sx={{ flexGrow: 1 }}
      />
      <Button
        variant="contained"
        size="small"
        onClick={converter.handleSave}
        disabled={isLoading || !configName.trim()}
      >
        Save
      </Button>
      <Button variant="text" size="small" onClick={converter.cancelSave}>
        Cancel
      </Button>
    </Box>
  );
};

export const ConverterActions: React.FC<{ converter: MeasureConverterState }> = ({ converter }) => (
  <Box sx={{ display: 'flex', gap: 2, mt: 3 }}>
    <Button
      variant="contained"
      color="primary"
      startIcon={converter.isLoading ? <CircularProgress size={20} /> : <RunIcon />}
      onClick={converter.handleRun}
      disabled={converter.isLoading}
      size="large"
    >
      Run Conversion
    </Button>

    <SaveConfigurationControls converter={converter} />
  </Box>
);
