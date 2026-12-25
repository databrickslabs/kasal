/**
 * Volume settings of the Databricks settings page: task-output uploads and
 * the knowledge source volume.
 */

import React from 'react';
import {
  Typography,
  Box,
  Alert,
  TextField,
  Stack,
  FormControlLabel,
  Switch,
  FormControl,
  InputLabel,
  Select,
  MenuItem,
  Paper,
  Tooltip,
} from '@mui/material';
import StorageIcon from '@mui/icons-material/Storage';
import { knowledgeSwitchTooltip, volumeSegments } from './databricksConfigModel';
import type { DatabricksConfigurationState } from './useDatabricksConfiguration';

interface SectionProps {
  state: DatabricksConfigurationState;
}

const SectionTitle: React.FC<{ color: string; children: React.ReactNode }> = ({ color, children }) => (
  <Box sx={{ display: 'flex', alignItems: 'center', mb: 2 }}>
    <StorageIcon sx={{ mr: 1, color }} />
    <Typography variant="subtitle1" fontWeight="medium">
      {children}
    </Typography>
  </Box>
);

/** A switch label: the setting name over a caption. */
const SwitchLabel: React.FC<{
  title: string;
  caption: string;
  titleColor?: string;
  captionColor?: string;
  children?: React.ReactNode;
}> = ({ title, caption, titleColor, captionColor = 'text.secondary', children }) => (
  <Box>
    <Typography variant="body1" color={titleColor}>
      {title}
    </Typography>
    <Typography variant="caption" color={captionColor}>
      {caption}
    </Typography>
    {children}
  </Box>
);

const VolumeExamplePath: React.FC<SectionProps> = ({ state }) => {
  const { t, config } = state;
  return (
    <Alert severity="info">
      <Typography variant="body2" sx={{ mb: 1 }}>
        <strong>{t('configuration.databricks.volume.example', { defaultValue: 'Example output path:' })}</strong>
      </Typography>
      <Typography variant="body2" component="code" sx={{
        display: 'block',
        p: 1,
        bgcolor: 'grey.100',
        borderRadius: 1,
        fontFamily: 'monospace',
        fontSize: '0.875rem'
      }}>
        /Volumes/{volumeSegments(config.volume_path || 'main.default.task_outputs')}/[execution_name]
        {config.volume_create_date_dirs && '/YYYY/MM/DD'}
        /task_output.{config.volume_file_format || 'json'}
      </Typography>
      <Typography variant="caption" color="text.secondary" sx={{ mt: 1, display: 'block' }}>
        {t('configuration.databricks.volume.executionNote', {
          defaultValue: 'Note: [execution_name] will be replaced with the actual execution or run name'
        })}
      </Typography>
    </Alert>
  );
};

const VolumeUploadFields: React.FC<SectionProps> = ({ state }) => {
  const { t, config, setConfig, loading } = state;
  const locked = loading || !config.enabled || !config.volume_enabled;
  const formatLabel = t('configuration.databricks.volume.format', { defaultValue: 'Default File Format' });
  return (
    <>
      <TextField
        label={t('configuration.databricks.volume.path', { defaultValue: 'Volume Path' })}
        value={config.volume_path || 'main.default.task_outputs'}
        onChange={(e) => setConfig(prev => ({ ...prev, volume_path: e.target.value }))}
        fullWidth
        disabled={locked}
        size="small"
        helperText={t('configuration.databricks.volume.pathHelp', {
          defaultValue: 'Format: catalog.schema.volume (e.g., main.default.task_outputs)'
        })}
        placeholder="catalog.schema.volume"
      />

      <FormControl fullWidth size="small" disabled={locked}>
        <InputLabel>{formatLabel}</InputLabel>
        <Select
          value={config.volume_file_format || 'json'}
          onChange={(e) => setConfig(prev => ({ ...prev, volume_file_format: e.target.value as 'json' | 'csv' | 'txt' }))}
          label={formatLabel}
        >
          <MenuItem value="json">JSON</MenuItem>
          <MenuItem value="csv">CSV</MenuItem>
          <MenuItem value="txt">Text</MenuItem>
        </Select>
      </FormControl>
    </>
  );
};

export const VolumeUploadsSection: React.FC<SectionProps> = ({ state }) => {
  const { t, config, setConfig } = state;
  return (
    <Box data-settings-section sx={{ mb: 3 }}>
      <SectionTitle color="primary.main">
        {t('configuration.databricks.volume.title', { defaultValue: 'Volume Uploads Configuration' })}
      </SectionTitle>

      <Alert severity="info" sx={{ mb: 2 }}>
        {t('configuration.databricks.volume.description', {
          defaultValue: 'Configure Databricks Volume settings for task outputs. When enabled, all task outputs will be automatically uploaded to the specified volume path. Tasks can override these settings individually.'
        })}
      </Alert>

      <Stack spacing={2}>
        <FormControlLabel
          control={
            <Switch
              checked={config.volume_enabled || false}
              onChange={(e) => setConfig(prev => ({ ...prev, volume_enabled: e.target.checked }))}
              color="primary"
              disabled={!config.enabled}
            />
          }
          label={
            <SwitchLabel
              title={t('configuration.databricks.volume.enable', { defaultValue: 'Enable Volume Uploads for All Tasks' })}
              caption={t('configuration.databricks.volume.enableDescription', { defaultValue: 'Automatically upload task outputs to Databricks Volumes' })}
            />
          }
        />

        <VolumeUploadFields state={state} />

        <FormControlLabel
          control={
            <Switch
              checked={config.volume_create_date_dirs !== false}
              onChange={(e) => setConfig(prev => ({ ...prev, volume_create_date_dirs: e.target.checked }))}
              color="primary"
              disabled={!config.enabled || !config.volume_enabled}
            />
          }
          label={
            <SwitchLabel
              title={t('configuration.databricks.volume.dateDirs', { defaultValue: 'Create Date-based Directories' })}
              caption={t('configuration.databricks.volume.dateDirsDescription', { defaultValue: 'Organize outputs in YYYY/MM/DD folder structure' })}
            />
          }
        />

        {config.volume_enabled && config.enabled && <VolumeExamplePath state={state} />}
      </Stack>
    </Box>
  );
};

const KnowledgeStructureNote: React.FC<SectionProps> = ({ state }) => {
  const { t, config } = state;
  return (
    <Paper elevation={0} sx={{ p: 2, bgcolor: 'background.default' }}>
      <Typography variant="body2" sx={{ mb: 1 }}>
        <strong>{t('configuration.databricks.knowledge.structure', { defaultValue: 'Knowledge files will be organized as:' })}</strong>
      </Typography>
      <Typography variant="body2" component="code" sx={{
        display: 'block',
        p: 1,
        bgcolor: 'white',
        border: '1px solid',
        borderColor: 'grey.300',
        borderRadius: 1,
        fontFamily: 'monospace',
        fontSize: '0.875rem'
      }}>
        /Volumes/{volumeSegments(config.knowledge_volume_path || 'main.default.knowledge')}/[group_id]/[execution_id]/[files]
      </Typography>
      <Typography variant="caption" color="text.secondary" sx={{ mt: 1, display: 'block' }}>
        {t('configuration.databricks.knowledge.structureNote', {
          defaultValue: 'Files are organized by group and execution ID for proper isolation and access control'
        })}
      </Typography>
    </Paper>
  );
};

const KnowledgeSwitch: React.FC<SectionProps> = ({ state }) => {
  const { t, config, setConfig, isMemoryBackendConfigured } = state;
  return (
    <Tooltip
      title={knowledgeSwitchTooltip(isMemoryBackendConfigured, state.memoryBackendType)}
      placement="right"
      arrow
    >
      <FormControlLabel
        control={
          <Switch
            checked={config.knowledge_volume_enabled || false}
            onChange={(e) => setConfig(prev => ({ ...prev, knowledge_volume_enabled: e.target.checked }))}
            color="secondary"
            disabled={!config.enabled || !isMemoryBackendConfigured}
          />
        }
        label={
          <SwitchLabel
            title={t('configuration.databricks.knowledge.enable', { defaultValue: 'Enable Knowledge Source Volume' })}
            caption={t('configuration.databricks.knowledge.enableDescription', { defaultValue: 'Store and retrieve knowledge files from Databricks Volumes for RAG' })}
            titleColor={!isMemoryBackendConfigured ? 'text.disabled' : 'inherit'}
            captionColor={!isMemoryBackendConfigured ? 'text.disabled' : 'text.secondary'}
          >
            {!isMemoryBackendConfigured && (
              <Typography variant="caption" color="warning.main" sx={{ display: 'block', mt: 0.5 }}>
                ⚠️ Requires a Lakebase memory backend (the default ChromaDB backend is not supported)
              </Typography>
            )}
          </SwitchLabel>
        }
      />
    </Tooltip>
  );
};

const KnowledgeFields: React.FC<SectionProps> = ({ state }) => {
  const { t, config, setConfig, loading, isMemoryBackendConfigured } = state;
  const locked = loading || !config.enabled || !config.knowledge_volume_enabled || !isMemoryBackendConfigured;
  return (
    <>
      <TextField
        label={t('configuration.databricks.knowledge.path', { defaultValue: 'Knowledge Volume Path' })}
        value={config.knowledge_volume_path || 'main.default.knowledge'}
        onChange={(e) => setConfig(prev => ({ ...prev, knowledge_volume_path: e.target.value }))}
        fullWidth
        disabled={locked}
        size="small"
        helperText={t('configuration.databricks.knowledge.pathHelp', {
          defaultValue: 'Format: catalog.schema.volume (e.g., main.default.knowledge)'
        })}
        placeholder="catalog.schema.volume"
      />

      <TextField
        label={t('configuration.databricks.knowledge.chunkSize', { defaultValue: 'Chunk Size' })}
        value={config.knowledge_chunk_size || 1000}
        onChange={(e) => setConfig(prev => ({ ...prev, knowledge_chunk_size: parseInt(e.target.value) || 1000 }))}
        fullWidth
        disabled={locked}
        size="small"
        type="number"
        helperText={t('configuration.databricks.knowledge.chunkSizeHelp', {
          defaultValue: 'Size of text chunks for knowledge processing (default: 1000 characters)'
        })}
      />

      <TextField
        label={t('configuration.databricks.knowledge.chunkOverlap', { defaultValue: 'Chunk Overlap' })}
        value={config.knowledge_chunk_overlap || 200}
        onChange={(e) => setConfig(prev => ({ ...prev, knowledge_chunk_overlap: parseInt(e.target.value) || 200 }))}
        fullWidth
        disabled={locked}
        size="small"
        type="number"
        helperText={t('configuration.databricks.knowledge.chunkOverlapHelp', {
          defaultValue: 'Overlap between chunks to maintain context (default: 200 characters)'
        })}
      />
    </>
  );
};

export const KnowledgeVolumeSection: React.FC<SectionProps> = ({ state }) => {
  const { t, config } = state;
  return (
    <Box data-settings-section sx={{ mb: 3 }}>
      <SectionTitle color="secondary.main">
        {t('configuration.databricks.knowledge.title', { defaultValue: 'Knowledge Source Volume Configuration' })}
      </SectionTitle>

      <Alert severity="info" sx={{ mb: 2 }}>
        {t('configuration.databricks.knowledge.description', {
          defaultValue: 'Configure Databricks Volume settings for knowledge sources (RAG). When enabled, uploaded knowledge files will be stored in the specified volume and made available to AI agents during execution.'
        })}
      </Alert>

      <Stack spacing={2}>
        <KnowledgeSwitch state={state} />
        <KnowledgeFields state={state} />
        {config.knowledge_volume_enabled && config.enabled && <KnowledgeStructureNote state={state} />}
      </Stack>
    </Box>
  );
};
