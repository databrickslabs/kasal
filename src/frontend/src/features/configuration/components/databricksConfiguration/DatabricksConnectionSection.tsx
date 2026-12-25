/**
 * Workspace connection part of the Databricks settings page: the enable
 * switch, the connection fields and the AI Gateway toggle.
 */

import React from 'react';
import { Typography, Box, Alert, TextField, Stack, FormControlLabel, Switch, Divider } from '@mui/material';
import type { DatabricksConfigurationState } from './useDatabricksConfiguration';

interface SectionProps {
  state: DatabricksConfigurationState;
}

const ConnectionHeader: React.FC<SectionProps> = ({ state }) => {
  const { t, config } = state;
  return (
    <Box sx={{
      display: 'flex',
      alignItems: 'center',
      justifyContent: 'space-between',
      mb: 2
    }}>
      <Typography variant="subtitle1" fontWeight="medium">
        {config.installation_managed ? 'Databricks Apps connection' : t('configuration.databricks.connectionTitle', { defaultValue: 'Workspace connection' })}
      </Typography>
      <FormControlLabel
        control={
          <Switch
            checked={config.enabled}
            disabled={config.installation_managed}
            onChange={state.handleDatabricksToggle}
            color="primary"
          />
        }
        label={config.enabled ? t('common.enabled') : t('common.disabled')}
      />
    </Box>
  );
};

const AiGatewayToggle: React.FC<SectionProps> = ({ state }) => {
  const { t, config, loading } = state;
  return (
    <Box sx={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
      <Box>
        <Typography variant="subtitle2" color="text.secondary">
          {t('configuration.databricks.aiGateway.title', { defaultValue: 'AI Gateway' })}
        </Typography>
        <Typography variant="caption" color="text.secondary" sx={{ display: 'block', maxWidth: 460 }}>
          {t('configuration.databricks.aiGateway.description', {
            defaultValue: 'Use AI Gateway for centralized model governance, rate limits, and usage tracking. Applies to language models and embeddings.'
          })}
        </Typography>
      </Box>
      <FormControlLabel
        control={
          <Switch
            checked={!!config.ai_gateway_enabled}
            onChange={state.handleAiGatewayToggle}
            color="primary"
            disabled={loading || !config.enabled}
          />
        }
        label={config.ai_gateway_enabled ? t('common.enabled') : t('common.disabled')}
      />
    </Box>
  );
};

const ConnectionFields: React.FC<SectionProps> = ({ state }) => {
  const { t, config, loading, handleInputChange } = state;
  const locked = loading || !config.enabled || config.installation_managed;
  return (
    <>
      <TextField
        label={t('configuration.databricks.workspaceUrl')}
        value={state.workspaceUrlFromBackend || config.workspace_url}
        onChange={handleInputChange('workspace_url')}
        fullWidth
        disabled={true}
        size="small"
        helperText={t('configuration.databricks.workspaceUrl.info', {
          defaultValue: 'Workspace URL is automatically configured from backend (DATABRICKS_HOST environment variable)'
        })}
      />

      <TextField
        label={t('configuration.databricks.warehouseId')}
        value={config.warehouse_id}
        onChange={handleInputChange('warehouse_id')}
        fullWidth
        disabled={locked}
        helperText={config.installation_managed ? 'Assigned through the sql-warehouse app resource.' : undefined}
        size="small"
        required
      />

      <TextField
        label={t('configuration.databricks.catalog')}
        value={config.catalog}
        onChange={handleInputChange('catalog')}
        fullWidth
        disabled={locked}
        size="small"
        required
      />

      <TextField
        label={t('configuration.databricks.schema')}
        value={config.schema}
        onChange={handleInputChange('schema')}
        fullWidth
        disabled={locked}
        size="small"
        required
      />
    </>
  );
};

export const DatabricksConnectionSection: React.FC<SectionProps> = ({ state }) => {
  const { config, tokenStatus } = state;
  return (
    <>
      {config.installation_managed && (
        <Alert severity={config.resource_error ? 'warning' : 'info'} sx={{ mb: 2 }}>
          {config.resource_error || 'Connected automatically through Databricks Apps. Connection, compute and trace storage come from the installation resources.'}
        </Alert>
      )}
      <ConnectionHeader state={state} />

      {tokenStatus && tokenStatus.personal_token_required && (
        <Alert severity="warning" sx={{ mb: 2 }}>
          {tokenStatus.message}
        </Alert>
      )}

      <Stack data-settings-section spacing={2.5} sx={{ mb: 3 }}>
        <ConnectionFields state={state} />

        <Divider sx={{ my: 2 }} />

        {/* AI Gateway Section */}
        <AiGatewayToggle state={state} />
      </Stack>
    </>
  );
};
