import React from 'react';
import {
  Typography,
  Box,
  TextField,
  Grid,
  Slider,
  Tooltip as MuiTooltip,
  Select,
  MenuItem,
  InputLabel,
  FormControl,
  SelectChangeEvent,
} from '@mui/material';
import InfoIcon from '@mui/icons-material/Info';
import { useTranslation } from 'react-i18next';

import type { MCPServerConfig } from '../../../../../types/config/mcp';
import {
  type SliderMark,
  MAX_RETRIES_MARKS,
  RATE_LIMIT_MARKS,
  TIMEOUT_MARKS,
  usesApiKey,
} from './mcpConfigModel';

const ROUNDED_INPUT_SX = {
  '& .MuiOutlinedInput-root': {
    borderRadius: 1.5,
  }
};

interface ServerFieldsProps {
  server: MCPServerConfig;
  onTextChange: (field: keyof MCPServerConfig) => (event: React.ChangeEvent<HTMLInputElement>) => void;
  onSelectChange: (field: keyof MCPServerConfig) => (event: SelectChangeEvent<string>) => void;
}

const ApiKeyField: React.FC<Omit<ServerFieldsProps, 'onSelectChange'>> = ({ server, onTextChange }) => {
  const { t } = useTranslation();
  return (
    <Grid item xs={12} md={6}>
      <TextField
        label={t('configuration.mcp.apiKey', { defaultValue: 'API Key' })}
        value={server.api_key}
        onChange={onTextChange('api_key')}
        fullWidth
        type="password"
        required={!server.has_api_key}
        placeholder={server.has_api_key ? '••••••••' : undefined}
        helperText={
          server.has_api_key && !server.api_key
            ? t('configuration.mcp.apiKeyStored', {
                defaultValue: 'A key is stored. Leave blank to keep it, or enter a new one.',
              })
            : t('configuration.mcp.apiKeyHelp', { defaultValue: 'Authentication key for the MCP server' })
        }
        sx={ROUNDED_INPUT_SX}
      />
    </Grid>
  );
};

const AuthTypeField: React.FC<Omit<ServerFieldsProps, 'onTextChange'>> = ({ server, onSelectChange }) => (
  <Grid item xs={12} md={6}>
    <FormControl fullWidth>
      <InputLabel id="auth-type-label">Authentication Type</InputLabel>
      <Select
        labelId="auth-type-label"
        value={server.auth_type || 'api_key'}
        label="Authentication Type"
        onChange={onSelectChange('auth_type')}
      >
        <MenuItem value="api_key">API Key</MenuItem>
        <MenuItem value="databricks_obo">Apps OBO (on-behalf-of user)</MenuItem>
        <MenuItem value="databricks_spn">Apps SPN</MenuItem>
      </Select>
    </FormControl>
  </Grid>
);

const SessionIdField: React.FC<Omit<ServerFieldsProps, 'onSelectChange'>> = ({ server, onTextChange }) => {
  const { t } = useTranslation();
  return (
    <Grid item xs={12}>
      <TextField
        label={t('configuration.mcp.sessionId', { defaultValue: 'Session ID (Optional)' })}
        value={server.session_id || ''}
        onChange={onTextChange('session_id')}
        fullWidth
        helperText={t('configuration.mcp.sessionIdHelp', { defaultValue: 'Optional session ID for maintaining state across requests. Leave empty for stateless connections.' })}
        sx={ROUNDED_INPUT_SX}
      />
    </Grid>
  );
};

/** Name, URL, server type and (for streamable servers) auth, key and session. */
export const ServerConnectionFields: React.FC<ServerFieldsProps> = ({ server, onTextChange, onSelectChange }) => {
  const { t } = useTranslation();
  return (
    <>
      <Grid item xs={12}>
        <TextField
          label={t('configuration.mcp.serverName', { defaultValue: 'Server Name' })}
          value={server.name}
          onChange={onTextChange('name')}
          fullWidth
          required
          sx={ROUNDED_INPUT_SX}
        />
      </Grid>

      <Grid item xs={12} md={9}>
        <TextField
          label={t('configuration.mcp.serverUrl', { defaultValue: 'Server URL' })}
          value={server.server_url}
          onChange={onTextChange('server_url')}
          fullWidth
          required
          helperText={t('configuration.mcp.serverUrlHelp', { defaultValue: 'Full URL of the MCP server endpoint' })}
          sx={ROUNDED_INPUT_SX}
        />
      </Grid>

      <Grid item xs={12} md={3}>
        <FormControl fullWidth>
          <InputLabel id="server-type-label">Server Type</InputLabel>
          <Select
            labelId="server-type-label"
            value={server.server_type || 'streamable'}
            label="Server Type"
            onChange={onSelectChange('server_type')}
          >
            <MenuItem value="streamable">Streamable HTTP</MenuItem>
          </Select>
        </FormControl>
      </Grid>

      {server.server_type === 'streamable' && <AuthTypeField server={server} onSelectChange={onSelectChange} />}

      {usesApiKey(server) && <ApiKeyField server={server} onTextChange={onTextChange} />}

      {server.server_type === 'streamable' && <SessionIdField server={server} onTextChange={onTextChange} />}
    </>
  );
};

interface SliderSettingProps {
  label: string;
  help: string;
  value: number;
  onChange: (_event: Event, newValue: number | number[]) => void;
  range: { min: number; max: number; step: number; marks: SliderMark[] };
}

const SliderSetting: React.FC<SliderSettingProps> = ({ label, help, value, onChange, range }) => (
  <Grid item xs={12} md={6}>
    <Box sx={{ display: 'flex', alignItems: 'center', mb: 1 }}>
      <Typography variant="body2">
        {label}
      </Typography>
      <MuiTooltip title={help}>
        <InfoIcon fontSize="small" sx={{ ml: 1, color: 'text.secondary', fontSize: '0.9rem' }} />
      </MuiTooltip>
    </Box>
    <Slider
      value={value}
      onChange={onChange}
      min={range.min}
      max={range.max}
      step={range.step}
      marks={range.marks}
      valueLabelDisplay="auto"
    />
  </Grid>
);

interface AdvancedSettingsProps {
  server: MCPServerConfig;
  onSliderChange: (field: keyof MCPServerConfig) => (_event: Event, newValue: number | number[]) => void;
}

/** Timeout, retry and rate-limit sliders. */
export const AdvancedSettings: React.FC<AdvancedSettingsProps> = ({ server, onSliderChange }) => {
  const { t } = useTranslation();
  return (
    <>
      <Grid item xs={12}>
        <Typography variant="subtitle2" gutterBottom>
          {t('configuration.mcp.advanced', { defaultValue: 'Advanced Settings' })}
        </Typography>
      </Grid>

      <SliderSetting
        label={t('configuration.mcp.timeout', { defaultValue: 'Timeout (seconds)' })}
        help={t('configuration.mcp.timeoutHelp', { defaultValue: 'Maximum time to wait for server response' })}
        value={server.timeout_seconds}
        onChange={onSliderChange('timeout_seconds')}
        range={{ min: 5, max: 120, step: 5, marks: TIMEOUT_MARKS }}
      />

      <SliderSetting
        label={t('configuration.mcp.maxRetries', { defaultValue: 'Max Retries' })}
        help={t('configuration.mcp.maxRetriesHelp', { defaultValue: 'Number of retry attempts on failure' })}
        value={server.max_retries}
        onChange={onSliderChange('max_retries')}
        range={{ min: 0, max: 10, step: 1, marks: MAX_RETRIES_MARKS }}
      />

      <SliderSetting
        label={t('configuration.mcp.rateLimit', { defaultValue: 'Rate Limit (RPM)' })}
        help={t('configuration.mcp.rateLimitHelp', { defaultValue: 'Maximum requests per minute to the MCP server' })}
        value={server.rate_limit}
        onChange={onSliderChange('rate_limit')}
        range={{ min: 10, max: 600, step: 10, marks: RATE_LIMIT_MARKS }}
      />
    </>
  );
};
