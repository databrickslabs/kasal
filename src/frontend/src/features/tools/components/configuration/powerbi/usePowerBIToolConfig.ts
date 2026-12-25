import React from 'react';
import { usePowerBIOAuth } from '../../../../../hooks/usePowerBIOAuth';
import {
  withAuthMethod,
  withMode,
  type PowerBIAuthMethod,
  type PowerBIConfigMode,
  type PowerBIConfigValue,
  type PowerBIModeRules,
} from './powerbiConfigModel';

export type PowerBIOAuthState = ReturnType<typeof usePowerBIOAuth>;

export type PowerBIFieldChange = (field: string, fieldValue: string | boolean) => void;

export type PowerBIToggleChange<V> = (event: React.MouseEvent<HTMLElement>, next: V | null) => void;

/** State and handlers every Power BI tool selector wires into its form. */
export interface PowerBIToolConfig {
  oauth: PowerBIOAuthState;
  mode: PowerBIConfigMode;
  authMethod: PowerBIAuthMethod;
  handleFieldChange: PowerBIFieldChange;
  handleAuthMethodChange: PowerBIToggleChange<PowerBIAuthMethod>;
  handleModeChange: PowerBIToggleChange<PowerBIConfigMode>;
}

/**
 * Field, auth-method and mode handlers for a Power BI tool selector, plus the
 * User OAuth session. While the config uses User OAuth, a token obtained by
 * signing in is copied into `access_token`.
 */
export function usePowerBIToolConfig<T extends PowerBIConfigValue>(
  value: T,
  onChange: (config: T) => void,
  rules: PowerBIModeRules,
): PowerBIToolConfig {
  // OAuth hook for User OAuth authentication - pass the client ID from config
  const oauth = usePowerBIOAuth({ clientId: String(value.oauth_client_id || '') });
  const { accessToken } = oauth;

  const handleFieldChange: PowerBIFieldChange = (field, fieldValue) => {
    onChange({ ...value, [field]: fieldValue });
  };

  const handleAuthMethodChange: PowerBIToggleChange<PowerBIAuthMethod> = (_event, newMethod) => {
    if (newMethod !== null) onChange(withAuthMethod(value, newMethod, accessToken));
  };

  const handleModeChange: PowerBIToggleChange<PowerBIConfigMode> = (_event, newMode) => {
    if (newMode !== null) onChange(withMode(value, newMode, rules));
  };

  // Update access token when OAuth state changes
  React.useEffect(() => {
    if (value.auth_method === 'user_oauth' && accessToken) {
      onChange({
        ...value,
        access_token: accessToken
      });
    }
  }, [accessToken, value.auth_method]);

  return {
    oauth,
    mode: (value.mode || 'static') as PowerBIConfigMode,
    authMethod: (value.auth_method || 'service_principal') as PowerBIAuthMethod,
    handleFieldChange,
    handleAuthMethodChange,
    handleModeChange,
  };
}
