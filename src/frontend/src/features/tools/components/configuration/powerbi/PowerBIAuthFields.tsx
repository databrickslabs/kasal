/**
 * Authentication inputs shared by the Power BI tool selectors: the User OAuth
 * sign-in block, and the full static-mode auth section of the tools that read
 * a Fabric item definition (semantic model TMDL or report PBIR).
 */

import React from 'react';
import { Typography, TextField, Alert, Button } from '@mui/material';
import LoginIcon from '@mui/icons-material/Login';
import CheckCircleIcon from '@mui/icons-material/CheckCircle';
import { SERVICE_ACCOUNT_FIELDS, servicePrincipalFields } from './powerbiConfigModel';
import {
  PowerBIAuthMethodToggle,
  PowerBIFieldStack,
  PowerBISectionDivider,
  PowerBITextFields,
  type PowerBIFieldsProps
} from './PowerBIConfigControls';
import type { PowerBIOAuthState, PowerBIToolConfig } from './usePowerBIToolConfig';

interface PowerBIUserOAuthFieldsProps extends PowerBIFieldsProps {
  oauth: PowerBIOAuthState;
  /** Microsoft "Try It" page that issues a token for the API the tool calls. */
  tryItUrl: string;
}

/** Sign-in button, pasted-token notice or signed-in summary, whichever applies. */
const PowerBIOAuthStatus: React.FC<{
  oauth: PowerBIOAuthState;
  accessToken: string | boolean | undefined;
  oauthClientId: string | boolean | undefined;
  disabled: boolean;
}> = ({ oauth, accessToken, oauthClientId, disabled }) => {
  const { isAuthenticated, signIn, signOut, userEmail, isLoading: oauthLoading } = oauth;
  if (!isAuthenticated && !accessToken) {
    return (
      <Button
        variant="contained"
        onClick={signIn}
        disabled={disabled || oauthLoading || !oauthClientId}
        startIcon={<LoginIcon />}
        fullWidth
      >
        {oauthLoading ? 'Signing in...' : 'Sign in with Microsoft'}
      </Button>
    );
  }
  if (accessToken && !isAuthenticated) {
    return (
      <Alert severity="success" icon={<CheckCircleIcon />}>
        <Typography variant="body2">Access token provided</Typography>
      </Alert>
    );
  }
  return (
    <>
      <Alert severity="success" icon={<CheckCircleIcon />}>
        <Typography variant="body2">
          Signed in as <strong>{userEmail || 'User'}</strong>
        </Typography>
      </Alert>
      <Button variant="outlined" onClick={signOut} disabled={disabled} size="small">
        Sign Out
      </Button>
    </>
  );
};

/** User OAuth: client ID for sign-in, or a pasted access token. */
export const PowerBIUserOAuthFields: React.FC<PowerBIUserOAuthFieldsProps> = ({
  value,
  onFieldChange,
  disabled,
  oauth,
  tryItUrl
}) => (
  <PowerBIFieldStack>
    <Alert severity="info" variant="outlined">
      <Typography variant="caption" component="div">
        <strong>Option 1:</strong> If you have an Azure AD app, enter its Client ID and sign in.
        <br />
        <strong>Option 2:</strong> Get a token from{' '}
        <a href={tryItUrl} target="_blank" rel="noopener noreferrer">
          Microsoft&apos;s API docs (Try It)
        </a>
        {' '}and paste it below.
      </Typography>
    </Alert>

    <TextField
      label="OAuth Client ID (Optional)"
      value={value.oauth_client_id || ''}
      onChange={(e) => onFieldChange('oauth_client_id', e.target.value)}
      disabled={disabled || oauth.isAuthenticated}
      fullWidth
      helperText="Your Azure AD app Client ID for OAuth sign-in"
      size="small"
    />

    <TextField
      label="Access Token (Alternative)"
      value={value.access_token || ''}
      onChange={(e) => onFieldChange('access_token', e.target.value)}
      disabled={disabled || oauth.isAuthenticated}
      fullWidth
      type="password"
      helperText="Paste a token from Microsoft's Try It page"
      size="small"
    />

    {oauth.error && (
      <Alert severity="error" variant="outlined">
        <Typography variant="caption">{oauth.error}</Typography>
      </Alert>
    )}

    <PowerBIOAuthStatus
      oauth={oauth}
      accessToken={value.access_token}
      oauthClientId={value.oauth_client_id}
      disabled={disabled}
    />
  </PowerBIFieldStack>
);

interface PowerBIDefinitionAuthSectionProps extends PowerBIFieldsProps {
  config: PowerBIToolConfig;
  /** Fabric permission the Service Principal needs, e.g. `Report.ReadWrite.All`. */
  permission: string;
  /** Format of the definition `getDefinition` returns, e.g. `TMDL`. */
  definitionKind: string;
  tryItUrl: string;
}

/**
 * Static-mode authentication for the tools that call the Fabric
 * `getDefinition` endpoint: method toggle plus the chosen method's inputs.
 */
export const PowerBIDefinitionAuthSection: React.FC<PowerBIDefinitionAuthSectionProps> = ({
  config,
  permission,
  definitionKind,
  tryItUrl,
  ...fields
}) => (
  <>
    <PowerBISectionDivider label="Authentication Method" />

    {/* Auth Method Toggle */}
    <PowerBIAuthMethodToggle
      authMethod={config.authMethod}
      onChange={config.handleAuthMethodChange}
      disabled={fields.disabled}
    />

    {config.authMethod === 'service_principal' && (
      <>
        <Alert severity="warning" variant="outlined" sx={{ mb: 1 }}>
          <Typography variant="caption">
            <strong>Important:</strong> The Service Principal must have <strong>{permission}</strong> permissions
            or be a <strong>member of the workspace</strong>. This tool uses the Fabric API <code>getDefinition</code> endpoint
            which requires appropriate access to fetch {definitionKind} definitions.
          </Typography>
        </Alert>

        <PowerBIFieldStack>
          <PowerBITextFields specs={servicePrincipalFields(`Application/Client ID with ${permission} permission`)} {...fields} />
        </PowerBIFieldStack>
      </>
    )}

    {config.authMethod === 'service_account' && (
      <>
        <Alert severity="info" variant="outlined" sx={{ mb: 1 }}>
          <Typography variant="caption">
            <strong>Service Account:</strong> Use a user account (username + password) instead of Service Principal.
            This is useful when Service Principal doesn&apos;t have sufficient permissions to access Power BI data.
            Requires an Azure AD app with delegated permissions.
          </Typography>
        </Alert>

        <PowerBIFieldStack>
          <PowerBITextFields specs={SERVICE_ACCOUNT_FIELDS} {...fields} />
        </PowerBIFieldStack>
      </>
    )}

    {config.authMethod === 'user_oauth' && (
      <PowerBIUserOAuthFields oauth={config.oauth} tryItUrl={tryItUrl} {...fields} />
    )}
  </>
);
