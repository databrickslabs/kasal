/**
 * Power BI source inputs of the Measure Conversion Pipeline form: the
 * dataset, the authentication method and its credentials, and the
 * extraction options.
 */

import React from 'react';
import {
  Box,
  Typography,
  TextField,
  Switch,
  FormControlLabel,
  Button,
  Alert,
  CircularProgress,
  Divider,
  Grid,
} from '@mui/material';
import {
  Logout as LogoutIcon,
  Key as KeyIcon,
  Person as PersonIcon,
  Login as LoginIcon,
  CheckCircle as CheckCircleIcon,
} from '@mui/icons-material';
import type { MeasureConversionConfig } from '../../../../types/config/converter';
import type { usePowerBIOAuth } from '../../../../hooks/usePowerBIOAuth';
import type { MeasureConfigUpdate } from './measureConverterModel';

type OAuthState = ReturnType<typeof usePowerBIOAuth>;

interface ConfigFieldsProps {
  config: MeasureConversionConfig;
  update: MeasureConfigUpdate;
}

const AuthMethodButtons: React.FC<ConfigFieldsProps> = ({ config, update }) => (
  <Grid item xs={12}>
    <Divider sx={{ my: 1 }} />
    <Typography variant="subtitle2" color="text.secondary" sx={{ mb: 2, mt: 1 }}>
      Authentication Method
    </Typography>
    <Box sx={{ display: 'flex', gap: 2 }}>
      <Button
        variant={config.powerbi_auth_method === 'service_principal' ? 'contained' : 'outlined'}
        startIcon={<KeyIcon />}
        onClick={() => update({ powerbi_auth_method: 'service_principal' })}
        sx={{ flex: 1 }}
      >
        Service Principal
      </Button>
      <Button
        variant={config.powerbi_auth_method === 'user_oauth' ? 'contained' : 'outlined'}
        startIcon={<PersonIcon />}
        onClick={() => update({ powerbi_auth_method: 'user_oauth' })}
        sx={{ flex: 1 }}
      >
        User OAuth
      </Button>
    </Box>
  </Grid>
);

const ServicePrincipalFields: React.FC<ConfigFieldsProps> = ({ config, update }) => (
  <>
    <Grid item xs={12}>
      <Typography variant="body2" color="text.secondary" sx={{ mb: 1 }}>
        Enter your Azure AD Service Principal credentials
      </Typography>
    </Grid>
    <Grid item xs={12} md={4}>
      <TextField
        fullWidth
        label="Tenant ID *"
        value={config.powerbi_tenant_id || ''}
        onChange={(e) => update({ powerbi_tenant_id: e.target.value })}
        helperText="Azure AD tenant ID"
        required
      />
    </Grid>
    <Grid item xs={12} md={4}>
      <TextField
        fullWidth
        label="Client ID *"
        value={config.powerbi_client_id || ''}
        onChange={(e) => update({ powerbi_client_id: e.target.value })}
        helperText="Application/Client ID"
        required
      />
    </Grid>
    <Grid item xs={12} md={4}>
      <TextField
        fullWidth
        label="Client Secret *"
        value={config.powerbi_client_secret || ''}
        onChange={(e) => update({ powerbi_client_secret: e.target.value })}
        type="password"
        helperText="Client secret for service principal"
        required
      />
    </Grid>
  </>
);

const SignedInBanner: React.FC<{ oauth: OAuthState }> = ({ oauth }) => (
  <Box sx={{ display: 'flex', alignItems: 'center', gap: 2, p: 2, bgcolor: 'success.light', borderRadius: 1 }}>
    <CheckCircleIcon color="success" />
    <Box sx={{ flexGrow: 1 }}>
      <Typography variant="body2" fontWeight="bold" color="success.dark">
        Signed in as {oauth.userEmail || 'Microsoft User'}
      </Typography>
      <Typography variant="caption" color="success.dark">
        OAuth token obtained successfully
      </Typography>
    </Box>
    <Button
      variant="outlined"
      size="small"
      startIcon={<LogoutIcon />}
      onClick={oauth.signOut}
      color="inherit"
    >
      Sign Out
    </Button>
  </Box>
);

/** Sign-in button, pasted-token notice or signed-in banner, whichever applies. */
const OAuthStatus: React.FC<{ config: MeasureConversionConfig; oauth: OAuthState }> = ({ config, oauth }) => {
  if (!oauth.isAuthenticated && !config.powerbi_access_token) {
    return (
      <Button
        variant="contained"
        color="primary"
        startIcon={oauth.isLoading ? <CircularProgress size={20} /> : <LoginIcon />}
        onClick={oauth.signIn}
        disabled={oauth.isLoading || !config.powerbi_oauth_client_id}
        fullWidth
        sx={{ py: 1.5 }}
      >
        {oauth.isLoading ? 'Signing in...' : 'Sign in with Microsoft'}
      </Button>
    );
  }
  if (config.powerbi_access_token && !oauth.isAuthenticated) {
    return (
      <Alert severity="success" icon={<CheckCircleIcon />}>
        <Typography variant="body2">
          Access token provided manually
        </Typography>
      </Alert>
    );
  }
  return <SignedInBanner oauth={oauth} />;
};

const OAuthHelp: React.FC = () => (
  <Alert severity="info" sx={{ mb: 1 }}>
    <Typography variant="body2" gutterBottom>
      Sign in with your Microsoft account to access Power BI with your own permissions.
    </Typography>
    <Typography variant="body2">
      <strong>Option 1:</strong> If you have an Azure AD app registration, enter its Client ID below.
    </Typography>
    <Typography variant="body2">
      <strong>Option 2:</strong> Use{' '}
      <a
        href="https://learn.microsoft.com/en-us/rest/api/power-bi/datasets/get-dataset?tryIt=true"
        target="_blank"
        rel="noopener noreferrer"
        style={{ color: 'inherit' }}
      >
        Microsoft&apos;s interactive API docs
      </a>
      {' '}to get an access token, then paste it below.
    </Typography>
  </Alert>
);

const UserOAuthFields: React.FC<ConfigFieldsProps & { oauth: OAuthState }> = ({ config, update, oauth }) => (
  <>
    <Grid item xs={12}>
      <OAuthHelp />
    </Grid>
    <Grid item xs={12} md={6}>
      <TextField
        fullWidth
        label="OAuth Client ID (Optional)"
        value={config.powerbi_oauth_client_id || ''}
        onChange={(e) => update({ powerbi_oauth_client_id: e.target.value })}
        helperText="Your Azure AD app Client ID for OAuth sign-in"
        disabled={oauth.isAuthenticated}
      />
    </Grid>
    <Grid item xs={12} md={6}>
      <TextField
        fullWidth
        label="Access Token (Alternative)"
        value={config.powerbi_access_token || ''}
        onChange={(e) => update({ powerbi_access_token: e.target.value })}
        helperText="Paste a token from Microsoft's Try It page"
        type="password"
        disabled={oauth.isAuthenticated}
      />
    </Grid>
    <Grid item xs={12}>
      {oauth.error && (
        <Alert severity="error" sx={{ mb: 2 }}>
          {oauth.error}
        </Alert>
      )}
      <OAuthStatus config={config} oauth={oauth} />
    </Grid>
  </>
);

export const PowerBISourceFields: React.FC<ConfigFieldsProps & { oauth: OAuthState }> = ({ config, update, oauth }) => (
  <Grid container spacing={2} sx={{ mt: 1 }}>
    <Grid item xs={12}>
      <TextField
        fullWidth
        label="Dataset/Semantic Model ID *"
        value={config.powerbi_semantic_model_id || ''}
        onChange={(e) => update({ powerbi_semantic_model_id: e.target.value })}
        helperText="Power BI dataset ID to extract measures from"
        required
      />
    </Grid>
    <Grid item xs={12}>
      <TextField
        fullWidth
        label="Workspace ID *"
        value={config.powerbi_group_id || ''}
        onChange={(e) => update({ powerbi_group_id: e.target.value })}
        helperText="Power BI workspace ID containing the dataset"
        required
      />
    </Grid>

    {/* Authentication Method Selector */}
    <AuthMethodButtons config={config} update={update} />

    {/* Service Principal Authentication */}
    {config.powerbi_auth_method === 'service_principal' && <ServicePrincipalFields config={config} update={update} />}

    {/* User OAuth Authentication */}
    {config.powerbi_auth_method === 'user_oauth' && <UserOAuthFields config={config} update={update} oauth={oauth} />}

    <Grid item xs={12} md={6}>
      <TextField
        fullWidth
        label="Filter Pattern (Optional)"
        value={config.powerbi_filter_pattern || ''}
        onChange={(e) => update({ powerbi_filter_pattern: e.target.value })}
        helperText="Regex pattern to filter measures"
      />
    </Grid>
    <Grid item xs={12}>
      <FormControlLabel
        control={
          <Switch
            checked={config.powerbi_include_hidden || false}
            onChange={(e) => update({ powerbi_include_hidden: e.target.checked })}
          />
        }
        label="Include Hidden Measures"
      />
    </Grid>
  </Grid>
);
