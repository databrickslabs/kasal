/**
 * Defaults, validation and request building of the Measure Conversion
 * Pipeline form. Pure: no React, no API calls.
 */

import type { ConversionFormat, MeasureConversionConfig } from '../../../../types/config/converter';

/** Patch the form config with the given fields. */
export type MeasureConfigUpdate = (patch: Partial<MeasureConversionConfig>) => void;

/** What the form knows about the Microsoft sign-in when it validates. */
export interface OAuthSession {
  isAuthenticated: boolean;
  accessToken: string | null;
}

export const DEFAULT_MEASURE_CONVERSION_CONFIG: MeasureConversionConfig = {
  inbound_connector: 'powerbi',
  outbound_format: 'dax',
  powerbi_auth_method: 'service_principal',
  powerbi_include_hidden: false,
  sql_dialect: 'databricks',
  sql_include_comments: true,
  sql_process_structures: true,
  dax_process_structures: true,
  result_as_answer: false,
};

const FORMAT_DISPLAY_NAMES: Record<ConversionFormat, string> = {
  'powerbi': 'Power BI',
  'yaml': 'YAML',
  'dax': 'DAX',
  'sql': 'SQL',
  'uc_metrics': 'UC Metrics',
  'tableau': 'Tableau',
  'excel': 'Excel'
};

/** Convert a format code to its display name. */
export const getFormatDisplayName = (format: ConversionFormat): string =>
  FORMAT_DISPLAY_NAMES[format] || format;

/** "Power BI → DAX": the name of a job created from the form. */
export const conversionJobName = (config: MeasureConversionConfig): string =>
  `${getFormatDisplayName(config.inbound_connector)} → ${getFormatDisplayName(config.outbound_format)}`;

/** "Power BI to DAX conversion": the description of a saved configuration. */
export const conversionDescription = (config: MeasureConversionConfig): string =>
  `${getFormatDisplayName(config.inbound_connector)} to ${getFormatDisplayName(config.outbound_format)} conversion`;

function powerBIError(config: MeasureConversionConfig, oauth: OAuthSession): string | undefined {
  if (!config.powerbi_semantic_model_id || !config.powerbi_group_id) {
    return 'Power BI requires: Dataset ID and Workspace ID';
  }

  // Validate based on auth method
  const authMethod = config.powerbi_auth_method || 'service_principal';
  if (authMethod === 'service_principal') {
    if (!config.powerbi_tenant_id || !config.powerbi_client_id || !config.powerbi_client_secret) {
      return 'Service Principal authentication requires: Tenant ID, Client ID, and Client Secret';
    }
    return undefined;
  }
  if (authMethod === 'user_oauth') {
    // Accept either: OAuth sign-in, or manually pasted access token
    const hasOAuthToken = oauth.isAuthenticated || oauth.accessToken;
    const hasManualToken = config.powerbi_access_token;
    if (!hasOAuthToken && !hasManualToken) {
      return 'Please either sign in with Microsoft or paste an access token';
    }
  }
  return undefined;
}

/** Why the config cannot run yet, or undefined when it can. */
export function validateConversionConfig(
  config: MeasureConversionConfig,
  oauth: OAuthSession,
): string | undefined {
  if (config.inbound_connector === 'powerbi') {
    return powerBIError(config, oauth);
  }
  if (config.inbound_connector === 'yaml' && !config.yaml_content && !config.yaml_file_path) {
    return 'YAML requires either content or file path';
  }
  return undefined;
}

/** The config sent for a run: with User OAuth, the token is set and the SPN fields dropped. */
export function buildRunConfig(
  config: MeasureConversionConfig,
  oauthAccessToken: string | null,
): MeasureConversionConfig {
  const finalConfig = { ...config };
  if (config.inbound_connector === 'powerbi' && config.powerbi_auth_method === 'user_oauth') {
    // Prefer OAuth token if authenticated, otherwise use manually pasted token
    if (oauthAccessToken) {
      finalConfig.powerbi_access_token = oauthAccessToken;
    }
    // Clear SPN credentials when using OAuth (token is already set)
    delete finalConfig.powerbi_tenant_id;
    delete finalConfig.powerbi_client_id;
    delete finalConfig.powerbi_client_secret;
    delete finalConfig.powerbi_oauth_client_id; // Don't send OAuth client ID to backend
  }
  return finalConfig;
}

interface RequestError {
  response?: { data?: { detail?: string } };
  message?: string;
}

/** The server's `detail`, else the error message, else `fallback`. */
export const requestErrorMessage = (err: unknown, fallback: string): string => {
  const failure = err as RequestError;
  return failure.response?.data?.detail || failure.message || fallback;
};
