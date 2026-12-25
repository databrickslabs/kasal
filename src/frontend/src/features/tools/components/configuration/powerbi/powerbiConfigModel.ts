/**
 * Config rules shared by the Power BI tool selectors (Hierarchies, Field
 * Parameters, Report References, DAX Executor).
 *
 * Every one of those tools stores a flat config with a static/dynamic mode and
 * one of three authentication methods. Switching either one rewrites the config
 * the same way in every tool; only the list of fields involved differs, so each
 * selector passes its own `PowerBIModeRules`.
 */

export type PowerBIAuthMethod = 'service_principal' | 'service_account' | 'user_oauth';

export type PowerBIConfigMode = 'static' | 'dynamic';

export type PowerBIConfigValue = Record<string, string | boolean | undefined>;

/** How a selector's config changes when the user flips static/dynamic mode. */
export interface PowerBIModeRules {
  /** Fields set to their `{field}` placeholder in dynamic mode, in this order. */
  placeholders: readonly string[];
  /** Static values kept in dynamic mode (output options), applied after the placeholders. */
  dynamicDefaults?: (value: PowerBIConfigValue) => PowerBIConfigValue;
  /** Field -> value it resets to in static mode, applied only while it still holds a placeholder. */
  staticResets?: Readonly<Record<string, string>>;
}

/** One text input of a selector form. */
export interface PowerBITextFieldSpec {
  field: string;
  label: string;
  helperText: string;
  required?: boolean;
  password?: boolean;
  /** Shown when the config has no value for the field. */
  fallback?: string;
}

/** Credentials each auth method does not use, cleared when the user switches to it. */
const CLEARED_ON_SWITCH: Readonly<Record<PowerBIAuthMethod, readonly string[]>> = {
  user_oauth: ['tenant_id', 'client_id', 'client_secret', 'username', 'password'],
  service_principal: ['access_token', 'username', 'password'],
  service_account: ['access_token', 'client_secret'],
};

/** Whether a value is an execution-input placeholder such as `{workspace_id}`. */
export const isPlaceholder = (val: string | boolean | undefined): boolean => {
  if (!val) return false;
  return /^\{[a-z_]+\}$/.test(String(val));
};

/** The config after switching to `method`: unused credentials cleared, the OAuth token carried over. */
export function withAuthMethod<T extends PowerBIConfigValue>(
  value: T,
  method: PowerBIAuthMethod,
  accessToken: string | null,
): T {
  const updated: PowerBIConfigValue = { ...value, auth_method: method };
  for (const field of CLEARED_ON_SWITCH[method]) {
    updated[field] = undefined;
  }
  if (method === 'user_oauth' && accessToken) {
    updated.access_token = accessToken;
  }
  return updated as T;
}

/** The config after switching to `mode`, following the selector's `rules`. */
export function withMode<T extends PowerBIConfigValue>(
  value: T,
  mode: PowerBIConfigMode,
  rules: PowerBIModeRules,
): T {
  const updated: PowerBIConfigValue = { ...value, mode };
  if (mode === 'dynamic') {
    for (const field of rules.placeholders) {
      updated[field] = `{${field}}`;
    }
    Object.assign(updated, rules.dynamicDefaults?.(value));
    return updated as T;
  }
  for (const [field, reset] of Object.entries(rules.staticResets ?? {})) {
    if (isPlaceholder(value[field])) updated[field] = reset;
  }
  return updated as T;
}

/** Service Principal credential fields; `clientHelper` says what the app registration needs. */
export const servicePrincipalFields = (clientHelper: string): PowerBITextFieldSpec[] => [
  { field: 'tenant_id', label: 'Tenant ID', helperText: 'Azure AD tenant ID', required: true },
  { field: 'client_id', label: 'Client ID', helperText: clientHelper, required: true },
  {
    field: 'client_secret',
    label: 'Client Secret',
    helperText: 'Client secret for service principal',
    required: true,
    password: true,
  },
];

/** Service Account (username + password) credential fields. */
export const SERVICE_ACCOUNT_FIELDS: readonly PowerBITextFieldSpec[] = [
  { field: 'tenant_id', label: 'Tenant ID', helperText: 'Azure AD tenant ID', required: true },
  {
    field: 'client_id',
    label: 'Client ID',
    helperText: 'Azure AD application Client ID (with delegated permissions)',
    required: true,
  },
  {
    field: 'username',
    label: 'Username (UPN)',
    helperText: 'Service account email/UPN (e.g., user@domain.com)',
    required: true,
  },
  {
    field: 'password',
    label: 'Password',
    helperText: 'Service account password',
    required: true,
    password: true,
  },
];

/** Workspace + semantic model fields; `datasetHelper` says what the tool reads from the model. */
export const semanticModelFields = (datasetHelper: string): PowerBITextFieldSpec[] => [
  {
    field: 'workspace_id',
    label: 'Workspace ID',
    helperText: 'Power BI/Fabric workspace ID containing the semantic model',
    required: true,
  },
  {
    field: 'dataset_id',
    label: 'Dataset ID (Semantic Model ID)',
    helperText: datasetHelper,
    required: true,
  },
];

/** Unity Catalog target fields; `outputNoun` names what the tool writes there. */
export const unityCatalogTargetFields = (outputNoun: string): PowerBITextFieldSpec[] => [
  {
    field: 'target_catalog',
    label: 'Target Catalog',
    helperText: `Unity Catalog catalog name for ${outputNoun}`,
    fallback: 'main',
  },
  {
    field: 'target_schema',
    label: 'Target Schema',
    helperText: `Unity Catalog schema name for ${outputNoun}`,
    fallback: 'default',
  },
];
