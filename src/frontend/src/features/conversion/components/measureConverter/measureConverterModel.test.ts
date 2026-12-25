import { describe, it, expect } from 'vitest';
import type { MeasureConversionConfig } from '../../../../types/config/converter';
import {
  DEFAULT_MEASURE_CONVERSION_CONFIG,
  buildRunConfig,
  conversionDescription,
  conversionJobName,
  getFormatDisplayName,
  requestErrorMessage,
  validateConversionConfig
} from './measureConverterModel';

const NO_OAUTH = { isAuthenticated: false, accessToken: null };
const powerBI = (patch: Partial<MeasureConversionConfig> = {}): MeasureConversionConfig => ({
  ...DEFAULT_MEASURE_CONVERSION_CONFIG,
  powerbi_semantic_model_id: 'ds',
  powerbi_group_id: 'ws',
  ...patch,
});

describe('validateConversionConfig', () => {
  it('requires the Power BI dataset and workspace', () => {
    expect(validateConversionConfig(DEFAULT_MEASURE_CONVERSION_CONFIG, NO_OAUTH)).toBe(
      'Power BI requires: Dataset ID and Workspace ID',
    );
  });

  it('requires every service principal credential', () => {
    expect(validateConversionConfig(powerBI({ powerbi_tenant_id: 't', powerbi_client_id: 'c' }), NO_OAUTH)).toBe(
      'Service Principal authentication requires: Tenant ID, Client ID, and Client Secret',
    );
    expect(
      validateConversionConfig(
        powerBI({ powerbi_tenant_id: 't', powerbi_client_id: 'c', powerbi_client_secret: 's' }),
        NO_OAUTH,
      ),
    ).toBeUndefined();
  });

  it('defaults a missing auth method to service principal', () => {
    expect(validateConversionConfig(powerBI({ powerbi_auth_method: undefined }), NO_OAUTH)).toMatch(/^Service Principal/);
  });

  it('accepts User OAuth with a sign-in or a pasted token only', () => {
    const oauthConfig = powerBI({ powerbi_auth_method: 'user_oauth' });
    expect(validateConversionConfig(oauthConfig, NO_OAUTH)).toBe(
      'Please either sign in with Microsoft or paste an access token',
    );
    expect(validateConversionConfig(oauthConfig, { isAuthenticated: true, accessToken: null })).toBeUndefined();
    expect(validateConversionConfig(oauthConfig, { isAuthenticated: false, accessToken: 'AT' })).toBeUndefined();
    expect(validateConversionConfig({ ...oauthConfig, powerbi_access_token: 'p' }, NO_OAUTH)).toBeUndefined();
  });

  it('requires YAML content or a file path', () => {
    const yaml = { ...DEFAULT_MEASURE_CONVERSION_CONFIG, inbound_connector: 'yaml' as const };
    expect(validateConversionConfig(yaml, NO_OAUTH)).toBe('YAML requires either content or file path');
    expect(validateConversionConfig({ ...yaml, yaml_file_path: '/p' }, NO_OAUTH)).toBeUndefined();
  });
});

describe('buildRunConfig', () => {
  it('sets the OAuth token and drops the service principal fields for User OAuth', () => {
    const config = powerBI({
      powerbi_auth_method: 'user_oauth',
      powerbi_tenant_id: 't',
      powerbi_client_id: 'c',
      powerbi_client_secret: 's',
      powerbi_oauth_client_id: 'oc',
      powerbi_access_token: 'pasted',
    });
    const result = buildRunConfig(config, 'AT');
    expect(result.powerbi_access_token).toBe('AT');
    expect(result).not.toHaveProperty('powerbi_tenant_id');
    expect(result).not.toHaveProperty('powerbi_client_id');
    expect(result).not.toHaveProperty('powerbi_client_secret');
    expect(result).not.toHaveProperty('powerbi_oauth_client_id');
    expect(config.powerbi_tenant_id).toBe('t');
    expect(buildRunConfig(config, null).powerbi_access_token).toBe('pasted');
  });

  it('leaves a service principal config unchanged', () => {
    const config = powerBI({ powerbi_tenant_id: 't' });
    expect(buildRunConfig(config, 'AT')).toEqual(config);
  });
});

describe('names and errors', () => {
  it('names jobs and saved configurations by their formats', () => {
    const config = { ...DEFAULT_MEASURE_CONVERSION_CONFIG, outbound_format: 'uc_metrics' as const };
    expect(conversionJobName(config)).toBe('Power BI → UC Metrics');
    expect(conversionDescription(config)).toBe('Power BI to UC Metrics conversion');
    expect(getFormatDisplayName('yaml')).toBe('YAML');
  });

  it('prefers the server detail, then the error message, then the fallback', () => {
    expect(requestErrorMessage({ response: { data: { detail: 'd' } }, message: 'm' }, 'f')).toBe('d');
    expect(requestErrorMessage(new Error('m'), 'f')).toBe('m');
    expect(requestErrorMessage({}, 'f')).toBe('f');
  });
});
