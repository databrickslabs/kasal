import { describe, it, expect } from 'vitest';
import {
  isPlaceholder,
  withAuthMethod,
  withMode,
  servicePrincipalFields,
  unityCatalogTargetFields,
  type PowerBIModeRules
} from './powerbiConfigModel';

const RULES: PowerBIModeRules = {
  placeholders: ['workspace_id', 'dataset_id', 'target_catalog'],
  dynamicDefaults: (value) => ({ include_hidden: value.include_hidden || false }),
  staticResets: { workspace_id: '', dataset_id: '', target_catalog: 'main' },
};

describe('isPlaceholder', () => {
  it.each([
    ['{workspace_id}', true],
    ['{a_b}', true],
    ['workspace', false],
    ['{Workspace}', false],
    ['', false],
    [undefined, false],
    [true, false],
  ])('%s -> %s', (val, expected) => {
    expect(isPlaceholder(val)).toBe(expected);
  });
});

describe('withAuthMethod', () => {
  const creds = {
    tenant_id: 't', client_id: 'c', client_secret: 's', username: 'u', password: 'p', access_token: 'a',
  };

  it('clears every non-OAuth credential and carries the signed-in token for user_oauth', () => {
    expect(withAuthMethod(creds, 'user_oauth', 'AT')).toStrictEqual({
      tenant_id: undefined, client_id: undefined, client_secret: undefined,
      username: undefined, password: undefined, access_token: 'AT', auth_method: 'user_oauth',
    });
  });

  it('keeps a pasted token for user_oauth when nobody is signed in', () => {
    expect(withAuthMethod(creds, 'user_oauth', null).access_token).toBe('a');
  });

  it('clears the token and service-account fields for service_principal', () => {
    expect(withAuthMethod(creds, 'service_principal', 'AT')).toStrictEqual({
      ...creds, access_token: undefined, username: undefined, password: undefined, auth_method: 'service_principal',
    });
  });

  it('clears the token and client secret for service_account', () => {
    expect(withAuthMethod(creds, 'service_account', 'AT')).toStrictEqual({
      ...creds, access_token: undefined, client_secret: undefined, auth_method: 'service_account',
    });
  });
});

describe('withMode', () => {
  it('sets placeholders, then the kept static values, in dynamic mode', () => {
    const result = withMode({ workspace_id: 'w' }, 'dynamic', RULES);
    expect(result).toStrictEqual({
      workspace_id: '{workspace_id}', mode: 'dynamic', dataset_id: '{dataset_id}',
      target_catalog: '{target_catalog}', include_hidden: false,
    });
    expect(Object.keys(result)).toEqual(['workspace_id', 'mode', 'dataset_id', 'target_catalog', 'include_hidden']);
  });

  it('resets only fields that still hold a placeholder in static mode', () => {
    const value = { mode: 'dynamic', workspace_id: '{workspace_id}', dataset_id: 'real', target_catalog: '{target_catalog}' };
    expect(withMode(value, 'static', RULES)).toStrictEqual({
      mode: 'static', workspace_id: '', dataset_id: 'real', target_catalog: 'main',
    });
  });

  it('leaves values alone in static mode when the tool has no resets', () => {
    const value = { workspace_id: '{workspace_id}' };
    expect(withMode(value, 'static', { placeholders: [] })).toStrictEqual({ workspace_id: '{workspace_id}', mode: 'static' });
  });
});

describe('field specs', () => {
  it('builds the service principal fields around the client helper text', () => {
    expect(servicePrincipalFields('needs X').map((spec) => [spec.field, spec.helperText])).toEqual([
      ['tenant_id', 'Azure AD tenant ID'],
      ['client_id', 'needs X'],
      ['client_secret', 'Client secret for service principal'],
    ]);
  });

  it('names the Unity Catalog output and defaults to main.default', () => {
    expect(unityCatalogTargetFields('views').map((spec) => [spec.helperText, spec.fallback])).toEqual([
      ['Unity Catalog catalog name for views', 'main'],
      ['Unity Catalog schema name for views', 'default'],
    ]);
  });
});
