import { describe, it, expect } from 'vitest';

import type { MCPServerConfig } from '../../../../../types/config/mcp';
import {
  DEFAULT_MCP_CONFIG,
  connectionTestDisabled,
  errorMessage,
  savePayload,
  sortServersByName,
  usesApiKey,
} from './mcpConfigModel';

const server = (overrides: Partial<MCPServerConfig> = {}): MCPServerConfig => ({
  ...DEFAULT_MCP_CONFIG,
  id: '1',
  server_url: 'https://example.com/mcp',
  api_key: 'key',
  ...overrides,
});

describe('usesApiKey', () => {
  it('is true for a streamable server with API-key auth or no auth type', () => {
    expect(usesApiKey(server())).toBe(true);
    expect(usesApiKey(server({ auth_type: undefined }))).toBe(true);
  });

  it('is false for Databricks App auth and for non-streamable servers', () => {
    expect(usesApiKey(server({ auth_type: 'databricks_spn' }))).toBe(false);
    expect(usesApiKey(server({ auth_type: 'databricks_obo' }))).toBe(false);
    expect(usesApiKey(server({ server_type: 'sse' }))).toBe(false);
  });
});

describe('connectionTestDisabled', () => {
  it('is disabled while a test runs or without a URL', () => {
    expect(connectionTestDisabled(server(), true)).toBe(true);
    expect(connectionTestDisabled(server({ server_url: '  ' }), false)).toBe(true);
  });

  it('needs a key only when the server authenticates with one', () => {
    expect(connectionTestDisabled(server({ api_key: ' ' }), false)).toBe(true);
    expect(connectionTestDisabled(server({ api_key: '', auth_type: 'databricks_spn' }), false)).toBe(false);
    expect(connectionTestDisabled(server(), false)).toBe(false);
  });
});

describe('savePayload', () => {
  it('returns a copy carrying every field of the edited server', () => {
    const edited = server({ api_key: 'new-key' });
    const payload = savePayload(edited, false, 'other');
    expect(payload).toEqual(edited);
    expect(payload).not.toBe(edited);
    expect(savePayload(edited, true, 'new-key')).toEqual(edited);
  });

  it('blanks an unchanged API key on update so the backend keeps the stored key', () => {
    const edited = server({ api_key: 'same' });
    const payload = savePayload(edited, false, 'same');
    expect(payload).toEqual({ ...edited, api_key: '' });
    // the edited server itself is not mutated
    expect(edited.api_key).toBe('same');
  });

  it('keeps the API key when it was changed or the server is new', () => {
    const edited = server({ api_key: 'same' });
    expect(savePayload(edited, false, 'old').api_key).toBe('same');
    expect(savePayload(edited, true, 'same').api_key).toBe('same');
  });
});

describe('sortServersByName', () => {
  it('sorts a copy by name and leaves the input order alone', () => {
    const input = [server({ id: 'b', name: 'Beta' }), server({ id: 'a', name: 'Alpha' })];
    expect(sortServersByName(input).map(s => s.id)).toEqual(['a', 'b']);
    expect(input.map(s => s.id)).toEqual(['b', 'a']);
  });
});

describe('errorMessage', () => {
  it('uses the Error message, else the fallback', () => {
    expect(errorMessage(new Error('boom'), 'fallback')).toBe('boom');
    expect(errorMessage('nope', 'fallback')).toBe('fallback');
  });
});
