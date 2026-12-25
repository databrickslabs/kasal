import { describe, it, expect } from 'vitest';

import type { Models } from '../../../../../types/config/models';
import {
  acceptsParam,
  filterModels,
  numberInputValue,
  onlyGloballyEnabled,
  parseFieldInput,
  saveErrors,
  uniqueProviders,
  withFieldError,
} from './modelConfigModel';

describe('parseFieldInput', () => {
  it('parses temperature and flags values outside 0..2', () => {
    expect(parseFieldInput('temperature', '1.5')).toEqual({ value: 1.5, error: null });
    expect(parseFieldInput('temperature', '3')).toEqual({ value: 3, error: 'Must be between 0 and 2' });
    expect(parseFieldInput('temperature', 'x').error).toBe('Must be between 0 and 2');
  });

  it('parses token counts and flags non-positive ones', () => {
    expect(parseFieldInput('context_window', '2048')).toEqual({ value: 2048, error: null });
    expect(parseFieldInput('max_output_tokens', '0')).toEqual({ value: 0, error: 'Must be a positive number' });
  });

  it('requires key and name, and leaves other fields and empty numbers unchecked', () => {
    expect(parseFieldInput('key', '')).toEqual({ value: '', error: 'This field is required' });
    expect(parseFieldInput('name', 'gpt')).toEqual({ value: 'gpt', error: null });
    expect(parseFieldInput('temperature', '')).toEqual({ value: '', error: undefined });
    expect(parseFieldInput('provider', 'openai')).toEqual({ value: 'openai', error: undefined });
  });
});

describe('withFieldError', () => {
  it('sets or removes a field without touching the others', () => {
    expect(withFieldError({ a: 'x' }, 'b', 'y')).toEqual({ a: 'x', b: 'y' });
    expect(withFieldError({ a: 'x', b: 'y' }, 'b', null)).toEqual({ a: 'x' });
  });
});

describe('saveErrors', () => {
  it('reports a missing key and name and a malformed endpoint', () => {
    expect(saveErrors({ key: '', name: '', params: { api_base: 'nope' } })).toEqual({
      key: 'Key is required',
      name: 'Name is required',
      api_base: 'Enter a full URL, e.g. https://vllm.example.com/v1',
    });
    expect(saveErrors({ key: 'k', name: 'n', params: { api_base: 'https://example.com/v1' } })).toEqual({});
  });
});

describe('acceptsParam / numberInputValue', () => {
  it('accepts a parameter unless the model refuses it', () => {
    expect(acceptsParam({ key: 'k', name: 'n', refused_params: ['temperature'] }, 'temperature')).toBe(false);
    expect(acceptsParam({ key: 'k', name: 'n' }, 'temperature')).toBe(true);
    expect(acceptsParam(null, 'temperature')).toBe(true);
  });

  it('shows an unset number as empty', () => {
    expect(numberInputValue(undefined)).toBe('');
    expect(numberInputValue(0)).toBe(0);
  });
});

describe('table rows', () => {
  const models: Models = {
    b: { name: 'Beta', provider: 'openai', enabled: true },
    a: { name: 'Alpha', provider: 'databricks', enabled: false },
    c: { name: 'Gamma', enabled: true },
  };

  it('keeps only workspace models enabled globally', () => {
    const globals: Models = { a: { name: 'Alpha', enabled: true }, b: { name: 'Beta', enabled: false } };
    expect(Object.keys(onlyGloballyEnabled(models, globals))).toEqual(['a']);
  });

  it('lists distinct providers in order', () => {
    expect(uniqueProviders(models)).toEqual(['databricks', 'openai']);
  });

  it('filters by search and, in the global view only, by provider, sorted by name', () => {
    expect(filterModels(models, '', false, 'openai').map(([k]) => k)).toEqual(['a', 'b', 'c']);
    expect(filterModels(models, '', true, 'openai').map(([k]) => k)).toEqual(['b']);
    expect(filterModels(models, 'GAM', true, 'all').map(([k]) => k)).toEqual(['c']);
  });
});
