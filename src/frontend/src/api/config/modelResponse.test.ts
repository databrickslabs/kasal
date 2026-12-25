import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { AxiosResponse } from 'axios';
import {
  apiModelFromEntry,
  convertApiResponseToModels,
  enabledOnly,
  extractModelsFromResponse,
  modelWriteBody,
} from './modelResponse';
import { getDefaultModel } from '../../config/defaultModel';

const respond = (data: unknown) => ({ data }) as AxiosResponse;
const model = (key: string, extra: Record<string, unknown> = {}) => ({ id: 1, key, name: key, created_at: 'c', updated_at: 'u', ...extra });

beforeEach(() => {
  vi.spyOn(console, 'warn').mockImplementation(() => undefined);
  vi.spyOn(console, 'error').mockImplementation(() => undefined);
});

describe('extractModelsFromResponse', () => {
  it('reads the list, array and results shapes', () => {
    expect(extractModelsFromResponse(respond({ models: [model('a')], count: 1 }))).toEqual([model('a')]);
    expect(extractModelsFromResponse(respond({ models: [], count: 0 }))).toEqual([]);
    expect(extractModelsFromResponse(respond([model('b')]))).toEqual([model('b')]);
    expect(extractModelsFromResponse(respond({ results: [model('c')] }))).toEqual([model('c')]);
  });

  it('reads a keyed object, skipping paging metadata and non-models', () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    vi.setSystemTime(new Date('2026-12-25T00:00:00Z'));
    const out = extractModelsFromResponse(respond({
      count: 2, page: { name: 'not a model' }, junk: 5,
      m1: { name: 'One', temperature: '0.5', thinking_budget_tokens: null, allowed_efforts: [1], params: 'str', enabled: 0 },
      m2: { key: 'k2', id: '9', name: 'Two', thinking_mode: 'adaptive', reasoning_effort: 'high', params: { p: 1 }, returns_thinking_text: 1 },
    }));
    vi.useRealTimers();
    expect(out).toEqual([
      {
        id: 0, key: 'm1', name: 'One', provider: undefined, temperature: 0.5, context_window: undefined,
        max_output_tokens: undefined, extended_thinking: undefined, thinking_mode: null, thinking_budget_tokens: null,
        reasoning_effort: null, allowed_efforts: ['1'], refused_params: [], returns_thinking_text: false, params: null,
        enabled: false, created_at: '2026-12-25T00:00:00.000Z', updated_at: '2026-12-25T00:00:00.000Z',
      },
      expect.objectContaining({ id: 9, key: 'k2', thinking_mode: 'adaptive', reasoning_effort: 'high', params: { p: 1 }, returns_thinking_text: true, enabled: true }),
    ]);
  });

  it('falls back to a placeholder for the default model when nothing is recognised', () => {
    for (const data of [{}, { only: 'text' }, 'text']) {
      const [placeholder] = extractModelsFromResponse(respond(data));
      expect(placeholder).toMatchObject({ key: getDefaultModel(), name: getDefaultModel(), enabled: true });
    }
    expect(extractModelsFromResponse(respond(null))).toEqual([]);
  });

  it('reports an unreadable entry and still returns the placeholder', () => {
    const [placeholder] = extractModelsFromResponse(respond({ bad: { name: 'N', temperature: Symbol('x') } }));
    expect(console.error).toHaveBeenCalledWith('Error extracting models from response:', expect.any(TypeError));
    expect(placeholder.key).toBe(getDefaultModel());
  });
});

describe('convertApiResponseToModels', () => {
  it('carries every capability field and skips entries without a key or name', () => {
    const fallback = {};
    const out = convertApiResponseToModels([
      model('a', { supports_reasoning_effort: true, thinking_mode: 'manual', allowed_efforts: ['low'], enabled: false }),
      model('', { name: 'nokey' }),
    ] as never, fallback);
    expect(out).toEqual({
      a: {
        name: 'a', provider: undefined, temperature: undefined, context_window: undefined, max_output_tokens: undefined,
        extended_thinking: undefined, supports_reasoning_effort: true, thinking_mode: 'manual', thinking_budget_tokens: null,
        reasoning_effort: null, allowed_efforts: ['low'], refused_params: [], returns_thinking_text: false, params: null,
        enabled: false,
      },
    });
    expect(convertApiResponseToModels([], fallback)).toBe(fallback);
    expect(convertApiResponseToModels([model('', { name: '' })] as never, fallback)).toBe(fallback);
  });
});

describe('enabledOnly and modelWriteBody', () => {
  it('filters to the enabled models', () => {
    expect(enabledOnly({ a: { name: 'A', enabled: true }, b: { name: 'B', enabled: false } } as never)).toEqual({ a: { name: 'A', enabled: true } });
  });

  it('builds the write body with the enabled value it is given', () => {
    expect(modelWriteBody('k', { name: 'K', provider: 'p', params: null } as never, true)).toEqual({
      key: 'k', name: 'K', provider: 'p', temperature: undefined, context_window: undefined, max_output_tokens: undefined,
      extended_thinking: undefined, params: undefined, enabled: true,
    });
  });
});

describe('apiModelFromEntry', () => {
  it('uses the entry key when the model has none', () => {
    expect(apiModelFromEntry('entry', { name: 'N' })).toMatchObject({ key: 'entry', id: 0, name: 'N' });
  });
});
