import { vi, beforeEach, describe, it, expect } from 'vitest';
import { ModelService } from './ModelService';
import { apiClient } from '../../shared/api/client';

vi.mock('../../shared/api/client', () => ({
  apiClient: {
    get: vi.fn(),
    post: vi.fn(),
    put: vi.fn(),
    delete: vi.fn(),
    patch: vi.fn(),
  },
  config: {
    apiUrl: 'http://localhost:8000/api/v1',
  },
}));

const apiModel = (key: string, supports_reasoning_effort: boolean) => ({
  id: 1,
  key,
  name: key,
  provider: 'openai',
  temperature: 0.7,
  context_window: 400000,
  max_output_tokens: 32000,
  extended_thinking: false,
  enabled: true,
  supports_reasoning_effort,
  created_at: '2026-07-25T00:00:00',
  updated_at: '2026-07-25T00:00:00',
});

describe('ModelService', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    ModelService.getInstance().clearCaches();
  });

  // Regression: supports_reasoning_effort is derived server-side from the same
  // allow-list the engine uses. It was dropped by convertApiResponseToModels, so
  // the Reasoning Effort control read it as undefined and told the user their
  // GPT-5 model "has no reasoning budget" while the engine happily applied one.
  it('carries supports_reasoning_effort through to the model map', async () => {
    const models = [
      apiModel('gpt-5.6-terra', true),
      apiModel('Qwen3-Coder-30B-A3B-Instruct', false),
    ];
    // First call: initializeModelsIfNeeded probes /models; second: /models/enabled.
    (apiClient.get as ReturnType<typeof vi.fn>).mockResolvedValue({
      data: { models, count: models.length },
    });

    const result = await ModelService.getInstance().getEnabledModels();

    expect(result['gpt-5.6-terra'].supports_reasoning_effort).toBe(true);
    expect(result['Qwen3-Coder-30B-A3B-Instruct'].supports_reasoning_effort).toBe(false);
  });

  it('treats a missing supports_reasoning_effort as unsupported', async () => {
    const legacy = { ...apiModel('gpt-4o', false) } as Record<string, unknown>;
    delete legacy.supports_reasoning_effort;
    (apiClient.get as ReturnType<typeof vi.fn>).mockResolvedValue({
      data: { models: [legacy], count: 1 },
    });

    const result = await ModelService.getInstance().getEnabledModels();

    expect(result['gpt-4o'].supports_reasoning_effort).toBe(false);
  });
});

const resetModelService = () => {
  vi.clearAllMocks();
  vi.restoreAllMocks();
  ModelService.getInstance().clearCaches();
};

describe('getEnabledModels fallbacks', () => {
  beforeEach(resetModelService);
  const get = apiClient.get as ReturnType<typeof vi.fn>;

  it('filters the full list when /models/enabled has none', async () => {
    get.mockImplementation((url: string) => Promise.resolve({
      data: url === '/models/enabled'
        ? { models: [] }
        : { models: [apiModel('on', false), { ...apiModel('off', false), enabled: false }] },
    }));
    const result = await ModelService.getInstance().getEnabledModels();
    expect(Object.keys(result)).toEqual(['on']);
    expect(ModelService.getInstance().getActiveModelsSync()).toBe(result);
  });

  it('filters the full list when /models/enabled fails, and caches nothing extra', async () => {
    get.mockImplementation((url: string) => (url === '/models/enabled'
      ? Promise.reject(new Error('down'))
      : Promise.resolve({ data: { models: [apiModel('on', false)] } })));
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    expect(Object.keys(await ModelService.getInstance().getEnabledModels())).toEqual(['on']);
  });

  it('ends with the static defaults when every read fails', async () => {
    get.mockRejectedValue(new Error('down'));
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    expect(await ModelService.getInstance().getEnabledModels()).toEqual({});
  });
});

describe('deleteModel', () => {
  beforeEach(resetModelService);
  const get = apiClient.get as ReturnType<typeof vi.fn>;
  const del = apiClient.delete as ReturnType<typeof vi.fn>;

  it('drops the model locally when the server confirms the delete', async () => {
    get.mockResolvedValue({ data: { models: [apiModel('a', false), apiModel('b', false)] } });
    del.mockResolvedValue({ status: 204, data: null });
    const result = await ModelService.getInstance().deleteModel('a');
    expect(Object.keys(result)).toEqual(['b']);
    expect(del).toHaveBeenCalledWith('/models/a');
  });

  it('re-reads the list on an unexpected status, and skips a model that is not there', async () => {
    get.mockResolvedValue({ data: { models: [apiModel('a', false)] } });
    del.mockResolvedValue({ status: 202, data: null });
    vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    expect(Object.keys(await ModelService.getInstance().deleteModel('a'))).toEqual(['a']);
    expect(console.warn).toHaveBeenCalledWith(expect.stringContaining('still exists after deletion'), expect.anything());

    del.mockClear();
    await ModelService.getInstance().deleteModel('missing');
    expect(del).not.toHaveBeenCalled();
  });

  it('rethrows a failed delete', async () => {
    get.mockResolvedValue({ data: { models: [apiModel('a', false)] } });
    const error = Object.assign(new Error('nope'), { isAxiosError: true, request: {}, config: {} });
    del.mockRejectedValue(error);
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    await expect(ModelService.getInstance().deleteModel('a')).rejects.toBe(error);
    expect(console.error).toHaveBeenCalledWith('[ModelService.deleteModel] No response received:', {});
  });
});

describe('writes', () => {
  beforeEach(resetModelService);
  it('creates a model the PUT does not find', async () => {
    (apiClient.put as ReturnType<typeof vi.fn>).mockRejectedValue({ response: { status: 404 } });
    (apiClient.post as ReturnType<typeof vi.fn>).mockResolvedValue({ data: {} });
    (apiClient.get as ReturnType<typeof vi.fn>).mockResolvedValue({ data: { models: [apiModel('k', false)] } });
    await ModelService.getInstance().saveModels({ k: { name: 'K', enabled: false } } as never);
    expect(apiClient.post).toHaveBeenCalledWith('/models', expect.objectContaining({ key: 'k', name: 'K', enabled: false }));
  });

  it('caches what enable-all returns', async () => {
    (apiClient.post as ReturnType<typeof vi.fn>).mockResolvedValue({ data: { models: [apiModel('k', false)] } });
    const models = await ModelService.getInstance().enableAllModels();
    expect(Object.keys(models)).toEqual(['k']);
  });
});
