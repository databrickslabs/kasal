import { beforeEach, describe, expect, it, vi } from 'vitest';
import { CrewService } from './CrewService';
import type { CrewSaveData } from '../../types/workflow/crew';

const api = vi.hoisted(() => ({ get: vi.fn(), post: vi.fn(), put: vi.fn() }));
vi.mock('../../shared/api/client', () => ({ apiClient: api }));

const crew: CrewSaveData = {
  name: 'News', edges: [],
  nodes: [{ id: 'agent-42', type: 'agentNode', position: { x: 0, y: 0 }, data: { label: 'Researcher', agentId: undefined } }],
};

const axiosError = (status: number, data: unknown, requestBody: unknown) =>
  Object.assign(new Error(`HTTP ${status}`), {
    isAxiosError: true,
    response: { status, data },
    config: { url: '/crews', method: 'post', data: requestBody },
  });

beforeEach(() => {
  vi.clearAllMocks();
  vi.spyOn(console, 'log').mockImplementation(() => undefined);
  vi.spyOn(console, 'error').mockImplementation(() => undefined);
});

describe('saveCrew / updateCrew', () => {
  it('sends the ids it derives and returns the saved crew', async () => {
    api.post.mockResolvedValue({ data: { id: 5, name: 'News', agent_ids: ['42'], task_ids: [] } });
    const saved = await CrewService.saveCrew(crew);
    expect(api.post).toHaveBeenCalledWith('/crews', expect.objectContaining({ agent_ids: ['42'], task_ids: [] }));
    expect(saved).toMatchObject({ id: '5', name: 'News' });
    // Regression: an unset agentId was stored as the text "undefined".
    expect(JSON.stringify(api.post.mock.calls[0][1])).not.toContain('"undefined"');
  });

  // Regression: the error log parsed the request body with a bare JSON.parse and
  // read `.detail` off a null body; either one threw from inside the catch and
  // replaced the server's error (and its 409 status) with a TypeError/SyntaxError.
  it.each([
    ['a request body that is not JSON', 409, { detail: 'exists' }, 'not json'],
    ['an empty error body', 500, null, '{"name":"News"}'],
  ])('rethrows the server error itself on %s', async (_label, status, body, requestBody) => {
    const error = axiosError(status, body, requestBody);
    api.post.mockRejectedValue(error);
    await expect(CrewService.saveCrew(crew)).rejects.toBe(error);
    api.put.mockRejectedValue(error);
    await expect(CrewService.updateCrew('c1', crew)).rejects.toBe(error);
  });

  it('logs the request that failed, parsed when it is JSON', async () => {
    api.post.mockRejectedValue(axiosError(422, { detail: ['bad'] }, '{"name":"News"}'));
    await expect(CrewService.saveCrew(crew)).rejects.toThrow('HTTP 422');
    expect(console.error).toHaveBeenCalledWith('Request data that caused error:', expect.objectContaining({ rawData: { name: 'News' } }));
  });
});

describe('getTasks', () => {
  it('collects the tasks of the crew and returns [] when the read fails', async () => {
    api.get.mockResolvedValueOnce({ data: { nodes: [{ id: 'n', type: 'taskNode', data: { label: 'Write', taskId: 't1' } }] } });
    expect(await CrewService.getTasks('crew-1')).toEqual([
      expect.objectContaining({ id: 't1', name: 'Write', agent_id: 'crew-1' }),
    ]);
    api.get.mockRejectedValueOnce(new Error('down'));
    expect(await CrewService.getTasks('crew-1')).toEqual([]);
  });
});
