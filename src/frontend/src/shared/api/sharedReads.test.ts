import { afterEach, describe, expect, it, vi } from 'vitest';
import { SHARED_READ_TTL_MS, clearSharedReads, forgetSharedReadsUnder, readShared } from './sharedReads';

const tab = vi.hoisted(() => ({ group: 'team-a' as string | null }));
vi.mock('./tabGroup', () => ({ getTabGroupId: () => tab.group }));

afterEach(() => { vi.useRealTimers(); tab.group = 'team-a'; clearSharedReads(); });

describe('readShared', () => {
  it('sends one request for callers inside the window and gives each a copy', async () => {
    const load = vi.fn(async () => ({ data: [{ id: 1 }] }));
    const [a, b] = await Promise.all([readShared('/crews', load), readShared('/crews', load)]);
    a.push({ id: 2 });
    const c = await readShared<Array<{ id: number }>>('/crews', load);
    expect(load).toHaveBeenCalledTimes(1);
    expect(b).toEqual([{ id: 1 }]);
    expect(c).toEqual([{ id: 1 }]);
  });

  it('asks again after the window', async () => {
    vi.useFakeTimers();
    const load = vi.fn(async () => ({ data: 1 }));
    await readShared('/models/enabled', load);
    vi.advanceTimersByTime(SHARED_READ_TTL_MS + 1);
    await readShared('/models/enabled', load);
    expect(load).toHaveBeenCalledTimes(2);
  });

  it('keeps teamspaces apart', async () => {
    const load = vi.fn(async () => ({ data: tab.group }));
    await expect(readShared('/crews', load)).resolves.toBe('team-a');
    tab.group = 'team-b';
    await expect(readShared('/crews', load)).resolves.toBe('team-b');
    expect(load).toHaveBeenCalledTimes(2);
  });

  it('never keeps a failure', async () => {
    const load = vi.fn()
      .mockRejectedValueOnce(new Error('503'))
      .mockResolvedValueOnce({ data: 'ok' });
    await expect(readShared('/tools/enabled', load)).rejects.toThrow('503');
    await expect(readShared('/tools/enabled', load)).resolves.toBe('ok');
  });

  it('drops the reads of a resource a write targets, and only those', async () => {
    const crews = vi.fn(async () => ({ data: 'crews' }));
    const tools = vi.fn(async () => ({ data: 'tools' }));
    await readShared('/crews', crews);
    await readShared('/tools/enabled', tools);
    forgetSharedReadsUnder('/crews/abc?overwrite=true');
    await readShared('/crews', crews);
    await readShared('/tools/enabled', tools);
    expect(crews).toHaveBeenCalledTimes(2);
    expect(tools).toHaveBeenCalledTimes(1);
  });
});
