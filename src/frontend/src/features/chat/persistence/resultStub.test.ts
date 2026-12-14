/**
 * A session list stubs a large generation_result (result_preview_chars). These
 * tests cover the client side of that contract: the stub is recognised, the
 * full message is read once on demand, and a stub is never written back over
 * the stored row.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';

const mockGet = vi.fn();
const mockPut = vi.fn();

vi.mock('../api/client', () => ({
  getClient: () => ({ get: mockGet, post: vi.fn(), put: mockPut, delete: vi.fn() }),
}));
vi.mock('./legacySessionDb', () => ({
  initDb: vi.fn(async () => undefined),
  listSessions: vi.fn(async () => []),
  getSessionMessages: vi.fn(async () => []),
}));

import * as api from './sessionApi';
import { toMessage } from './messageCodec';
import { mergePersistedExtras, __clearRememberedExtras } from '../../../app/sessions/sessionStore';

const stubWire = {
  id: 'm1',
  session_id: 's1',
  message_type: 'assistant',
  content: '',
  timestamp: '2026-01-01T00:00:00',
  generation_result: { __chatmode: { resultType: 'a2ui', executionId: 'job-1' } },
  generation_result_truncated: true,
  generation_result_length: 1_200_000,
};

beforeEach(() => {
  vi.clearAllMocks();
  __clearRememberedExtras();
});

describe('generation_result stubs', () => {
  it('maps a stubbed row to a card with no surface, flagged with its size', () => {
    const m = toMessage(stubWire);
    expect(m.resultType).toBe('a2ui');
    expect(m.executionId).toBe('job-1');
    expect(m.resultData).toBeUndefined();
    expect(m.resultTruncated).toBe(true);
    expect(m.resultLength).toBe(1_200_000);
  });

  it('a whole row carries no stub flag', () => {
    const m = toMessage({ ...stubWire, generation_result_truncated: false, generation_result_length: null });
    expect(m.resultTruncated).toBeUndefined();
  });

  it('never writes a stub envelope back over the stored result', async () => {
    mockPut.mockResolvedValue({ data: {} });
    const stub = toMessage(stubWire);
    // A later partial update (e.g. a content edit) merged with the stub.
    const merged = mergePersistedExtras({ content: 'edited' }, stub, stub.id);

    expect(merged.resultData).toBeUndefined();
    await api.updateMessageInSession('s1', 'm1', merged);

    expect(mockPut).toHaveBeenCalledTimes(1);
    const payload = mockPut.mock.calls[0][1];
    expect(payload).toEqual({ content: 'edited' });
    expect(payload).not.toHaveProperty('generation_result');
  });

  it('writes the envelope once an update brings a real surface', async () => {
    mockPut.mockResolvedValue({ data: {} });
    const stub = toMessage(stubWire);
    const merged = mergePersistedExtras({ resultData: { root: 'r' } }, stub, stub.id);
    await api.updateMessageInSession('s1', 'm1', merged);
    expect(mockPut.mock.calls[0][1].generation_result.__chatmode).toEqual({
      resultType: 'a2ui',
      resultData: { root: 'r' },
      executionId: 'job-1',
    });
  });

  it('shares one in-flight full read between concurrent callers', async () => {
    let settle: (v: unknown) => void = () => {};
    mockGet.mockImplementation(() => new Promise((r) => { settle = r; }));
    const a = api.getFullSessionMessage('m1');
    const b = api.getFullSessionMessage('m1');
    settle({ data: { ...stubWire, generation_result: { __chatmode: { resultType: 'a2ui', resultData: { root: 'r' } } }, generation_result_truncated: false } });
    const [fa, fb] = await Promise.all([a, b]);
    expect(mockGet).toHaveBeenCalledTimes(1);
    expect(fa.resultData).toEqual({ root: 'r' });
    expect(fb).toBe(fa);
    // Settled reads are not cached: a later "Show" reads again.
    mockGet.mockResolvedValue({ data: stubWire });
    await api.getFullSessionMessage('m1');
    expect(mockGet).toHaveBeenCalledTimes(2);
  });
});
