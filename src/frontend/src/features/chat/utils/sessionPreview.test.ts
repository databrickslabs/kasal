import { describe, it, expect, beforeEach, vi } from 'vitest';
import { deriveSessionPreviews, resolvePendingPreview } from './sessionPreview';
import { getExecution } from '../api/executions';
import type { ChatMessage } from '../types/chat';

vi.mock('../api/executions', () => ({ getExecution: vi.fn() }));
const mockedGet = vi.mocked(getExecution);
const mockedFull = vi.fn();
const mockedHydrate = vi.fn();
vi.mock('../persistence/sessionApi', () => ({
  getFullSessionMessage: (id: string) => mockedFull(id),
}));
vi.mock('../../../app/sessions/sessionStore', () => ({
  useSessionStore: { getState: () => ({ hydrateMessage: mockedHydrate }) },
}));

// Minimal valid A2UI surface (the new shared shape).
const doc = {
  surfaceKind: 'document',
  root: 'root',
  components: [{ id: 'root', component: 'Text', text: 'Hi' }],
  dataModel: {},
};

const msg = (id: string, executionId?: string): ChatMessage => ({
  id,
  role: 'assistant',
  content: '',
  timestamp: new Date('2020-01-01'),
  ...(executionId ? { executionId } : {}),
});

// An A2UI card for a run whose surface is not on the message (a list stub).
const card = (id: string, executionId: string): ChatMessage => ({
  ...msg(id, executionId),
  resultType: 'a2ui',
});

beforeEach(() => {
  mockedGet.mockReset();
});

describe('deriveSessionPreviews', () => {
  it('derives the deliverable from a run by walking its execution result', async () => {
    // The backend stores the {text, a2ui} envelope — derive must extract the surface.
    mockedGet.mockResolvedValue({ id: 'job-1', result: { text: 'Hi', a2ui: doc } } as never);

    const { history, current } = await deriveSessionPreviews([msg('m1', 'job-1')]);

    expect(history).toHaveLength(1);
    expect(history[0].type).toBe('ui');
    // The stored data is the EXTRACTED surface, not the envelope.
    expect(JSON.parse(history[0].data)).toEqual(doc);
    expect(current).toEqual(history[0]);
  });

  it('caches results — repeated derivation does not refetch', async () => {
    mockedGet.mockResolvedValue({ id: 'job-cache', result: doc } as never);
    await deriveSessionPreviews([msg('m1', 'job-cache')]);
    await deriveSessionPreviews([msg('m1', 'job-cache')]);
    expect(mockedGet).toHaveBeenCalledTimes(1);
  });

  it('does not cache a failed fetch — the next derivation asks again', async () => {
    mockedGet.mockRejectedValueOnce(new Error('offline'));
    mockedGet.mockResolvedValueOnce({ id: 'job-retry', result: doc } as never);

    const first = await deriveSessionPreviews([msg('m1', 'job-retry')]);
    const second = await deriveSessionPreviews([msg('m1', 'job-retry')]);

    expect(first.history).toHaveLength(0);
    expect(second.history).toHaveLength(1);
    expect(mockedGet).toHaveBeenCalledTimes(2);
  });

  it('skips runs whose result has no A2UI surface', async () => {
    mockedGet.mockResolvedValue({ id: 'job-plain', result: { output: 'just text' } } as never);
    const { history, current } = await deriveSessionPreviews([msg('m1', 'job-plain')]);
    expect(history).toHaveLength(0);
    expect(current).toBeNull();
  });

  it('dedupes executionIds and ignores messages without one', async () => {
    mockedGet.mockResolvedValue({ id: 'job-d', result: doc } as never);
    await deriveSessionPreviews([msg('u', 'job-d'), msg('a'), msg('b', 'job-d')]);
    expect(mockedGet).toHaveBeenCalledTimes(1);
  });

  it('returns the latest run as current across multiple runs (history order)', async () => {
    const doc2 = {
      surfaceKind: 'document',
      root: 'root',
      components: [{ id: 'root', component: 'Text', text: 'Second' }],
      dataModel: {},
    };
    mockedGet.mockImplementation(
      async (id: string) => ({ id, result: id === 'j2' ? doc2 : doc } as never),
    );

    const { history, current } = await deriveSessionPreviews([
      card('m1', 'j1'),
      card('m2', 'j2'),
    ]);

    expect(history).toHaveLength(2);
    expect(current).toEqual(history[1]);
    expect(JSON.parse(current!.data)).toEqual(doc2);
    // The older run is a lazy reference, not downloaded.
    expect(history[0].pending).toEqual({ executionId: 'j1', messageId: 'm1' });
    expect(mockedGet).toHaveBeenCalledTimes(1);
  });

  it('tolerates a fetch failure (no preview, no throw)', async () => {
    mockedGet.mockRejectedValue(new Error('boom'));
    const { history, current } = await deriveSessionPreviews([msg('m1', 'job-err')]);
    expect(history).toHaveLength(0);
    expect(current).toBeNull();
  });

  it('prefers the surface persisted on the message (restyle theme survives) over execution.result', async () => {
    // Regression: a "Customize → Look" restyle is persisted on message.resultData
    // (with `theme`); the pristine execution.result has no theme. Session restore
    // must render the RESTYLED copy — and must not even need the fetch.
    const restyled = { ...doc, theme: { accent: '#ff0000', _pinned: true } };
    mockedGet.mockResolvedValue({ id: 'job-t', result: { text: 'Hi', a2ui: doc } } as never);

    const { history } = await deriveSessionPreviews([
      { ...msg('m1', 'job-t'), resultType: 'a2ui', resultData: restyled },
    ]);

    expect(history).toHaveLength(1);
    expect(JSON.parse(history[0].data).theme).toEqual({ accent: '#ff0000', _pinned: true });
    expect(mockedGet).not.toHaveBeenCalled();
  });

  it('keeps an a2ui card with NO run anchor (envelope clobbered by an old partial update)', async () => {
    // Regression (HAR-confirmed): a restyle PUT used to strip executionId from
    // the message envelope — the restyled deck must still surface as a preview.
    const restyled = { ...doc, theme: { accent: '#FF3621' } };
    const { history } = await deriveSessionPreviews([
      { ...msg('m1'), resultType: 'a2ui', resultData: restyled },
    ]);
    expect(history).toHaveLength(1);
    expect(JSON.parse(history[0].data).theme).toEqual({ accent: '#FF3621' });
    expect(history[0].sourceMessageId).toBe('m1');
    expect(mockedGet).not.toHaveBeenCalled();
  });

  it('never mistakes non-a2ui resultData (crew cards, traces) for a deliverable', async () => {
    mockedGet.mockResolvedValue({ id: 'job-c', result: doc } as never);
    const { history } = await deriveSessionPreviews([
      // crew card WITH a run anchor → derive from execution.result, not the card
      { ...msg('m1', 'job-c'), resultType: 'crew_actions', resultData: { agents: [] } },
      // trace payload with NO anchor → contributes nothing
      { ...msg('m2'), resultType: 'trace', resultData: { kind: 'tool_result', label: 'Memory' } },
    ]);
    expect(history).toHaveLength(1);
    expect(JSON.parse(history[0].data)).toEqual(doc);
    expect(mockedGet).toHaveBeenCalledTimes(1);
  });

  it('stamps sourceMessageId so a pane restyle can round-trip to the message', async () => {
    mockedGet.mockResolvedValue({ id: 'job-s', result: doc } as never);
    const { history } = await deriveSessionPreviews([msg('m9', 'job-s')]);
    expect(history[0].sourceMessageId).toBe('m9');
  });

  it('falls back to execution.result when the message resultData carries no surface', async () => {
    mockedGet.mockResolvedValue({ id: 'job-f', result: doc } as never);
    const { history } = await deriveSessionPreviews([
      { ...msg('m1', 'job-f'), resultData: { just: 'metadata' } },
    ]);
    expect(history).toHaveLength(1);
    expect(JSON.parse(history[0].data)).toEqual(doc);
    expect(mockedGet).toHaveBeenCalledTimes(1);
  });
});

describe('deriveSessionPreviews — only the latest surface loads on restore', () => {
  it('restores 4 runs with 1 full GET; the 3 older runs are lazy entries', async () => {
    mockedGet.mockImplementation(async (id: string) => ({ id, result: doc } as never));

    const { history, current } = await deriveSessionPreviews([
      card('a1', 'lazy-1'),
      card('a2', 'lazy-2'),
      card('a3', 'lazy-3'),
      card('a4', 'lazy-4'),
    ]);

    expect(mockedGet).toHaveBeenCalledTimes(1);
    expect(mockedGet).toHaveBeenCalledWith('lazy-4');
    expect(history).toHaveLength(4);
    expect(history.slice(0, 3).every((h) => h.pending && h.data === '')).toBe(true);
    expect(history.slice(0, 3).map((h) => h.sourceMessageId)).toEqual(['a1', 'a2', 'a3']);
    expect(current).toBe(history[3]);
    expect(current!.pending).toBeUndefined();
  });

  it('resolves a lazy entry to its surface on demand', async () => {
    mockedGet.mockResolvedValue({ id: 'lazy-r', result: { text: 'x', a2ui: doc } } as never);
    const loaded = await resolvePendingPreview({
      type: 'ui',
      data: '',
      sourceMessageId: 'm1',
      pending: { executionId: 'lazy-r', messageId: 'm1' },
    });
    expect(JSON.parse(loaded!.data)).toEqual(doc);
    expect(loaded!.pending).toBeUndefined();
    expect(loaded!.sourceMessageId).toBe('m1');
  });

  it('walks back past a newest run that has no surface', async () => {
    mockedGet.mockImplementation(
      async (id: string) => ({ id, result: id === 'wb-2' ? { output: 'text' } : doc } as never),
    );
    const { history, current } = await deriveSessionPreviews([card('m1', 'wb-1'), msg('m2', 'wb-2')]);
    expect(history).toHaveLength(1);
    expect(current!.sourceMessageId).toBe('m1');
    expect(mockedGet).toHaveBeenCalledTimes(2);
  });

  it('leaves out an older run that has no A2UI card, without fetching it', async () => {
    mockedGet.mockImplementation(async (id: string) => ({ id, result: doc } as never));
    const { history } = await deriveSessionPreviews([msg('m1', 'nc-1'), card('m2', 'nc-2')]);
    expect(history).toHaveLength(1);
    expect(mockedGet).toHaveBeenCalledTimes(1);
  });
});

describe('deriveSessionPreviews — cards stubbed by the session list', () => {
  const stubCard = (id: string, executionId: string): ChatMessage => ({
    ...card(id, executionId),
    resultTruncated: true,
    resultLength: 1_200_000,
  });

  beforeEach(() => {
    mockedFull.mockReset();
    mockedHydrate.mockReset();
  });

  it('reads the latest stubbed card in full (keeping its theme) and hydrates the chat', async () => {
    const themed = { ...doc, theme: { accent: '#00ff00' } };
    const full = { ...stubCard('s2', 'st-2'), resultTruncated: undefined, resultData: themed };
    mockedFull.mockResolvedValue(full);

    const { history, current } = await deriveSessionPreviews([stubCard('s1', 'st-1'), stubCard('s2', 'st-2')]);

    expect(mockedFull).toHaveBeenCalledTimes(1);
    expect(mockedFull).toHaveBeenCalledWith('s2');
    expect(mockedGet).not.toHaveBeenCalled();
    expect(mockedHydrate).toHaveBeenCalledWith(full);
    expect(JSON.parse(current!.data).theme).toEqual({ accent: '#00ff00' });
    expect(history[0].pending).toEqual({ executionId: 'st-1', messageId: 's1', fromMessage: true });
  });

  it('a lazy stubbed entry loads from its message on demand', async () => {
    mockedFull.mockResolvedValue({ ...stubCard('s1', 'st-1'), resultData: doc });
    const loaded = await resolvePendingPreview({
      type: 'ui',
      data: '',
      pending: { executionId: 'st-1', messageId: 's1', fromMessage: true },
    });
    expect(JSON.parse(loaded!.data)).toEqual(doc);
    expect(mockedGet).not.toHaveBeenCalled();
  });

  it('falls back to the execution result when the full read fails', async () => {
    mockedFull.mockRejectedValue(new Error('gone'));
    mockedGet.mockResolvedValue({ id: 'st-f', result: doc } as never);
    const { current } = await deriveSessionPreviews([stubCard('s1', 'st-f')]);
    expect(JSON.parse(current!.data)).toEqual(doc);
  });
});
