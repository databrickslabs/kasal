import { describe, it, expect, beforeEach, vi } from 'vitest';
import { useExecutionStore } from './executionStore';
import { resolvePendingPreview } from '../utils/sessionPreview';
import type { PreviewContent } from '../types/preview';

vi.mock('../../../app/sessions/sessionStore', () => {
  const state = { currentSessionId: 's1', messages: [], updateMessageInTargetSession: vi.fn() };
  return { useSessionStore: { getState: vi.fn(() => state) } };
});

vi.mock('../persistence/sessionApi', () => ({
  saveSessionPreview: vi.fn(),
  getSessionPreview: vi.fn(() => Promise.resolve(undefined)),
  getSessionMessages: vi.fn(() => Promise.resolve([])),
  setSessionRunningJob: vi.fn(() => Promise.resolve()),
  getSessionRunningJob: vi.fn(() => Promise.resolve(null)),
  clearSessionRunningJob: vi.fn(() => Promise.resolve()),
}));

vi.mock('../utils/sessionPreview', () => ({
  deriveSessionPreviews: vi.fn(() => Promise.resolve({ history: [], current: null })),
  resolvePendingPreview: vi.fn(),
}));

const mockedResolve = vi.mocked(resolvePendingPreview);

const lazy = (id: string): PreviewContent => ({
  type: 'ui',
  data: '',
  sourceMessageId: id,
  pending: { executionId: `job-${id}`, messageId: id },
});
const full = (id: string): PreviewContent => ({ type: 'ui', data: `{"id":"${id}"}`, sourceMessageId: id });

beforeEach(() => {
  mockedResolve.mockReset();
  useExecutionStore.setState({
    previewHistory: [lazy('m1'), lazy('m2'), full('m3')],
    previewIndex: 2,
    previewContent: full('m3'),
    previewOwnerSessionId: 's1',
  });
});

describe('lazy preview history', () => {
  it('navigating to an older run shows its loading state, then its surface, fetched once', async () => {
    let settle: (v: PreviewContent) => void = () => {};
    mockedResolve.mockImplementation(() => new Promise((r) => { settle = r; }));
    const store = useExecutionStore.getState();

    store.navigatePreview(0);
    expect(useExecutionStore.getState().previewContent?.pending).toBeDefined();
    // Stepping away and back while it loads does not ask again.
    store.navigatePreview(1);
    store.navigatePreview(0);
    expect(mockedResolve).toHaveBeenCalledTimes(2); // m1 once, m2 once
    expect(mockedResolve.mock.calls.map((c) => c[0].sourceMessageId)).toEqual(['m1', 'm2']);

    settle(full('m2'));
    await vi.waitFor(() => expect(useExecutionStore.getState().previewHistory[1].pending).toBeUndefined());
    // Navigating to a loaded entry needs no fetch.
    store.navigatePreview(1);
    expect(mockedResolve).toHaveBeenCalledTimes(2);
    expect(useExecutionStore.getState().previewContent).toEqual(full('m2'));
  });

  it('fills the live slot when the entry it shows finishes loading', async () => {
    mockedResolve.mockResolvedValue(full('m1'));
    useExecutionStore.getState().navigatePreview(0);
    await vi.waitFor(() => expect(useExecutionStore.getState().previewContent).toEqual(full('m1')));
    expect(useExecutionStore.getState().previewHistory[0]).toEqual(full('m1'));
  });

  it('marks a failed load and retries on the next navigation', async () => {
    mockedResolve.mockResolvedValueOnce(null).mockResolvedValueOnce(full('m1'));
    const store = useExecutionStore.getState();
    store.navigatePreview(0);
    await vi.waitFor(() => expect(useExecutionStore.getState().previewContent?.pending?.failed).toBe(true));

    store.navigatePreview(0);
    await vi.waitFor(() => expect(useExecutionStore.getState().previewContent).toEqual(full('m1')));
    expect(mockedResolve).toHaveBeenCalledTimes(2);
  });

  it('drops a late answer once the history was replaced (session switch)', async () => {
    let settle: (v: PreviewContent) => void = () => {};
    mockedResolve.mockImplementation(() => new Promise((r) => { settle = r; }));
    useExecutionStore.getState().navigatePreview(0);
    useExecutionStore.setState({ previewHistory: [], previewContent: null, previewIndex: 0 });
    settle(full('m1'));
    await Promise.resolve();
    await Promise.resolve();
    expect(useExecutionStore.getState().previewHistory).toEqual([]);
    expect(useExecutionStore.getState().previewContent).toBeNull();
  });

  it('expanding an older card in the chat fills its lazy entry instead of appending', () => {
    useExecutionStore.getState().openPreviewPane({ type: 'ui', data: '{"id":"m1"}' }, 'm1');
    const s = useExecutionStore.getState();
    expect(s.previewHistory).toHaveLength(3);
    expect(s.previewIndex).toBe(0);
    expect(s.previewHistory[0]).toEqual(full('m1'));
    expect(mockedResolve).not.toHaveBeenCalled();
  });
});
