/**
 * executionStore tests: composer preferences and setters, the preview history,
 * reopenPreview, and starting a run. Sibling files cover completion
 * (executionStore.completion), per-session state (executionStore.sessions) and
 * late surfaces (executionStore.lateSurface); shared helpers are in
 * executionStore.testUtils.ts.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { useExecutionStore } from './executionStore';
import {
  mockedGet,
  mockedParse,
  mockedSave,
  preview,
  resetExecutionStoreTestState,
  sessionState,
  setCurrentSessionId,
} from './executionStore.testUtils';

// --- Mocks for sibling modules ---
vi.mock('../../../app/sessions/sessionStore', () => {
  const state = {
    currentSessionId: null as string | null,
    addMessage: vi.fn(),
    addMessageToTargetSession: vi.fn(),
    updateMessageInTargetSession: vi.fn(),
    updateMessage: vi.fn(),
    messages: [] as { id: string; content: string }[],
  };
  return {
    useSessionStore: {
      getState: vi.fn(() => state),
    },
  };
});

vi.mock('../persistence/sessionApi', () => ({
  saveSessionPreview: vi.fn(),
  getSessionPreview: vi.fn(() => Promise.resolve(undefined)),
  getSessionMessages: vi.fn(() => Promise.resolve([])),
  setSessionRunningJob: vi.fn(() => Promise.resolve()),
  getSessionRunningJob: vi.fn(() => Promise.resolve(null)),
  clearSessionRunningJob: vi.fn(() => Promise.resolve()),
}));

vi.mock('../utils/preview', () => ({
  parsePreviewContent: vi.fn(),
}));

vi.mock('../utils/sessionPreview', () => ({
  deriveSessionPreviews: vi.fn(() => Promise.resolve({ history: [], current: null })),
}));

beforeEach(resetExecutionStoreTestState);

afterEach(() => {
  vi.restoreAllMocks();
});

describe('executionStore - composer preferences', () => {
  it('migrates retired modes without losing other composer preferences', async () => {
    localStorage.setItem('kasal-chatmode-mcp-selection', JSON.stringify({
      version: 2, state: { chatModeType: 'deep', memoryEnabled: true, selectedMcpServers: ['Saved server'] },
    }));
    await useExecutionStore.persist.rehydrate();
    expect(useExecutionStore.getState()).not.toHaveProperty('chatModeType');
    expect(useExecutionStore.getState().memoryEnabled).toBe(true);
    expect(useExecutionStore.getState().selectedMcpServers).toEqual(['Saved server']);
    useExecutionStore.setState({ memoryEnabled: false, selectedMcpServers: [] });
  });

  it('setWorkspaceMemory toggles the recall scope (default workspace-wide)', () => {
    // Recall scope defaults to workspace-wide; it only matters when memory is on
    // (the composer defaults the memory pill to Session — memoryEnabled=false).
    expect(useExecutionStore.getState().workspaceMemory).toBe(true);
    useExecutionStore.getState().setWorkspaceMemory(false);
    expect(useExecutionStore.getState().workspaceMemory).toBe(false);
    useExecutionStore.getState().setWorkspaceMemory(true);
    expect(useExecutionStore.getState().workspaceMemory).toBe(true);
  });

  it('memoryEnabled defaults to false so the composer shows "Session memory"', () => {
    expect(useExecutionStore.getState().memoryEnabled).toBe(false);
  });
});

describe('executionStore - basic setters', () => {
  it('setIsLoading / setExecutionContext / setChatCollapsed / toggleChatCollapsed', () => {
    const store = useExecutionStore.getState();
    store.setIsLoading(true);
    expect(useExecutionStore.getState().isLoading).toBe(true);

    const ctx = { foo: 'bar' } as any;
    store.setExecutionContext(ctx);
    expect(useExecutionStore.getState().executionContext).toBe(ctx);

    store.setChatCollapsed(true);
    expect(useExecutionStore.getState().chatCollapsed).toBe(true);

    store.toggleChatCollapsed();
    expect(useExecutionStore.getState().chatCollapsed).toBe(false);
    store.toggleChatCollapsed();
    expect(useExecutionStore.getState().chatCollapsed).toBe(true);
  });

  it('toggleMcpServer adds and removes MCP selections; setSelectedMcpServers replaces them', () => {
    useExecutionStore.setState({ selectedMcpServers: [] });
    useExecutionStore.getState().toggleMcpServer('My MCP');
    useExecutionStore.getState().toggleMcpServer('Databricks Genie: Sales');
    expect(useExecutionStore.getState().selectedMcpServers).toEqual([
      'My MCP',
      'Databricks Genie: Sales',
    ]);
    useExecutionStore.getState().toggleMcpServer('My MCP');
    expect(useExecutionStore.getState().selectedMcpServers).toEqual([
      'Databricks Genie: Sales',
    ]);
    useExecutionStore.getState().setSelectedMcpServers(['Only This']);
    expect(useExecutionStore.getState().selectedMcpServers).toEqual(['Only This']);
    useExecutionStore.getState().setSelectedMcpServers([]);
  });

  it('toggleAgentBricksEndpoint adds and removes selections; setSelectedAgentBricksEndpoints replaces them', () => {
    // Mirrors the MCP server selection behaviour for Agent Bricks endpoints.
    useExecutionStore.setState({ selectedAgentBricksEndpoints: [] });
    useExecutionStore.getState().toggleAgentBricksEndpoint('mas-81a3c6bb-endpoint');
    useExecutionStore.getState().toggleAgentBricksEndpoint('ka-9f2-endpoint');
    expect(useExecutionStore.getState().selectedAgentBricksEndpoints).toEqual([
      'mas-81a3c6bb-endpoint',
      'ka-9f2-endpoint',
    ]);
    // Toggling a present one removes it.
    useExecutionStore.getState().toggleAgentBricksEndpoint('mas-81a3c6bb-endpoint');
    expect(useExecutionStore.getState().selectedAgentBricksEndpoints).toEqual([
      'ka-9f2-endpoint',
    ]);
    // setSelectedAgentBricksEndpoints replaces the whole list.
    useExecutionStore.getState().setSelectedAgentBricksEndpoints(['only-this']);
    expect(useExecutionStore.getState().selectedAgentBricksEndpoints).toEqual(['only-this']);
    useExecutionStore.getState().setSelectedAgentBricksEndpoints([]);
    expect(useExecutionStore.getState().selectedAgentBricksEndpoints).toEqual([]);
  });
});

describe('executionStore - persisted composer selections', () => {
  it('persists ONLY the "+" picker selections to localStorage so a refresh/new chat keeps the connected MCP', () => {
    // The store is wrapped in zustand `persist`; selecting servers/endpoints must
    // survive a page reload (users complained when the connection reset), while
    // volatile per-run state must NOT be persisted (it would resurrect a stale
    // "running" banner / dead preview on refresh).
    useExecutionStore.getState().setSelectedMcpServers(['My MCP', 'Databricks Genie: Sales']);
    useExecutionStore.getState().setSelectedAgentBricksEndpoints(['mas-1-endpoint']);
    // The memory mode is a user preference and must survive a refresh too.
    useExecutionStore.getState().setMemoryEnabled(false);
    useExecutionStore.getState().setWorkspaceMemory(false);
    // Dirty some volatile state that must be excluded from the persisted blob.
    useExecutionStore.setState({
      activeExecution: { jobId: 'job-1', status: 'running' },
      isExecuting: true,
      previewContent: preview,
    });

    const raw = window.localStorage.getItem('kasal-chatmode-mcp-selection');
    expect(raw).toBeTruthy();
    const persisted = JSON.parse(raw as string).state;

    // Selections are persisted...
    expect(persisted.selectedMcpServers).toEqual(['My MCP', 'Databricks Genie: Sales']);
    expect(persisted.selectedAgentBricksEndpoints).toEqual(['mas-1-endpoint']);
    // ...the memory-mode preference is persisted so "No memory" survives a refresh...
    expect(persisted.memoryEnabled).toBe(false);
    expect(persisted.workspaceMemory).toBe(false);
    // ...and nothing volatile is.
    expect(persisted).not.toHaveProperty('activeExecution');
    expect(persisted).not.toHaveProperty('isExecuting');
    expect(persisted).not.toHaveProperty('previewContent');

    useExecutionStore.getState().setSelectedMcpServers([]);
    useExecutionStore.getState().setSelectedAgentBricksEndpoints([]);
    useExecutionStore.getState().setMemoryEnabled(true);
    useExecutionStore.getState().setWorkspaceMemory(true);
  });

  it('setMemoryEnabled toggles whether crews run with memory (default enabled)', () => {
    // Defaults to enabled so crews keep memory unless the user picks "No memory".
    expect(useExecutionStore.getState().memoryEnabled).toBe(true);
    useExecutionStore.getState().setMemoryEnabled(false);
    expect(useExecutionStore.getState().memoryEnabled).toBe(false);
    useExecutionStore.getState().setMemoryEnabled(true);
    expect(useExecutionStore.getState().memoryEnabled).toBe(true);
  });
});

describe('executionStore - setPreviewContent & clearPreview', () => {
  it('setPreviewContent stamps owner with current session when content provided', () => {
    setCurrentSessionId('sess-A');
    useExecutionStore.getState().setPreviewContent(preview as any);
    const s = useExecutionStore.getState();
    expect(s.previewContent).toEqual(preview);
    expect(s.previewOwnerSessionId).toBe('sess-A');
  });

  it('setPreviewContent clears owner when content is null', () => {
    setCurrentSessionId('sess-A');
    useExecutionStore.getState().setPreviewContent(null);
    const s = useExecutionStore.getState();
    expect(s.previewContent).toBeNull();
    expect(s.previewOwnerSessionId).toBeNull();
  });

  it('clearPreview closes the pane and uncollapses chat but keeps the content for reopen', () => {
    useExecutionStore.setState({
      previewContent: preview as any,
      previewOwnerSessionId: 'sess-A',
      previewPaneOpen: true,
      chatCollapsed: true,
    });
    useExecutionStore.getState().clearPreview();
    const s = useExecutionStore.getState();
    // Pane closes, but the deliverable is kept (renders inline; instant reopen).
    expect(s.previewPaneOpen).toBe(false);
    expect(s.previewContent).toEqual(preview);
    expect(s.previewOwnerSessionId).toBe('sess-A');
    expect(s.chatCollapsed).toBe(false);
  });
});

// Two distinct previews for the preview-history tests.
const a = { type: 'ui' as const, data: '# A', title: 'A' };
const b = { type: 'ui' as const, data: '<p>B</p>', title: 'B' };

describe('executionStore - preview history: setPreviewContent & navigatePreview', () => {
  it('setPreviewContent appends each distinct preview and points index at the latest', () => {
    setCurrentSessionId('sess-A');
    const store = useExecutionStore.getState();
    store.setPreviewContent(a as any);
    store.setPreviewContent(b as any);
    const s = useExecutionStore.getState();
    expect(s.previewHistory).toEqual([a, b]);
    expect(s.previewIndex).toBe(1);
    expect(s.previewContent).toEqual(b);
  });

  it('setPreviewContent dedupes consecutive identical previews', () => {
    setCurrentSessionId('sess-A');
    const store = useExecutionStore.getState();
    store.setPreviewContent(a as any);
    store.setPreviewContent({ ...a } as any);
    const s = useExecutionStore.getState();
    expect(s.previewHistory).toEqual([a]);
    expect(s.previewIndex).toBe(0);
  });

  it('setPreviewContent(null) clears content/owner but leaves history untouched', () => {
    setCurrentSessionId('sess-A');
    const store = useExecutionStore.getState();
    store.setPreviewContent(a as any);
    store.setPreviewContent(null);
    const s = useExecutionStore.getState();
    expect(s.previewContent).toBeNull();
    expect(s.previewOwnerSessionId).toBeNull();
    expect(s.previewHistory).toEqual([a]);
  });

  it('navigatePreview switches the shown preview to an earlier entry', () => {
    setCurrentSessionId('sess-A');
    const store = useExecutionStore.getState();
    store.setPreviewContent(a as any);
    store.setPreviewContent(b as any);
    useExecutionStore.getState().navigatePreview(0);
    const s = useExecutionStore.getState();
    expect(s.previewIndex).toBe(0);
    expect(s.previewContent).toEqual(a);
  });

  it('navigatePreview ignores out-of-range indices', () => {
    setCurrentSessionId('sess-A');
    useExecutionStore.getState().setPreviewContent(a as any);
    useExecutionStore.getState().navigatePreview(5);
    expect(useExecutionStore.getState().previewIndex).toBe(0);
    useExecutionStore.getState().navigatePreview(-1);
    expect(useExecutionStore.getState().previewIndex).toBe(0);
    expect(useExecutionStore.getState().previewContent).toEqual(a);
  });
});

describe('executionStore - preview history: updatePreviewData', () => {
  it('updatePreviewData replaces the current version in place (no new history entry) and persists', () => {
    setCurrentSessionId('sess-A');
    const store = useExecutionStore.getState();
    store.setPreviewContent(a as any);
    store.setPreviewContent(b as any); // history: [a, b], index 1
    mockedSave.mockClear();
    useExecutionStore.getState().updatePreviewData('<p>B restyled</p>');
    const s = useExecutionStore.getState();
    // history length unchanged; the viewed entry's data swapped in place
    expect(s.previewHistory).toHaveLength(2);
    expect(s.previewIndex).toBe(1);
    expect(s.previewContent?.data).toBe('<p>B restyled</p>');
    expect(s.previewContent?.title).toBe('B'); // other fields preserved
    expect(s.previewHistory[1].data).toBe('<p>B restyled</p>');
    expect(s.previewHistory[0]).toEqual(a); // earlier version untouched
    // persisted to the owning session
    expect(mockedSave).toHaveBeenCalledWith('sess-A', { type: 'ui', data: '<p>B restyled</p>', title: 'B' });
  });

  it('updatePreviewData is a no-op when there is no current preview', () => {
    const store = useExecutionStore.getState();
    store.updatePreviewData('anything');
    expect(useExecutionStore.getState().previewContent).toBeNull();
    expect(mockedSave).not.toHaveBeenCalled();
  });

  it('updatePreviewData swaps content but skips history when the index has no slot', () => {
    useExecutionStore.setState({
      previewContent: a as any,
      previewOwnerSessionId: 'sess-A',
      previewHistory: [a as any],
      previewIndex: 5, // out of range — no slot to replace
    });
    mockedSave.mockClear();
    useExecutionStore.getState().updatePreviewData('NEW');
    const s = useExecutionStore.getState();
    expect(s.previewContent?.data).toBe('NEW');
    expect(s.previewHistory[0]).toEqual(a); // history untouched
    expect(mockedSave).toHaveBeenCalledWith('sess-A', expect.objectContaining({ data: 'NEW' }));
  });
});

describe('executionStore - preview history: updatePreviewData persistence', () => {
  it('updatePreviewData does not persist when no session owns the preview', () => {
    setCurrentSessionId(null);
    const store = useExecutionStore.getState();
    store.setPreviewContent(a as any); // owner resolves to null
    mockedSave.mockClear();
    store.updatePreviewData('X');
    expect(useExecutionStore.getState().previewContent?.data).toBe('X');
    expect(mockedSave).not.toHaveBeenCalled();
  });

  it('updatePreviewData round-trips a UI restyle to the owning message resultData', () => {
    // Regression: a pane "Customize → Look" restyle must persist onto the
    // source message (session-API round-trip), or the palette is lost on the
    // next session switch (deriveSessionPreviews reads message.resultData first).
    setCurrentSessionId('sess-A');
    const surface = { surfaceKind: 'presentation', root: 'd', components: [], theme: { accent: '#f00' } };
    useExecutionStore.getState().setPreviewContent({
      type: 'ui',
      data: '{}',
      sourceMessageId: 'msg-42',
    } as any);
    useExecutionStore.getState().updatePreviewData(JSON.stringify(surface));
    expect(sessionState().updateMessageInTargetSession).toHaveBeenCalledWith(
      'sess-A',
      'msg-42',
      { resultData: surface },
    );
  });

  it('updatePreviewData skips the message round-trip without a source message or on non-JSON data', () => {
    setCurrentSessionId('sess-A');
    useExecutionStore.getState().setPreviewContent({ type: 'ui', data: '{}' } as any);
    useExecutionStore.getState().updatePreviewData('{"ok":true}');
    expect(sessionState().updateMessageInTargetSession).not.toHaveBeenCalled();
    // Non-JSON data with a source message: swallow, never throw.
    useExecutionStore.getState().setPreviewContent({ type: 'ui', data: '{}', sourceMessageId: 'm1' } as any);
    expect(() => useExecutionStore.getState().updatePreviewData('not json')).not.toThrow();
    expect(sessionState().updateMessageInTargetSession).not.toHaveBeenCalled();
  });
});

describe('executionStore - preview history: completeExecution', () => {
  it('completeExecution appends the final preview to history when viewing owner', () => {
    setCurrentSessionId('sess-O');
    mockedParse.mockReturnValue(b);
    useExecutionStore.setState({ executionOwnerSessionId: 'sess-O' });
    // seed an earlier intermediate output
    useExecutionStore.getState().setPreviewContent(a as any);
    useExecutionStore.getState().completeExecution('final');
    const s = useExecutionStore.getState();
    expect(s.previewHistory).toEqual([a, b]);
    expect(s.previewIndex).toBe(1);
    expect(s.previewContent).toEqual(b);
  });

  it('completeExecution dedupes when the final preview matches the last intermediate', () => {
    setCurrentSessionId('sess-O');
    mockedParse.mockReturnValue(a);
    useExecutionStore.setState({ executionOwnerSessionId: 'sess-O' });
    useExecutionStore.getState().setPreviewContent(a as any);
    useExecutionStore.getState().completeExecution('same');
    expect(useExecutionStore.getState().previewHistory).toEqual([a]);
  });
});

describe('executionStore - preview history: startExecution', () => {
  it('startExecution CLOSES the pane on a fresh run — opening is always a user click', () => {
    setCurrentSessionId('sess-X');
    useExecutionStore.setState({ previewPaneOpen: true, chatCollapsed: true });
    useExecutionStore.getState().startExecution('job-p', 'sess-X');
    expect(useExecutionStore.getState().previewPaneOpen).toBe(false);
    expect(useExecutionStore.getState().chatCollapsed).toBe(false);
  });

  it('startExecution with preservePreview keeps an open pane open (refine flow)', () => {
    setCurrentSessionId('sess-X');
    useExecutionStore.setState({ previewPaneOpen: true });
    useExecutionStore.getState().startExecution('job-q', 'sess-X', { preservePreview: true });
    expect(useExecutionStore.getState().previewPaneOpen).toBe(true);
  });

  it('startExecution clears preview history', () => {
    setCurrentSessionId('sess-X'); // viewing the run's owner → drives the live slot
    useExecutionStore.setState({ previewHistory: [a, b] as any, previewIndex: 1 });
    useExecutionStore.getState().startExecution('job-1', 'sess-X');
    const s = useExecutionStore.getState();
    expect(s.previewHistory).toEqual([]);
    expect(s.previewIndex).toBe(0);
  });

  it('startExecution with preservePreview keeps the existing preview + history (refine continuation)', () => {
    setCurrentSessionId('sess-X'); // viewing the run's owner → drives the live slot
    useExecutionStore.setState({
      previewContent: b as any,
      previewOwnerSessionId: 'sess-X',
      previewHistory: [a, b] as any,
      previewIndex: 1,
    });
    useExecutionStore.getState().startExecution('job-2', 'sess-X', { preservePreview: true });
    const s = useExecutionStore.getState();
    expect(s.isExecuting).toBe(true);
    expect(s.previewContent).toEqual(b);
    expect(s.previewOwnerSessionId).toBe('sess-X');
    expect(s.previewHistory).toEqual([a, b]);
    expect(s.previewIndex).toBe(1);
  });
});

describe('executionStore - preview history: reset and save/restore', () => {
  it('resetForSession clears preview history', () => {
    useExecutionStore.setState({ previewHistory: [a, b] as any, previewIndex: 1 });
    useExecutionStore.getState().resetForSession();
    const s = useExecutionStore.getState();
    expect(s.previewHistory).toEqual([]);
    expect(s.previewIndex).toBe(0);
  });

  it('saveSessionState/restoreSessionState round-trips preview history', () => {
    useExecutionStore.setState({
      previewContent: b as any,
      previewOwnerSessionId: 'sess-H',
      previewHistory: [a, b] as any,
      previewIndex: 1,
    });
    useExecutionStore.getState().saveSessionState('sess-H');
    useExecutionStore.setState({ previewContent: null, previewHistory: [], previewIndex: 0 });
    useExecutionStore.getState().restoreSessionState('sess-H');
    const s = useExecutionStore.getState();
    expect(s.previewHistory).toEqual([a, b]);
    expect(s.previewIndex).toBe(1);
    expect(s.previewContent).toEqual(b);
  });
});

describe('executionStore - reopenPreview', () => {
  it('returns early when no current session', async () => {
    setCurrentSessionId(null);
    useExecutionStore.getState().reopenPreview();
    expect(mockedGet).not.toHaveBeenCalled();
  });

  it('applies stored preview when still on same session', async () => {
    setCurrentSessionId('sess-A');
    mockedGet.mockResolvedValue({ type: 'ui', data: '{}', title: 'JT' });
    useExecutionStore.getState().reopenPreview();
    await vi.waitFor(() => {
      expect(useExecutionStore.getState().previewContent).toEqual({
        type: 'ui',
        data: '{}',
        title: 'JT',
      });
    });
    expect(useExecutionStore.getState().previewOwnerSessionId).toBe('sess-A');
  });

  it('seeds preview history when empty', async () => {
    setCurrentSessionId('sess-A');
    mockedGet.mockResolvedValue({ type: 'ui', data: '{}', title: 'JT' });
    useExecutionStore.getState().reopenPreview();
    await vi.waitFor(() => {
      expect(useExecutionStore.getState().previewHistory).toHaveLength(1);
    });
    const s = useExecutionStore.getState();
    expect(s.previewHistory[0]).toEqual({ type: 'ui', data: '{}', title: 'JT' });
    expect(s.previewIndex).toBe(0);
  });
});

describe('executionStore - reopenPreview from history and stale lookups', () => {
  it('reopens the viewed entry from in-memory history without refetching', async () => {
    // Fast path: history is still in memory (clearPreview keeps it), so reopen
    // restores the entry the user was on (previewIndex) and never hits the
    // persisted-preview fallback.
    setCurrentSessionId('sess-A');
    const existing = [
      { type: 'ui', data: '# x', title: 'X' },
      { type: 'ui', data: '<p>y</p>', title: 'Y' },
    ];
    useExecutionStore.setState({ previewHistory: existing as any, previewIndex: 1 });
    mockedGet.mockResolvedValue({ type: 'ui', data: '{}', title: 'JT' });
    useExecutionStore.getState().reopenPreview();
    expect(useExecutionStore.getState().previewContent).toEqual(existing[1]);
    expect(useExecutionStore.getState().previewHistory).toEqual(existing);
    expect(mockedGet).not.toHaveBeenCalled(); // no refetch when history is present
  });

  it('ignores stored preview if session switched away', async () => {
    setCurrentSessionId('sess-A');
    mockedGet.mockImplementation(() => {
      // switch session before promise resolves
      setCurrentSessionId('sess-B');
      return Promise.resolve({ type: 'ui', data: 'x', title: 't' });
    });
    useExecutionStore.getState().reopenPreview();
    await Promise.resolve();
    await Promise.resolve();
    expect(useExecutionStore.getState().previewContent).toBeNull();
  });

  it('does nothing when no stored preview', async () => {
    setCurrentSessionId('sess-A');
    mockedGet.mockResolvedValue(undefined);
    useExecutionStore.getState().reopenPreview();
    await Promise.resolve();
    await Promise.resolve();
    expect(useExecutionStore.getState().previewContent).toBeNull();
  });
});

describe('executionStore - startExecution', () => {
  it('startExecution uses provided sessionId', () => {
    setCurrentSessionId('sess-X'); // viewing the owner → live slot reflects it
    useExecutionStore.getState().startExecution('job-1', 'sess-X');
    const s = useExecutionStore.getState();
    expect(s.executionOwnerSessionId).toBe('sess-X');
    expect(s.isExecuting).toBe(true);
    expect(s.isLoading).toBe(true);
    expect(s.activeExecution).toEqual({ jobId: 'job-1', status: 'running' });
    expect(s.previewContent).toBeNull();
    expect(s.previewOwnerSessionId).toBeNull();
  });

  it('startExecution falls back to current session', () => {
    setCurrentSessionId('sess-current');
    useExecutionStore.getState().startExecution('job-2');
    expect(useExecutionStore.getState().executionOwnerSessionId).toBe('sess-current');
  });

  it('startExecution with no session at all skips persisting an owner marker', () => {
    setCurrentSessionId(null);
    useExecutionStore.getState().startExecution('job-noowner');
    expect(useExecutionStore.getState().executionOwnerSessionId).toBeNull(); // owner falsy → no persist
  });

  it('startExecution for a BACKGROUNDED run snapshots it without seizing the live slot', () => {
    // Viewing sess-current, but a run starts for sess-bg (e.g. its generation
    // finished on the backend while you're elsewhere). It must NOT take over the
    // viewed session's live slot — it parks a running snapshot for sess-bg.
    setCurrentSessionId('sess-current');
    useExecutionStore.setState({
      executionOwnerSessionId: 'sess-current',
      isExecuting: false,
      activeExecution: null,
    });
    useExecutionStore.getState().startExecution('job-bg', 'sess-bg');
    const s = useExecutionStore.getState();
    // Live slot untouched (still the viewed session, not executing here).
    expect(s.executionOwnerSessionId).toBe('sess-current');
    expect(s.activeExecution).toBeNull();
    // But the job is owned by sess-bg, and switching to it restores the run.
    expect(s.jobOwnerOf('job-bg')).toBe('sess-bg');
    setCurrentSessionId('sess-bg');
    useExecutionStore.setState({ executionOwnerSessionId: null });
    useExecutionStore.getState().restoreSessionState('sess-bg');
    const r = useExecutionStore.getState();
    expect(r.isExecuting).toBe(true);
    expect(r.activeExecution).toEqual({ jobId: 'job-bg', status: 'running' });
    expect(r.executionOwnerSessionId).toBe('sess-bg');
  });
});

describe('executionStore - updateExecutionStatus', () => {
  it('updateExecutionStatus updates when active execution exists', () => {
    useExecutionStore.setState({ activeExecution: { jobId: 'j', status: 'running' } });
    useExecutionStore.getState().updateExecutionStatus('completed');
    expect(useExecutionStore.getState().activeExecution).toEqual({
      jobId: 'j',
      status: 'completed',
    });
  });

  it('updateExecutionStatus is a no-op when no active execution', () => {
    useExecutionStore.setState({ activeExecution: null });
    useExecutionStore.getState().updateExecutionStatus('failed');
    expect(useExecutionStore.getState().activeExecution).toBeNull();
  });
});
