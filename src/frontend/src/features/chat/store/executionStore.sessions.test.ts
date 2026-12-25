/**
 * executionStore tests: per-session state — save/restore snapshots,
 * hasActiveExecution, resetForSession, parallel sessions routed by jobId,
 * stashSessionPreview and switch-back detection. Shared helpers:
 * executionStore.testUtils.ts.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { useExecutionStore } from './executionStore';
import {
  initialState,
  mockedDerive,
  mockedGet,
  mockedParse,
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

describe('executionStore - saveSessionState', () => {
  it('saveSessionState stores snapshot when executing', () => {
    // The session being saved must OWN the run for it to be snapshotted (a run
    // owned by another session must not leak into this session's snapshot).
    useExecutionStore.setState({
      isExecuting: true,
      executionOwnerSessionId: 'sess-S',
      activeExecution: { jobId: 'j', status: 'running' },
    });
    useExecutionStore.getState().saveSessionState('sess-S');
    expect(useExecutionStore.getState().hasActiveExecution('sess-S')).toBe(true);
  });

  it('saveSessionState stores snapshot when generating', () => {
    useExecutionStore.setState({ isGenerating: true, executionOwnerSessionId: 'sess-S' });
    useExecutionStore.getState().saveSessionState('sess-S');
    expect(useExecutionStore.getState().hasActiveExecution('sess-S')).toBe(true);
  });

  it('saveSessionState stores snapshot when previewContent present', () => {
    useExecutionStore.setState({ previewContent: preview as any, previewOwnerSessionId: 'sess-S' });
    useExecutionStore.getState().saveSessionState('sess-S');
    // not running but snapshot exists with preview -> restore brings it back
    useExecutionStore.getState().restoreSessionState('sess-S');
    expect(useExecutionStore.getState().previewContent).toEqual(preview);
    expect(useExecutionStore.getState().previewOwnerSessionId).toBe('sess-S');
  });
});

describe('executionStore - saveSessionState ownership', () => {
  it('restoreSessionState is a no-op while a run is live (owner set)', () => {
    // a snapshot with a preview exists for the target session...
    useExecutionStore.setState({ previewContent: preview as any });
    useExecutionStore.getState().saveSessionState('sess-S');
    // ...but a run owned by ANOTHER session is live, so restore must not clobber it
    useExecutionStore.setState({
      executionOwnerSessionId: 'sess-OTHER',
      previewContent: null,
      isExecuting: true,
    });
    useExecutionStore.getState().restoreSessionState('sess-S');
    // early return: the snapshot was NOT applied, live state is preserved
    expect(useExecutionStore.getState().previewContent).toBeNull();
    expect(useExecutionStore.getState().isExecuting).toBe(true);
    expect(useExecutionStore.getState().executionOwnerSessionId).toBe('sess-OTHER');
  });

  it('saveSessionState deletes snapshot when nothing active', () => {
    // first create a snapshot (session owns the run)
    useExecutionStore.setState({ isExecuting: true, executionOwnerSessionId: 'sess-S' });
    useExecutionStore.getState().saveSessionState('sess-S');
    expect(useExecutionStore.getState().hasActiveExecution('sess-S')).toBe(true);
    // now save with nothing active (run finished, owner cleared) -> deletes
    useExecutionStore.setState({
      isExecuting: false,
      isGenerating: false,
      previewContent: null,
      executionOwnerSessionId: null,
    });
    useExecutionStore.getState().saveSessionState('sess-S');
    expect(useExecutionStore.getState().hasActiveExecution('sess-S')).toBe(false);
  });

  it('saveSessionState does NOT snapshot a run/preview owned by another session', () => {
    // A run + preview owned by sess-OTHER is live in the single global slot.
    // Saving sess-S must NOT capture them, or switching back to sess-S would
    // surface a stale Stop / another chat's preview in the wrong UI.
    useExecutionStore.setState({
      isExecuting: true,
      executionOwnerSessionId: 'sess-OTHER',
      activeExecution: { jobId: 'j', status: 'running' },
      previewContent: preview as any,
      previewOwnerSessionId: 'sess-OTHER',
    });
    useExecutionStore.getState().saveSessionState('sess-S');
    expect(useExecutionStore.getState().hasActiveExecution('sess-S')).toBe(false);
    // Owner clears; restoring sess-S must come up clean (no leaked run/preview).
    useExecutionStore.setState({ executionOwnerSessionId: null, isExecuting: false, previewContent: null });
    useExecutionStore.getState().restoreSessionState('sess-S');
    expect(useExecutionStore.getState().isExecuting).toBe(false);
    expect(useExecutionStore.getState().previewContent).toBeNull();
  });
});

describe('executionStore - restoreSessionState from a snapshot', () => {
  it('restoreSessionState restores running snapshot with no preview (owner null)', () => {
    useExecutionStore.setState({
      isExecuting: true,
      executionOwnerSessionId: 'sess-S',
      activeExecution: { jobId: 'j', status: 'running' },
      previewContent: null,
    });
    useExecutionStore.getState().saveSessionState('sess-S');
    // mutate live state (run no longer owned/live) then restore the snapshot
    useExecutionStore.setState({ isExecuting: false, activeExecution: null, executionOwnerSessionId: null });
    useExecutionStore.getState().restoreSessionState('sess-S');
    const s = useExecutionStore.getState();
    expect(s.isExecuting).toBe(true);
    expect(s.activeExecution).toEqual({ jobId: 'j', status: 'running' });
    expect(s.previewOwnerSessionId).toBeNull();
  });

  it('restoreSessionState defaults history when snapshot predates the field', () => {
    // failExecution snapshots don't carry previewHistory/previewIndex.
    setCurrentSessionId('sess-VIEW');
    useExecutionStore.setState({ executionOwnerSessionId: 'sess-O' });
    useExecutionStore.getState().failExecution('bad');
    useExecutionStore.getState().restoreSessionState('sess-O');
    const s = useExecutionStore.getState();
    expect(s.previewHistory).toEqual([]);
    expect(s.previewIndex).toBe(0);
  });
});

describe('executionStore - restoreSessionState with no snapshot', () => {
  it('restoreSessionState with no snapshot resets and loads persisted preview', async () => {
    setCurrentSessionId('sess-NONE');
    mockedGet.mockResolvedValue({ type: 'ui', data: '# hi', title: 'MD' });
    useExecutionStore.getState().restoreSessionState('sess-NONE');
    // synchronous reset first
    expect(useExecutionStore.getState().previewContent).toBeNull();
    await vi.waitFor(() => {
      expect(useExecutionStore.getState().previewContent).toEqual({
        type: 'ui',
        data: '# hi',
        title: 'MD',
      });
    });
    expect(useExecutionStore.getState().previewOwnerSessionId).toBe('sess-NONE');
  });

  it('restoreSessionState with no snapshot derives the deliverable from run results', async () => {
    // The single-source path: when a session has no in-memory snapshot, its
    // preview is derived from each run's stored execution.result — so a run that
    // finished while the session was backgrounded still shows on switch-back.
    setCurrentSessionId('sess-DERIVE');
    const derived = { type: 'ui' as const, data: '{"messages":[]}' };
    mockedDerive.mockResolvedValueOnce({ history: [derived], current: derived });

    useExecutionStore.getState().restoreSessionState('sess-DERIVE');

    await vi.waitFor(() => {
      expect(useExecutionStore.getState().previewContent).toEqual(derived);
    });
    expect(useExecutionStore.getState().previewHistory).toEqual([derived]);
    expect(useExecutionStore.getState().previewOwnerSessionId).toBe('sess-DERIVE');
    // Derived deliverable wins — the legacy persisted-preview fallback is skipped.
    expect(mockedGet).not.toHaveBeenCalled();
  });

  it('restoreSessionState with no snapshot ignores persisted preview if session switched', async () => {
    setCurrentSessionId('sess-NONE');
    mockedGet.mockImplementation(() => {
      setCurrentSessionId('sess-OTHER');
      return Promise.resolve({ type: 'ui', data: 'x', title: 't' });
    });
    useExecutionStore.getState().restoreSessionState('sess-NONE');
    await Promise.resolve();
    await Promise.resolve();
    expect(useExecutionStore.getState().previewContent).toBeNull();
  });

  it('restoreSessionState with no snapshot and no persisted preview stays reset', async () => {
    setCurrentSessionId('sess-NONE');
    mockedGet.mockResolvedValue(undefined);
    useExecutionStore.getState().restoreSessionState('sess-NONE');
    await Promise.resolve();
    await Promise.resolve();
    expect(useExecutionStore.getState().previewContent).toBeNull();
  });
});

describe('executionStore - hasActiveExecution', () => {
  it('hasActiveExecution true when executionOwnerSessionId matches', () => {
    useExecutionStore.setState({ executionOwnerSessionId: 'sess-OWN' });
    expect(useExecutionStore.getState().hasActiveExecution('sess-OWN')).toBe(true);
  });

  it('hasActiveExecution false when no snapshot and not owner', () => {
    useExecutionStore.setState({ executionOwnerSessionId: null });
    expect(useExecutionStore.getState().hasActiveExecution('sess-unknown')).toBe(false);
  });
});

describe('executionStore - resetForSession', () => {
  it('resets all transient state', () => {
    useExecutionStore.setState({
      activeExecution: { jobId: 'j', status: 'running' },
      isExecuting: true,
      isGenerating: true,
      isLoading: true,
      executionContext: { foo: 1 } as any,
      previewContent: preview as any,
      previewOwnerSessionId: 'sess-A',
    });
    useExecutionStore.getState().resetForSession();
    const s = useExecutionStore.getState();
    expect(s.activeExecution).toBeNull();
    expect(s.isExecuting).toBe(false);
    expect(s.isGenerating).toBe(false);
    expect(s.isLoading).toBe(false);
    expect(s.executionContext).toBeNull();
    expect(s.previewContent).toBeNull();
    expect(s.previewOwnerSessionId).toBeNull();
  });
});

// Ensure initial state export exists (touches module-level state object)
describe('executionStore - initial state', () => {
  it('exposes initial defaults', () => {
    expect(initialState.activeExecution).toBeNull();
    expect(initialState.chatCollapsed).toBe(false);
    // The side preview pane is opt-in — closed until the user opens it.
    expect(initialState.previewPaneOpen).toBe(false);
    // Agent Bricks endpoints start empty until the user picks one in the "+" menu.
    expect(initialState.selectedAgentBricksEndpoints).toEqual([]);
    // Run activity defaults to the chat (so the pane stays closed by default).
    expect(initialState.activityPlacement).toBe('chat');
  });

  it('setActivityPlacement switches where the run activity is shown', () => {
    useExecutionStore.getState().setActivityPlacement('chat');
    expect(useExecutionStore.getState().activityPlacement).toBe('chat');
    useExecutionStore.getState().setActivityPlacement('preview');
    expect(useExecutionStore.getState().activityPlacement).toBe('preview');
  });
});

// ===========================================================================
// Parallel-session routing — jobId ownership, preview parking, switch-back.
// Two sessions can have runs in flight at once; the single live slot must
// route each job's completion/preview to ITS session, not whatever is on
// screen now (the bug: a backgrounded run's tracker + preview were lost).
// ===========================================================================
const pvA = { type: 'ui' as const, data: '<p>A</p>', title: 'A' };
const pvB = { type: 'ui' as const, data: '<p>B</p>', title: 'B' };

describe('executionStore - parallel sessions (jobId routing)', () => {
  it('jobOwnerOf reports the owner while tracked and null after finalize', () => {
    useExecutionStore.getState().startExecution('job-1', 'sess-A');
    expect(useExecutionStore.getState().jobOwnerOf('job-1')).toBe('sess-A');
    expect(useExecutionStore.getState().jobOwnerOf('missing')).toBeNull();
    setCurrentSessionId('sess-A');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().completeExecution('done', 'job-1');
    expect(useExecutionStore.getState().jobOwnerOf('job-1')).toBeNull();
  });

  it('clearJobOwner drops a mapping so a late event is ignored', () => {
    useExecutionStore.getState().startExecution('job-2', 'sess-A');
    useExecutionStore.getState().clearJobOwner('job-2');
    expect(useExecutionStore.getState().jobOwnerOf('job-2')).toBeNull();
    // A completion for the now-untracked job is a no-op (idempotency guard).
    setCurrentSessionId('sess-A');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().completeExecution('late', 'job-2');
    expect(sessionState().addMessageToTargetSession).not.toHaveBeenCalled();
  });

  it('completeExecution(jobId) routes to the job OWNER, not the viewed session', () => {
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-A', 'sess-A');
    // sess-B's run takes the live slot; we are viewing B.
    useExecutionStore.setState({ executionOwnerSessionId: 'sess-B' });
    setCurrentSessionId('sess-B');
    useExecutionStore.getState().completeExecution('A result', 'job-A');
    // Message lands in sess-A (the owner), and B's live owner is untouched.
    // The message is stamped with the run's executionId so the preview pane can
    // later derive the deliverable from execution.result on demand.
    expect(sessionState().addMessageToTargetSession).toHaveBeenCalledWith(
      'sess-A',
      'assistant',
      'A result',
      { executionId: 'job-A' },
    );
    expect(useExecutionStore.getState().executionOwnerSessionId).toBe('sess-B');
  });

  it('completeExecution(jobId) is idempotent — a duplicate event is a no-op', () => {
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-D', 'sess-A');
    setCurrentSessionId('sess-A');
    useExecutionStore.getState().completeExecution('one', 'job-D');
    const after1 = (sessionState().addMessage as any).mock.calls.length;
    useExecutionStore.getState().completeExecution('two', 'job-D');
    expect((sessionState().addMessage as any).mock.calls.length).toBe(after1);
  });

  it('failExecution(jobId) routes to the owner and leaves the viewed run alone', () => {
    useExecutionStore.getState().startExecution('job-F', 'sess-A');
    useExecutionStore.setState({ executionOwnerSessionId: 'sess-B' });
    setCurrentSessionId('sess-B');
    useExecutionStore.getState().failExecution('boom', 'job-F');
    expect(sessionState().addMessageToTargetSession).toHaveBeenCalledWith('sess-A', 'assistant', 'Execution failed: boom', { executionId: 'job-F' });
    expect(useExecutionStore.getState().executionOwnerSessionId).toBe('sess-B');
    // Idempotent: a second fail for the same job is a no-op.
    (sessionState().addMessageToTargetSession as any).mockClear();
    useExecutionStore.getState().failExecution('again', 'job-F');
    expect(sessionState().addMessageToTargetSession).not.toHaveBeenCalled();
  });
});

describe('executionStore - parallel sessions: backgrounded completion', () => {
  it('a backgrounded completion releases the slot owner when it still points at that job', () => {
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-G', 'sess-A'); // owner=A, slot=A
    // Viewing an idle sess-B, but the live slot owner is still the stale sess-A.
    setCurrentSessionId('sess-B');
    useExecutionStore.getState().completeExecution('done', 'job-G');
    // The finished job owned the slot, so its owner is released.
    expect(useExecutionStore.getState().executionOwnerSessionId).toBeNull();
  });

  it('a backgrounded completion preserves a preview parked by task output', () => {
    // sess-A starts, is parked running, then its task output stashes a preview.
    useExecutionStore.getState().startExecution('job-P', 'sess-A');
    useExecutionStore.getState().saveSessionState('sess-A');
    useExecutionStore.getState().stashSessionPreview('sess-A', pvA);
    // We are viewing sess-B; sess-A's run finishes with NO preview in the result.
    useExecutionStore.setState({ executionOwnerSessionId: 'sess-B' });
    setCurrentSessionId('sess-B');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().completeExecution('', 'job-P');
    // Switch back to sess-A: the parked preview is restored, not blanked.
    useExecutionStore.setState({ executionOwnerSessionId: null });
    setCurrentSessionId('sess-A');
    useExecutionStore.getState().restoreSessionState('sess-A');
    const s = useExecutionStore.getState();
    expect(s.previewContent).toEqual(pvA);
    expect(s.previewOwnerSessionId).toBe('sess-A');
    expect(s.isExecuting).toBe(false);
  });

  it('a backgrounded completion appends the final preview after the parked one', () => {
    useExecutionStore.getState().startExecution('job-Q', 'sess-A');
    useExecutionStore.getState().saveSessionState('sess-A');
    useExecutionStore.getState().stashSessionPreview('sess-A', pvA);
    useExecutionStore.setState({ executionOwnerSessionId: 'sess-B' });
    setCurrentSessionId('sess-B');
    mockedParse.mockReturnValue(pvB); // final result carries a NEW preview
    useExecutionStore.getState().completeExecution('final', 'job-Q');
    useExecutionStore.setState({ executionOwnerSessionId: null });
    setCurrentSessionId('sess-A');
    useExecutionStore.getState().restoreSessionState('sess-A');
    const s = useExecutionStore.getState();
    expect(s.previewContent).toEqual(pvB);
    expect(s.previewHistory).toEqual([pvA, pvB]);
  });
});

describe('executionStore - parallel sessions: backgrounded previews', () => {
  it('a backgrounded completion dedupes when the final preview repeats the parked one', () => {
    useExecutionStore.getState().startExecution('job-DD', 'sess-A');
    useExecutionStore.getState().saveSessionState('sess-A');
    useExecutionStore.getState().stashSessionPreview('sess-A', pvA);
    useExecutionStore.setState({ executionOwnerSessionId: 'sess-B' });
    setCurrentSessionId('sess-B');
    mockedParse.mockReturnValue(pvA); // final result repeats the already-parked preview
    useExecutionStore.getState().completeExecution('final', 'job-DD');
    useExecutionStore.setState({ executionOwnerSessionId: null });
    setCurrentSessionId('sess-A');
    useExecutionStore.getState().restoreSessionState('sess-A');
    expect(useExecutionStore.getState().previewHistory).toEqual([pvA]); // not duplicated
  });

  it('a backgrounded failure keeps the partial preview it produced', () => {
    useExecutionStore.getState().startExecution('job-R', 'sess-A');
    useExecutionStore.getState().saveSessionState('sess-A');
    useExecutionStore.getState().stashSessionPreview('sess-A', pvA);
    useExecutionStore.setState({ executionOwnerSessionId: 'sess-B' });
    setCurrentSessionId('sess-B');
    useExecutionStore.getState().failExecution('died', 'job-R');
    useExecutionStore.setState({ executionOwnerSessionId: null });
    setCurrentSessionId('sess-A');
    useExecutionStore.getState().restoreSessionState('sess-A');
    expect(useExecutionStore.getState().previewContent).toEqual(pvA);
  });
});

describe('executionStore - stashSessionPreview', () => {
  const pv1 = { type: 'ui' as const, data: '<p>1</p>', title: '1' };
  const pv2 = { type: 'ui' as const, data: '<p>2</p>', title: '2' };

  it('creates a snapshot for a backgrounded session (no prior snapshot)', () => {
    useExecutionStore.getState().stashSessionPreview('sess-X', pv1);
    // Not running, so hasActiveExecution is false, but the preview restores.
    expect(useExecutionStore.getState().hasActiveExecution('sess-X')).toBe(false);
    setCurrentSessionId('sess-X');
    useExecutionStore.getState().restoreSessionState('sess-X');
    expect(useExecutionStore.getState().previewContent).toEqual(pv1);
  });

  it('appends to history and preserves in-flight run flags', () => {
    setCurrentSessionId('sess-Y'); // viewing the owner → run drives the live slot
    useExecutionStore.getState().startExecution('job-S', 'sess-Y');
    useExecutionStore.getState().saveSessionState('sess-Y'); // running snapshot
    useExecutionStore.getState().stashSessionPreview('sess-Y', pv1);
    useExecutionStore.getState().stashSessionPreview('sess-Y', pv2);
    // Run flags survived the stashes (still considered active for the spinner).
    expect(useExecutionStore.getState().hasActiveExecution('sess-Y')).toBe(true);
    useExecutionStore.setState({ executionOwnerSessionId: null });
    setCurrentSessionId('sess-Y');
    useExecutionStore.getState().restoreSessionState('sess-Y');
    const s = useExecutionStore.getState();
    expect(s.previewHistory).toEqual([pv1, pv2]);
    expect(s.isExecuting).toBe(true);
  });

  it('does not duplicate when the same preview is stashed twice', () => {
    useExecutionStore.getState().stashSessionPreview('sess-Z', pv1);
    useExecutionStore.getState().stashSessionPreview('sess-Z', pv1);
    setCurrentSessionId('sess-Z');
    useExecutionStore.getState().restoreSessionState('sess-Z');
    expect(useExecutionStore.getState().previewHistory).toEqual([pv1]);
  });
});

describe('executionStore - restoreSessionState concurrency', () => {
  it('returns early when restoring the session that already owns the live slot', () => {
    useExecutionStore.setState({
      executionOwnerSessionId: 'sess-A',
      isExecuting: true,
      activeExecution: { jobId: 'j', status: 'running' },
    });
    // Restoring the live owner is a no-op; live state is untouched.
    useExecutionStore.getState().restoreSessionState('sess-A');
    expect(useExecutionStore.getState().isExecuting).toBe(true);
    expect(useExecutionStore.getState().executionOwnerSessionId).toBe('sess-A');
  });

  it('clears a foreign session preview when switching to a session with no run of its own', () => {
    // A previous run (sess-french) left its result in the live preview slot.
    useExecutionStore.setState({
      previewContent: { type: 'ui', data: '<p>french</p>' } as any,
      previewOwnerSessionId: 'sess-french',
      previewHistory: [{ type: 'ui', data: '<p>french</p>' }] as any,
      previewIndex: 0,
      executionOwnerSessionId: null,
    });
    // Switch into a brand-new session (sess-korean) that has no snapshot/result:
    // its preview pane must NOT inherit the other session's result.
    setCurrentSessionId('sess-korean');
    useExecutionStore.getState().restoreSessionState('sess-korean');
    const s = useExecutionStore.getState();
    expect(s.previewContent).toBeNull();
    expect(s.previewOwnerSessionId).toBeNull();
  });

  it('restores a backgrounded running snapshot and re-takes slot ownership', () => {
    // sess-A is running and gets parked; sess-B then owns the live slot. Each
    // run starts while viewing its own session (owner-aware startExecution).
    setCurrentSessionId('sess-A');
    useExecutionStore.getState().startExecution('job-A', 'sess-A');
    useExecutionStore.getState().saveSessionState('sess-A');
    setCurrentSessionId('sess-B');
    useExecutionStore.getState().startExecution('job-B', 'sess-B'); // B now owns slot
    useExecutionStore.getState().saveSessionState('sess-B');
    // Switch back to A: its running snapshot restores and A re-owns the slot.
    setCurrentSessionId('sess-A');
    useExecutionStore.getState().restoreSessionState('sess-A');
    const s = useExecutionStore.getState();
    expect(s.isExecuting).toBe(true);
    expect(s.activeExecution).toEqual({ jobId: 'job-A', status: 'running' });
    expect(s.executionOwnerSessionId).toBe('sess-A');
  });
});

describe('executionStore - generation owner routing', () => {
  it('completeGeneration routes to the passed origin, not the live owner', () => {
    // A generation started in sess-A, but sess-B now owns the live slot.
    useExecutionStore.setState({ isGenerating: true, executionOwnerSessionId: 'sess-B' });
    setCurrentSessionId('sess-B');
    useExecutionStore.getState().completeGeneration('sess-A');
    // sess-B's ownership of the slot is preserved (not blanked by A finishing).
    expect(useExecutionStore.getState().executionOwnerSessionId).toBe('sess-B');
  });

  it('failGeneration routes to the passed origin and posts to it', () => {
    useExecutionStore.setState({ isGenerating: true, executionOwnerSessionId: 'sess-B' });
    setCurrentSessionId('sess-B');
    useExecutionStore.getState().failGeneration('nope', 'sess-A');
    expect(sessionState().addMessageToTargetSession).toHaveBeenCalledWith('sess-A', 'assistant', 'Generation failed: nope');
    expect(useExecutionStore.getState().executionOwnerSessionId).toBe('sess-B');
  });

  it('completeGeneration falls back to the live owner when no origin passed', () => {
    setCurrentSessionId('sess-A');
    useExecutionStore.setState({ isGenerating: true, executionOwnerSessionId: 'sess-A' });
    useExecutionStore.getState().completeGeneration();
    expect(useExecutionStore.getState().isGenerating).toBe(false);
    expect(useExecutionStore.getState().executionOwnerSessionId).toBeNull();
  });
});

describe('executionStore - switch-back run detection', () => {
  it('records the running job per session on start and clears it on completion', () => {
    useExecutionStore.setState({ runningJobBySession: {} });
    setCurrentSessionId('sA');
    useExecutionStore.getState().startExecution('job-1', 'sA');
    // The Zustand map is the source of truth for "does this session have a run?"
    // when you switch back to it.
    expect(useExecutionStore.getState().runningJobBySession.sA).toBe('job-1');
    expect(useExecutionStore.getState().runStartedAt).toBeTypeOf('number');

    useExecutionStore.getState().completeExecution('done', 'job-1');
    expect(useExecutionStore.getState().runningJobBySession.sA).toBeUndefined();
    expect(useExecutionStore.getState().runStartedAt).toBeNull();
  });
});
