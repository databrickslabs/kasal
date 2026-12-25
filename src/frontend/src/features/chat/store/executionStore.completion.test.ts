/**
 * executionStore tests: finishing a run — completeExecution (previews, composed
 * surfaces, folding the answer into the task line), failExecution,
 * abandonExecution and the generation lifecycle. Shared helpers:
 * executionStore.testUtils.ts.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { rememberTaskOutputMessage, useExecutionStore } from './executionStore';
import {
  mockedClearMarker,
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

describe('executionStore - completeExecution surfaces the owner preview', () => {
  it('viewing owner with preview: surfaces preview, persists, finalizes, deletes snapshot', () => {
    setCurrentSessionId('sess-O');
    mockedParse.mockReturnValue(preview);
    useExecutionStore.setState({
      executionOwnerSessionId: 'sess-O',
      activeExecution: { jobId: 'j', status: 'running' },
      isExecuting: true,
      isLoading: true,
    });
    useExecutionStore.getState().completeExecution('some result');
    const s = useExecutionStore.getState();
    expect(s.previewContent).toEqual(preview);
    expect(s.previewOwnerSessionId).toBe('sess-O');
    expect(mockedSave).toHaveBeenCalledWith('sess-O', preview);
    expect(s.activeExecution).toEqual({ jobId: 'j', status: 'completed' });
    expect(s.isExecuting).toBe(false);
    expect(s.executionContext).toBeNull();
    expect(s.isLoading).toBe(false);
    expect(s.executionOwnerSessionId).toBeNull();
  });
});

describe('executionStore - completeExecution with a composed surface', () => {
  it('composed surface + previewable text: renders the a2ui surface INLINE (empty body), not the opt-in pane', () => {
    // Regression: deep-mode runs return a structured deck whose `text` trips
    // parsePreviewContent. The composed A2UI surface must still ride inline on the
    // message; it must NOT be diverted to the (hidden) preview pane, which dropped
    // it entirely (no presentation showed for deep while research worked).
    const surface = { surfaceKind: 'presentation', root: 'r', components: [], dataModel: {} } as never;
    setCurrentSessionId('sess-O');
    mockedParse.mockReturnValue(preview); // the raw text looks previewable
    useExecutionStore.getState().startExecution('job-S', 'sess-O');
    useExecutionStore.getState().completeExecution('# Deck\n## Slide 1', 'job-S', surface);
    // The inline a2ui message is posted with an EMPTY body (the surface renders the
    // deck; the raw markdown is suppressed to avoid printing it twice).
    expect(sessionState().addMessageToTargetSession).toHaveBeenCalledWith(
      'sess-O',
      'assistant',
      '',
      { executionId: 'job-S', resultType: 'a2ui', resultData: surface },
    );
    // The previewable text did NOT hijack the opt-in pane.
    expect(useExecutionStore.getState().previewContent).toBeNull();
  });

  it('composed surface + NON-previewable markdown text: still drops the raw text (no double render)', () => {
    // Regression: a Genie answer is plain markdown (a 100-row restaurant table),
    // so parsePreviewContent returns null (it is A2UI-only). The composed surface
    // renders that data as an interactive Table — the raw markdown must NOT also
    // print in the bubble above it. Formerly `surface && preview` kept the text.
    const surface = { surfaceKind: 'dashboard', root: 'r', components: [], dataModel: {} } as never;
    setCurrentSessionId('sess-O');
    mockedParse.mockReturnValue(null); // plain markdown is not A2UI-previewable
    useExecutionStore.getState().startExecution('job-T', 'sess-O');
    useExecutionStore
      .getState()
      .completeExecution('| # | Restaurant |\n|---|---|\n| 1 | Kronenhalle |', 'job-T', surface);
    expect(sessionState().addMessageToTargetSession).toHaveBeenCalledWith(
      'sess-O',
      'assistant',
      '',
      { executionId: 'job-T', resultType: 'a2ui', resultData: surface },
    );
  });
});

describe('executionStore - completeExecution, streamed text and the surface', () => {
  it('streamed text SURVIVES a composed surface: the reader was already reading it', () => {
    // Regression: composition takes tens of seconds, and chat streams the answer
    // meanwhile precisely so there is something to read. Completion assumed "a
    // surface arrived, so nothing rendered" and blanked the bubble — the answer
    // the user had been reading vanished, and for a dashboard carrying only
    // headline numbers most of the content went with it.
    const surface = { surfaceKind: 'dashboard', root: 'r', components: [], dataModel: {} } as never;
    setCurrentSessionId('sess-O');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-ST', 'sess-O');
    // The reader watched this arrive.
    useExecutionStore.getState().appendStreamChunk('job-ST', '# Comparative Analysis');

    useExecutionStore
      .getState()
      .completeExecution('# Comparative Analysis\n\nLangChain scores 4.25…', 'job-ST', surface);

    // Finalized in place: the full answer AND the surface on one message.
    expect(sessionState().updateMessageInTargetSession).toHaveBeenCalledWith(
      'sess-O',
      expect.stringContaining('stream-job-ST'),
      expect.objectContaining({
        content: '# Comparative Analysis\n\nLangChain scores 4.25…',
        isStreaming: false,
        resultType: 'a2ui',
        resultData: surface,
      }),
    );
  });

  it('nothing streamed: the surface is still the only rendering', () => {
    // The other half of the rule — never ADD something the reader never saw.
    // A fast compose shows no text at any point, so printing the prose beside
    // the surface would be the duplication the gate exists to stop.
    const surface = { surfaceKind: 'dashboard', root: 'r', components: [], dataModel: {} } as never;
    setCurrentSessionId('sess-O');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-NS', 'sess-O');

    useExecutionStore.getState().completeExecution('| # | Restaurant |', 'job-NS', surface);

    expect(sessionState().addMessageToTargetSession).toHaveBeenCalledWith(
      'sess-O',
      'assistant',
      '',
      { executionId: 'job-NS', resultType: 'a2ui', resultData: surface },
    );
  });
});

describe('executionStore - completeExecution upgrades a truncated task line', () => {
  it('a truncated task line is upgraded to the full answer EVEN when a surface exists', () => {
    // The reported bug. Every task output is posted capped at 300 chars + "…"
    // (summarizeTaskOutput), on the understanding that completion replaces it
    // with the full text. The fold was gated on `body`, which is '' whenever a
    // surface exists — so a run that composed one never attempted it and the
    // only thing left on screen was 300 characters ending mid-word ("4 = St…").
    const answer =
      '# Comparative Analysis: Core Features of Leading Agentic AI Frameworks\n\n' +
      'x'.repeat(2000);
    const truncated = `${answer.slice(0, 300).trim()}…`;
    const surface = { surfaceKind: 'dashboard', root: 'r', components: [], dataModel: {} } as never;

    setCurrentSessionId('sess-O');
    mockedParse.mockReturnValue(null);
    sessionState().messages = [{ id: 'task-msg-1', role: 'assistant', content: truncated }];
    useExecutionStore.getState().startExecution('job-TR', 'sess-O');

    useExecutionStore.getState().completeExecution(answer, 'job-TR', surface);

    // The capped line becomes the whole answer…
    expect(sessionState().updateMessageInTargetSession).toHaveBeenCalledWith(
      'sess-O',
      'task-msg-1',
      expect.objectContaining({ content: answer, isStreaming: false }),
    );
    // …and the surface attaches to that same message rather than being lost.
    expect(sessionState().updateMessageInTargetSession).toHaveBeenCalledWith(
      'sess-O',
      'task-msg-1',
      { executionId: 'job-TR', resultType: 'a2ui', resultData: surface },
    );
    // No second copy of the answer posted underneath it.
    expect(sessionState().addMessageToTargetSession).not.toHaveBeenCalled();
  });
});

describe('executionStore - completeExecution folds past later trace activity', () => {
  it('folds into the capped line even when trace activity was posted after it', () => {
    // The reason the previous fix still showed the stub. Every trace — tool
    // pill, memory read, memory write, LLM call — is an assistant message too.
    // A run that works for half a minute puts dozens of them after its own task
    // output, so a fixed "last 4 entries" window stopped reaching the capped
    // line and the full answer was posted as a second message beneath it.
    const answer = '# Catalog of Agentic AI Frameworks\n\n' + 'y'.repeat(2000);
    const capped = `${answer.slice(0, 300).trim()}…`;

    setCurrentSessionId('sess-O');
    mockedParse.mockReturnValue(null);
    sessionState().messages = [
      { id: 'task-msg-1', role: 'assistant', content: capped },
      // Activity that arrived while the task kept working.
      { id: 't1', role: 'assistant', content: '', resultType: 'trace' },
      { id: 't2', role: 'assistant', content: '', resultType: 'trace' },
      { id: 't3', role: 'assistant', content: '', resultType: 'trace' },
      { id: 't4', role: 'assistant', content: '', resultType: 'trace' },
      { id: 't5', role: 'assistant', content: '', resultType: 'trace' },
      { id: 't6', role: 'assistant', content: '', resultType: 'trace' },
    ];
    useExecutionStore.getState().startExecution('job-TW', 'sess-O');

    useExecutionStore.getState().completeExecution(answer, 'job-TW');

    expect(sessionState().updateMessageInTargetSession).toHaveBeenCalledWith(
      'sess-O',
      'task-msg-1',
      expect.objectContaining({ content: answer, isStreaming: false }),
    );
    // Not posted a second time underneath the stub.
    expect(sessionState().addMessageToTargetSession).not.toHaveBeenCalled();
  });
});

describe('executionStore - completeExecution and the registered task-output message', () => {
  it('replaces the registered task-output message, without scanning for it', () => {
    // The scan kept missing for reasons unrelated to the answer: trace pills
    // crowding its window, and a backgrounded session's messages never entering
    // the in-memory array at all (addMessageToTargetSession only appends when
    // that session is the one on screen). The producer knows the id, so
    // completion updates THAT message.
    const answer = '# Database of Successful Agentic AI Projects\n\n' + 'q'.repeat(3000);

    setCurrentSessionId('sess-O');
    mockedParse.mockReturnValue(null);
    // Deliberately EMPTY: a scan would find nothing here.
    sessionState().messages = [];
    useExecutionStore.getState().startExecution('job-REG', 'sess-O');
    rememberTaskOutputMessage('job-REG', 'task-msg-42');

    useExecutionStore.getState().completeExecution(answer, 'job-REG');

    expect(sessionState().updateMessageInTargetSession).toHaveBeenCalledWith(
      'sess-O',
      'task-msg-42',
      expect.objectContaining({ content: answer, isStreaming: false }),
    );
    expect(sessionState().addMessageToTargetSession).not.toHaveBeenCalled();
  });

  it('carries the surface onto the registered message too', () => {
    const answer = '# Report\n\n' + 'w'.repeat(3000);
    const surface = { surfaceKind: 'dashboard', root: 'r', components: [], dataModel: {} } as never;

    setCurrentSessionId('sess-O');
    mockedParse.mockReturnValue(null);
    sessionState().messages = [];
    useExecutionStore.getState().startExecution('job-REG2', 'sess-O');
    rememberTaskOutputMessage('job-REG2', 'task-msg-43');

    useExecutionStore.getState().completeExecution(answer, 'job-REG2', surface);

    expect(sessionState().updateMessageInTargetSession).toHaveBeenCalledWith(
      'sess-O',
      'task-msg-43',
      { executionId: 'job-REG2', resultType: 'a2ui', resultData: surface },
    );
  });
});

describe('executionStore - completeExecution consumes a registration once', () => {
  it('a registration is consumed once, so a later run cannot reuse it', () => {
    const answer = 'x'.repeat(3000);
    setCurrentSessionId('sess-O');
    mockedParse.mockReturnValue(null);
    sessionState().messages = [];
    rememberTaskOutputMessage('job-REG3', 'task-msg-44');

    useExecutionStore.getState().startExecution('job-REG3', 'sess-O');
    useExecutionStore.getState().completeExecution(answer, 'job-REG3');
    vi.clearAllMocks();

    // Same job id finalizing again must not rewrite a message it no longer owns.
    useExecutionStore.getState().startExecution('job-REG3', 'sess-O');
    useExecutionStore.getState().completeExecution('a different answer', 'job-REG3');

    expect(sessionState().updateMessageInTargetSession).not.toHaveBeenCalledWith(
      'sess-O',
      'task-msg-44',
      expect.anything(),
    );
  });
});

describe('executionStore - completeExecution stops the typing indicator', () => {
  it('stops the typing indicator when the answer is folded into the live bubble', () => {
    // The regression this pins: superseding skips the branch that cleared
    // `isStreaming`, and the message the fold lands on is usually the live
    // bubble itself — its streamed text IS a prefix of the final answer. The
    // run finished and the three dots kept bouncing under it.
    const answer = 'I do not have live web access in this conversation, so I cannot pull todays news.';

    setCurrentSessionId('sess-O');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-DOT', 'sess-O');
    // Tokens stream in; the bubble's content is a prefix of the final answer.
    useExecutionStore.getState().appendStreamChunk('job-DOT', answer.slice(0, 60));
    sessionState().messages = [
      { id: 'stream-job-DOT-1', role: 'assistant', content: answer.slice(0, 60) },
    ];

    useExecutionStore.getState().completeExecution(answer, 'job-DOT');

    const calls = sessionState().updateMessageInTargetSession.mock.calls;
    const cleared = calls.some(
      (c: unknown[]) => (c[2] as { isStreaming?: boolean })?.isStreaming === false,
    );
    expect(cleared).toBe(true);
  });

  it('clears a bubble left open by an earlier task when folding elsewhere', () => {
    const answer = '# Report\n\n' + 'k'.repeat(3000);

    setCurrentSessionId('sess-O');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-DOT2', 'sess-O');
    useExecutionStore.getState().appendStreamChunk('job-DOT2', 'an earlier task wrote this');
    sessionState().messages = [];
    rememberTaskOutputMessage('job-DOT2', 'task-msg-99');

    useExecutionStore.getState().completeExecution(answer, 'job-DOT2');

    const calls = sessionState().updateMessageInTargetSession.mock.calls;
    // The answer landed on the registered message…
    expect(
      calls.some((c: unknown[]) => c[1] === 'task-msg-99'),
    ).toBe(true);
    // …and the orphaned bubble stopped claiming to be typing.
    expect(
      calls.some(
        (c: unknown[]) =>
          String(c[1]).startsWith('stream-job-DOT2') &&
          (c[2] as { isStreaming?: boolean })?.isStreaming === false,
      ),
    ).toBe(true);
  });
});

describe('executionStore - completeExecution routing by owner', () => {
  it('viewing owner with preview but no active execution -> activeExecution stays null', () => {
    setCurrentSessionId('sess-O');
    mockedParse.mockReturnValue(preview);
    useExecutionStore.setState({
      executionOwnerSessionId: 'sess-O',
      activeExecution: null,
    });
    useExecutionStore.getState().completeExecution('result');
    expect(useExecutionStore.getState().activeExecution).toBeNull();
  });

  it('not viewing owner with preview: does not surface but persists and snapshots', () => {
    setCurrentSessionId('sess-VIEW');
    mockedParse.mockReturnValue(preview);
    useExecutionStore.setState({
      executionOwnerSessionId: 'sess-O',
    });
    useExecutionStore.getState().completeExecution('result');
    const s = useExecutionStore.getState();
    // preview NOT surfaced to current view
    expect(s.previewContent).toBeNull();
    expect(mockedSave).toHaveBeenCalledWith('sess-O', preview);
    expect(s.executionOwnerSessionId).toBeNull();
    // snapshot persisted with preview -> restore picks it up
    useExecutionStore.getState().restoreSessionState('sess-O');
    expect(useExecutionStore.getState().previewContent).toEqual(preview);
  });

  it('viewing owner, no preview, with ownerSession: routes text to target session', () => {
    setCurrentSessionId('sess-O');
    mockedParse.mockReturnValue(null);
    useExecutionStore.setState({ executionOwnerSessionId: 'sess-O' });
    useExecutionStore.getState().completeExecution('plain text');
    expect(sessionState().addMessageToTargetSession).toHaveBeenCalledWith(
      'sess-O',
      'assistant',
      'plain text',
      undefined, // no jobId in this legacy path -> no executionId extra
    );
  });

  it('no preview, no ownerSession: uses addMessage and does not save snapshot', () => {
    setCurrentSessionId(null);
    mockedParse.mockReturnValue(null);
    useExecutionStore.setState({ executionOwnerSessionId: null });
    useExecutionStore.getState().completeExecution('plain text');
    expect(sessionState().addMessage).toHaveBeenCalledWith('assistant', 'plain text', undefined);
    // isViewingOwner true (null === null), no snapshot delete attempted
    expect(useExecutionStore.getState().executionOwnerSessionId).toBeNull();
  });
});

describe('executionStore - completeExecution with no text or no owner', () => {
  it('empty resultText posts NOTHING — the notice was not an answer', () => {
    // "Execution completed." was a status line dressed as a reply. The
    // run-activity row already says the run finished, so it added nothing and
    // read as the answer — particularly on a flow, which lands here routinely
    // because its early announcement carries unreadable raw output.
    setCurrentSessionId('sess-O');
    useExecutionStore.setState({ executionOwnerSessionId: 'sess-O' });
    useExecutionStore.getState().completeExecution('');
    expect(sessionState().addMessageToTargetSession).not.toHaveBeenCalled();
    // parsePreviewContent not invoked because resultText falsy
    expect(mockedParse).not.toHaveBeenCalled();
  });

  it('empty resultText without an owner session posts nothing either', () => {
    setCurrentSessionId(null);
    useExecutionStore.setState({ executionOwnerSessionId: null });
    useExecutionStore.getState().completeExecution('');
    expect(sessionState().addMessage).not.toHaveBeenCalled();
  });

  it('preview parsed but ownerSession falsy: surfaces preview without persisting (line 189 false branch)', () => {
    setCurrentSessionId(null);
    mockedParse.mockReturnValue(preview);
    useExecutionStore.setState({ executionOwnerSessionId: null });
    useExecutionStore.getState().completeExecution('result');
    // isViewingOwner true (null===null) so preview surfaced...
    expect(useExecutionStore.getState().previewContent).toEqual(preview);
    // ...but ownerSession falsy so no persistence
    expect(mockedSave).not.toHaveBeenCalled();
  });
});

describe('executionStore - completeExecution while not viewing the owner', () => {
  it('not viewing owner and ownerSession falsy: no snapshot, no finalize (line 227 else-if false)', () => {
    setCurrentSessionId('sess-VIEW');
    mockedParse.mockReturnValue(null);
    useExecutionStore.setState({
      executionOwnerSessionId: null,
      isExecuting: true,
    });
    useExecutionStore.getState().completeExecution('plain');
    // ownerSession null -> addMessage path
    expect(sessionState().addMessage).toHaveBeenCalledWith('assistant', 'plain', undefined);
    // neither isViewingOwner (VIEW !== null) nor else-if (ownerSession null) -> state untouched
    expect(useExecutionStore.getState().isExecuting).toBe(true);
    expect(useExecutionStore.getState().hasActiveExecution('sess-VIEW')).toBe(false);
  });

  it('not viewing owner, no preview text: snapshots with null preview', () => {
    setCurrentSessionId('sess-VIEW');
    mockedParse.mockReturnValue(null);
    useExecutionStore.setState({ executionOwnerSessionId: 'sess-O' });
    useExecutionStore.getState().completeExecution('plain');
    expect(sessionState().addMessageToTargetSession).toHaveBeenCalledWith(
      'sess-O',
      'assistant',
      'plain',
      undefined,
    );
    expect(useExecutionStore.getState().executionOwnerSessionId).toBeNull();
    // snapshot has null preview, restore yields null
    useExecutionStore.getState().restoreSessionState('sess-O');
    expect(useExecutionStore.getState().previewContent).toBeNull();
  });
});

describe('executionStore - failExecution', () => {
  it('with ownerSession routes failure message to target session', () => {
    setCurrentSessionId('sess-O');
    useExecutionStore.setState({
      executionOwnerSessionId: 'sess-O',
      activeExecution: { jobId: 'j', status: 'running' },
      isExecuting: true,
      isLoading: true,
    });
    useExecutionStore.getState().failExecution('boom');
    expect(sessionState().addMessageToTargetSession).toHaveBeenCalledWith(
      'sess-O',
      'assistant',
      'Execution failed: boom', undefined,
    );
    const s = useExecutionStore.getState();
    expect(s.activeExecution).toEqual({ jobId: 'j', status: 'failed' });
    expect(s.isExecuting).toBe(false);
    expect(s.executionOwnerSessionId).toBeNull();
  });

  it('viewing owner but no active execution -> activeExecution null', () => {
    setCurrentSessionId('sess-O');
    useExecutionStore.setState({
      executionOwnerSessionId: 'sess-O',
      activeExecution: null,
    });
    useExecutionStore.getState().failExecution('err');
    expect(useExecutionStore.getState().activeExecution).toBeNull();
  });

  it('without ownerSession uses addMessage', () => {
    setCurrentSessionId(null);
    useExecutionStore.setState({ executionOwnerSessionId: null });
    useExecutionStore.getState().failExecution('oops');
    expect(sessionState().addMessage).toHaveBeenCalledWith(
      'assistant',
      'Execution failed: oops', undefined,
    );
  });

  it('not viewing owner snapshots and clears owner', () => {
    setCurrentSessionId('sess-VIEW');
    useExecutionStore.setState({ executionOwnerSessionId: 'sess-O' });
    useExecutionStore.getState().failExecution('bad');
    expect(useExecutionStore.getState().executionOwnerSessionId).toBeNull();
    // snapshot exists for sess-O with running flags false
    expect(useExecutionStore.getState().hasActiveExecution('sess-O')).toBe(false);
  });

  it('not viewing owner and ownerSession falsy: no snapshot/finalize (line 269 else-if false)', () => {
    setCurrentSessionId('sess-VIEW');
    useExecutionStore.setState({ executionOwnerSessionId: null, isExecuting: true });
    useExecutionStore.getState().failExecution('bad');
    expect(sessionState().addMessage).toHaveBeenCalledWith(
      'assistant',
      'Execution failed: bad', undefined,
    );
    expect(useExecutionStore.getState().isExecuting).toBe(true);
  });
});

describe('executionStore - abandonExecution (gone job: deleted / different workspace)', () => {
  it('clears the live slot, the reconnect marker, and the owner mapping — with NO chat message', () => {
    setCurrentSessionId('sess-AB');
    useExecutionStore.getState().startExecution('job-AB', 'sess-AB');
    // sanity: the run is live + tracked + persisted
    expect(useExecutionStore.getState().isExecuting).toBe(true);
    expect(useExecutionStore.getState().runningJobBySession['sess-AB']).toBe('job-AB');
    expect(useExecutionStore.getState().jobOwnerOf('job-AB')).toBe('sess-AB');

    mockedClearMarker.mockClear();
    useExecutionStore.getState().abandonExecution('job-AB');

    const s = useExecutionStore.getState();
    expect(s.activeExecution).toBeNull();
    expect(s.isExecuting).toBe(false);
    expect(s.isLoading).toBe(false);
    expect(s.executionOwnerSessionId).toBeNull();
    expect(s.runningJobBySession['sess-AB']).toBeUndefined();
    expect(s.jobOwnerOf('job-AB')).toBeNull();
    // Durable IndexedDB reconnect marker dropped so a refresh can't resurrect it.
    expect(mockedClearMarker).toHaveBeenCalledWith('sess-AB');
    // A gone run is NOT a failure — no message is posted to the chat.
    expect(sessionState().addMessageToTargetSession).not.toHaveBeenCalled();
    expect(sessionState().addMessage).not.toHaveBeenCalled();
  });

  it('is idempotent — a second call (e.g. a late poller jobNotFound) is a no-op', () => {
    setCurrentSessionId('sess-AB2');
    useExecutionStore.getState().startExecution('job-AB2', 'sess-AB2');
    useExecutionStore.getState().abandonExecution('job-AB2');
    mockedClearMarker.mockClear();
    useExecutionStore.getState().abandonExecution('job-AB2');
    expect(mockedClearMarker).not.toHaveBeenCalled();
  });

  it('ignores an untracked job id', () => {
    mockedClearMarker.mockClear();
    useExecutionStore.getState().abandonExecution('never-started');
    expect(mockedClearMarker).not.toHaveBeenCalled();
  });

  it('scrubs a BACKGROUNDED session snapshot without touching the live slot', () => {
    // sess-bg's run is backgrounded (we are viewing sess-view); startExecution
    // parks a snapshot with running flags for it.
    setCurrentSessionId('sess-view');
    useExecutionStore.setState({ executionOwnerSessionId: 'sess-view' });
    useExecutionStore.getState().startExecution('job-bg', 'sess-bg');
    expect(useExecutionStore.getState().hasActiveExecution('sess-bg')).toBe(true);

    mockedClearMarker.mockClear();
    useExecutionStore.getState().abandonExecution('job-bg');

    const s = useExecutionStore.getState();
    // Backgrounded session no longer reports a running execution...
    expect(s.hasActiveExecution('sess-bg')).toBe(false);
    expect(s.runningJobBySession['sess-bg']).toBeUndefined();
    expect(s.jobOwnerOf('job-bg')).toBeNull();
    expect(mockedClearMarker).toHaveBeenCalledWith('sess-bg');
    // ...and the live slot (sess-view) is untouched.
    expect(s.executionOwnerSessionId).toBe('sess-view');
  });
});

describe('executionStore - generation lifecycle: start and complete', () => {
  it('startGeneration with provided sessionId', () => {
    useExecutionStore.getState().startGeneration('sess-G');
    const s = useExecutionStore.getState();
    expect(s.executionOwnerSessionId).toBe('sess-G');
    expect(s.isGenerating).toBe(true);
    expect(s.isLoading).toBe(true);
  });

  it('startGeneration falls back to current session', () => {
    setCurrentSessionId('sess-cur');
    useExecutionStore.getState().startGeneration();
    expect(useExecutionStore.getState().executionOwnerSessionId).toBe('sess-cur');
  });

  it('completeGeneration viewing owner finalizes and deletes snapshot', () => {
    setCurrentSessionId('sess-O');
    useExecutionStore.setState({
      executionOwnerSessionId: 'sess-O',
      isGenerating: true,
      isLoading: true,
    });
    useExecutionStore.getState().completeGeneration();
    const s = useExecutionStore.getState();
    expect(s.isGenerating).toBe(false);
    expect(s.isLoading).toBe(false);
    expect(s.executionOwnerSessionId).toBeNull();
  });

  it('completeGeneration viewing owner with null ownerSession (no delete)', () => {
    setCurrentSessionId(null);
    useExecutionStore.setState({ executionOwnerSessionId: null, isGenerating: true });
    useExecutionStore.getState().completeGeneration();
    expect(useExecutionStore.getState().isGenerating).toBe(false);
  });

  it('completeGeneration not viewing owner snapshots and clears owner', () => {
    setCurrentSessionId('sess-VIEW');
    useExecutionStore.setState({ executionOwnerSessionId: 'sess-O' });
    useExecutionStore.getState().completeGeneration();
    expect(useExecutionStore.getState().executionOwnerSessionId).toBeNull();
    expect(useExecutionStore.getState().hasActiveExecution('sess-O')).toBe(false);
  });

  it('completeGeneration not viewing owner & ownerSession falsy: no-op (line 305 else-if false)', () => {
    setCurrentSessionId('sess-VIEW');
    useExecutionStore.setState({ executionOwnerSessionId: null, isGenerating: true });
    useExecutionStore.getState().completeGeneration();
    // not viewing owner (VIEW !== null) and ownerSession null -> untouched
    expect(useExecutionStore.getState().isGenerating).toBe(true);
  });
});

describe('executionStore - generation lifecycle: failGeneration', () => {
  it('failGeneration with ownerSession routes message and finalizes when viewing', () => {
    setCurrentSessionId('sess-O');
    useExecutionStore.setState({
      executionOwnerSessionId: 'sess-O',
      isGenerating: true,
      isLoading: true,
    });
    useExecutionStore.getState().failGeneration('gen err');
    expect(sessionState().addMessageToTargetSession).toHaveBeenCalledWith(
      'sess-O',
      'assistant',
      'Generation failed: gen err',
    );
    const s = useExecutionStore.getState();
    expect(s.isGenerating).toBe(false);
    expect(s.executionOwnerSessionId).toBeNull();
  });

  it('failGeneration without ownerSession uses addMessage', () => {
    setCurrentSessionId(null);
    useExecutionStore.setState({ executionOwnerSessionId: null });
    useExecutionStore.getState().failGeneration('x');
    expect(sessionState().addMessage).toHaveBeenCalledWith(
      'assistant',
      'Generation failed: x',
    );
  });

  it('failGeneration not viewing owner snapshots and clears owner', () => {
    setCurrentSessionId('sess-VIEW');
    useExecutionStore.setState({ executionOwnerSessionId: 'sess-O' });
    useExecutionStore.getState().failGeneration('err');
    expect(useExecutionStore.getState().executionOwnerSessionId).toBeNull();
    expect(useExecutionStore.getState().hasActiveExecution('sess-O')).toBe(false);
  });

  it('failGeneration not viewing owner & ownerSession falsy: no-op (line 342 else-if false)', () => {
    setCurrentSessionId('sess-VIEW');
    useExecutionStore.setState({ executionOwnerSessionId: null, isGenerating: true });
    useExecutionStore.getState().failGeneration('err');
    expect(sessionState().addMessage).toHaveBeenCalledWith(
      'assistant',
      'Generation failed: err',
    );
    expect(useExecutionStore.getState().isGenerating).toBe(true);
  });
});
