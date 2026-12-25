/**
 * executionStore tests: a composed A2UI surface that arrives AFTER the run has
 * finalized (attachSurface), and the answer never being printed twice. Shared
 * helpers: executionStore.testUtils.ts.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { useExecutionStore } from './executionStore';
import {
  mockedParse,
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

/** A composed A2UI surface of the given kind, as the late announcement carries it. */
const lateSurface = (surfaceKind: string) =>
  ({ surfaceKind, root: 'r', components: [], dataModel: {} }) as never;

// The run's answer, as both the capped task line and the completion carry it.
const FULL =
  '{ "query": "Lebanese News Collection", "results_found": 6, ' +
  '"has_results": true, "top_result_title": "Parliament Approves Reforms" }';

// The crew subprocess announces a run TWICE by design: the plain answer the
// moment the crew has it, then a second one carrying the composed A2UI surface,
// which the parent can only build once the subprocess has exited. Measured on
// one run: crew_completed 20:21:31, the UI finalized at 20:21:34, and the
// surface finished composing at 20:22:24 — 50s later. Finalization is
// once-only (a double completion double-posts, to the wrong session), so the
// second announcement was dropped and a 50-component deck rendered as raw markdown.
describe('a surface that arrives after the run has finalized', () => {
  const surface = lateSurface('presentation');

  beforeEach(() => {
    sessionState().addMessageToTargetSession.mockReturnValue('msg-1');
  });

  it('attaches the late surface to the finalized message', () => {
    setCurrentSessionId('sess-U');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-U', 'sess-U');
    // First announcement: plain text, no surface composed yet.
    useExecutionStore.getState().completeExecution('# Deck\n## Slide 1', 'job-U');

    const attached = useExecutionStore.getState().attachSurface('job-U', surface);

    expect(attached).toBe(true);
    expect(sessionState().updateMessageInTargetSession).toHaveBeenCalledWith(
      'sess-U',
      'msg-1',
      // The answer text STAYS. The reader has been looking at it for the 25-45s
      // composition took; blanking it mid-read reads as the answer being
      // retracted. (The completion path DOES drop it when the surface arrives
      // in time — there the text never rendered, so nothing is taken away.)
      { resultType: 'a2ui', resultData: surface },
    );
  });

  it('does not post a second message', () => {
    setCurrentSessionId('sess-V');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-V', 'sess-V');
    useExecutionStore.getState().completeExecution('# Deck', 'job-V');
    sessionState().addMessageToTargetSession.mockClear();

    useExecutionStore.getState().attachSurface('job-V', surface);

    expect(sessionState().addMessageToTargetSession).not.toHaveBeenCalled();
  });
});

describe('a surface that arrives after the run has finalized — once per run', () => {
  const surface = lateSurface('presentation');

  beforeEach(() => {
    sessionState().addMessageToTargetSession.mockReturnValue('msg-1');
  });

  it('accepts exactly one late surface per run', () => {
    setCurrentSessionId('sess-W');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-W', 'sess-W');
    useExecutionStore.getState().completeExecution('# Deck', 'job-W');

    expect(useExecutionStore.getState().attachSurface('job-W', surface)).toBe(true);
    // A third announcement (SSE + poller both re-delivering) must be inert.
    expect(useExecutionStore.getState().attachSurface('job-W', surface)).toBe(false);
  });

  it('is a no-op for a run it never finalized', () => {
    expect(useExecutionStore.getState().attachSurface('job-unknown', surface)).toBe(
      false,
    );
    expect(useExecutionStore.getState().attachSurface(undefined, surface)).toBe(false);
  });

  it('a run that already had its surface has nothing left to wait for', () => {
    // The light-agent path composes in-process, so its single announcement
    // already carries the surface. Nothing is left waiting.
    setCurrentSessionId('sess-X');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-X', 'sess-X');
    useExecutionStore.getState().completeExecution('# Deck', 'job-X', surface);
    sessionState().updateMessageInTargetSession.mockClear();

    // It still resolves (the message exists), but re-applying the same surface
    // changes nothing the user can see.
    useExecutionStore.getState().attachSurface('job-X', surface);
    expect(sessionState().updateMessageInTargetSession).toHaveBeenCalledWith(
      'sess-X',
      'msg-1',
      { resultType: 'a2ui', resultData: surface },
    );
  });
});

describe('a late surface never blanks what the reader is looking at', () => {
  // The completion path drops the text when the surface arrives WITH it, so the
  // same deck is not printed twice. A late surface must not apply that rule
  // retroactively: by then the answer has been on screen for the 25-45s that
  // composition took, and clearing it reads as the answer being withdrawn.
  it('leaves the message content alone', () => {
    const surface = {
      surfaceKind: 'presentation',
      root: 'r',
      components: [],
      dataModel: {},
    } as never;
    sessionState().addMessageToTargetSession.mockReturnValue('msg-late');
    setCurrentSessionId('sess-Y');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-Y', 'sess-Y');
    useExecutionStore.getState().completeExecution('# The answer', 'job-Y');

    useExecutionStore.getState().attachSurface('job-Y', surface);

    const update = sessionState().updateMessageInTargetSession.mock.calls.at(-1)[2];
    expect(update).not.toHaveProperty('content');
  });
});

// The path that dropped a composed mindmap on a real run. A flow's early
// announcement carries the last crew's raw output, which is often not
// readable text, so the run finalizes on the bare "Execution completed."
// line — and the surface, composed 14s later, needs somewhere to land. The
// message id was only registered on the branches that HAD text, so
// attachSurface found nothing and the deck was discarded after being built,
// stored and paid for.
describe('a flow finishes with no readable text, then its surface arrives', () => {
  const surface = lateSurface('mindmap');

  it('registers the run so a later surface can still land', () => {
    setCurrentSessionId('sess-F');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-F', 'sess-F');
    // No result text at all — the flow case.
    useExecutionStore.getState().completeExecution('', 'job-F');

    expect(useExecutionStore.getState().attachSurface('job-F', surface)).toBe(true);
  });

  it('POSTS the surface as its own message, since none was posted', () => {
    // No notice was written, so there is nothing to fill — the surface is the
    // whole answer and arrives as its own message.
    setCurrentSessionId('sess-G');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-G', 'sess-G');
    useExecutionStore.getState().completeExecution('', 'job-G');
    sessionState().addMessageToTargetSession.mockClear();

    useExecutionStore.getState().attachSurface('job-G', surface);

    expect(sessionState().addMessageToTargetSession).toHaveBeenCalledWith(
      'sess-G',
      'assistant',
      '',
      { executionId: 'job-G', resultType: 'a2ui', resultData: surface },
    );
  });
});

describe('a flow finishes with no readable text — the answer text', () => {
  const surface = lateSurface('mindmap');

  it('carries the answer TEXT alongside the surface', () => {
    // A flow's second announcement brings both, and they are different things:
    // the surface is a mindmap, the text is the news it was drawn from. Posting
    // the surface alone dropped half of what the run produced.
    setCurrentSessionId('sess-I');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-I', 'sess-I');
    useExecutionStore.getState().completeExecution('', 'job-I');
    sessionState().addMessageToTargetSession.mockClear();

    useExecutionStore.getState().attachSurface('job-I', surface, '# Lebanese News');

    expect(sessionState().addMessageToTargetSession).toHaveBeenCalledWith(
      'sess-I',
      'assistant',
      '# Lebanese News',
      { executionId: 'job-I', resultType: 'a2ui', resultData: surface },
    );
  });

  it('a REAL answer is still kept when the surface lands', () => {
    sessionState().addMessageToTargetSession.mockReturnValue('msg-real');
    sessionState().messages = [{ id: 'msg-real', content: '# The answer' }];
    setCurrentSessionId('sess-H');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-H', 'sess-H');
    useExecutionStore.getState().completeExecution('# The answer', 'job-H');

    useExecutionStore.getState().attachSurface('job-H', surface);

    const update = sessionState().updateMessageInTargetSession.mock.calls.at(-1)[2];
    expect(update).not.toHaveProperty('content');
  });
});

// A run posts each task's output as it completes, and the LAST task's output
// IS the run's result — so the same content arrived twice: once as the task
// summary (capped at 300 chars by summarizeTaskOutput) and again in full at
// completion.
function resetChatMessages() {
  sessionState().messages = [];
  sessionState().updateMessageInTargetSession.mockClear();
  sessionState().addMessageToTargetSession.mockClear();
}

describe('the final answer does not print twice', () => {
  beforeEach(resetChatMessages);

  it('folds the full text into the capped task message', () => {
    sessionState().messages = [
      { id: 'task-1', role: 'assistant', content: `${FULL.slice(0, 60)}…` },
    ];
    setCurrentSessionId('sess-D1');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-D1', 'sess-D1');

    useExecutionStore.getState().completeExecution(FULL, 'job-D1');

    expect(sessionState().updateMessageInTargetSession).toHaveBeenCalledWith(
      'sess-D1',
      'task-1',
      expect.objectContaining({ content: FULL, isStreaming: false }),
    );
    // and NOT posted a second time
    expect(sessionState().addMessageToTargetSession).not.toHaveBeenCalled();
  });

  it('folds it when the task message carries a "**Task** — " header', () => {
    sessionState().messages = [
      {
        id: 'task-2',
        role: 'assistant',
        content: `**Create Presentation** — ${FULL.slice(0, 60)}…`,
      },
    ];
    setCurrentSessionId('sess-D2');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-D2', 'sess-D2');

    useExecutionStore.getState().completeExecution(FULL, 'job-D2');

    expect(sessionState().addMessageToTargetSession).not.toHaveBeenCalled();
  });
});

describe('the final answer does not print twice — near misses', () => {
  beforeEach(resetChatMessages);

  it('still posts when nothing above it matches', () => {
    sessionState().messages = [
      { id: 'other', role: 'assistant', content: 'A completely different answer' },
    ];
    setCurrentSessionId('sess-D3');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-D3', 'sess-D3');

    useExecutionStore.getState().completeExecution(FULL, 'job-D3');

    expect(sessionState().addMessageToTargetSession).toHaveBeenCalled();
  });

  it('does not rewrite a rich card that happens to share an opening', () => {
    // A card carries its own meaning; only a plain task line is a candidate.
    sessionState().messages = [
      {
        id: 'card',
        role: 'assistant',
        content: FULL.slice(0, 60),
        resultType: 'a2ui',
      },
    ];
    setCurrentSessionId('sess-D4');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-D4', 'sess-D4');

    useExecutionStore.getState().completeExecution(FULL, 'job-D4');

    expect(sessionState().updateMessageInTargetSession).not.toHaveBeenCalledWith(
      'sess-D4',
      'card',
      expect.anything(),
    );
    expect(sessionState().addMessageToTargetSession).toHaveBeenCalled();
  });

  it('ignores a short line that shares a prefix by accident', () => {
    sessionState().messages = [
      { id: 'noise', role: 'assistant', content: '{ "query"…' },
    ];
    setCurrentSessionId('sess-D5');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-D5', 'sess-D5');

    useExecutionStore.getState().completeExecution(FULL, 'job-D5');

    expect(sessionState().addMessageToTargetSession).toHaveBeenCalled();
  });
});

describe('a late surface does not reprint an answer already shown', () => {
  // The second duplication: the run's text appeared immediately, then again a
  // few seconds later beneath the mindmap. The completion had folded the text
  // into the task message but registered NO message id, so attachSurface
  // treated the run as having posted nothing and posted the answer again.
  const surface = lateSurface('mindmap');

  it('attaches to the folded message instead of posting again', () => {
    sessionState().messages = [
      { id: 'task-x', role: 'assistant', content: `${FULL.slice(0, 60)}…` },
    ];
    sessionState().addMessageToTargetSession.mockClear();
    setCurrentSessionId('sess-L');
    mockedParse.mockReturnValue(null);
    useExecutionStore.getState().startExecution('job-L', 'sess-L');
    useExecutionStore.getState().completeExecution(FULL, 'job-L');

    useExecutionStore.getState().attachSurface('job-L', surface, FULL);

    expect(sessionState().updateMessageInTargetSession).toHaveBeenLastCalledWith(
      'sess-L',
      'task-x',
      { resultType: 'a2ui', resultData: surface },
    );
    // The answer is never posted as a new message — not once, not twice.
    expect(sessionState().addMessageToTargetSession).not.toHaveBeenCalled();
  });
});
