/**
 * A trace event becomes chat messages through renderTrace.
 *
 * These run the real session and execution stores (only persistence is
 * faked), so what is counted is the conversation itself.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';

const persisted = vi.hoisted(() => ({ addMessageToSession: vi.fn(async () => {}) }));

vi.mock('../../persistence/sessionApi', () => ({
  initDb: vi.fn(async () => {}),
  assignUngroupedSessions: vi.fn(async () => {}),
  createSession: vi.fn(),
  listSessions: vi.fn(async () => []),
  deleteSession: vi.fn(async () => {}),
  renameSession: vi.fn(async () => {}),
  getSessionMessages: vi.fn(async () => []),
  addMessageToSession: persisted.addMessageToSession,
  updateMessageInSession: vi.fn(async () => {}),
  clearSessionMessages: vi.fn(async () => {}),
  saveSessionPreview: vi.fn(async () => {}),
  getSessionPreview: vi.fn(async () => undefined),
  deleteSessionPreview: vi.fn(async () => {}),
  setSessionRunningJob: vi.fn(async () => {}),
  getSessionRunningJob: vi.fn(async () => null),
  clearSessionRunningJob: vi.fn(async () => {}),
}));
vi.mock('../../utils/sessionPreview', () => ({
  deriveSessionPreviews: vi.fn(async () => ({ history: [], current: null })),
}));

import { useSessionStore } from '../../../../app/sessions/sessionStore';
import { useExecutionStore } from '../../store/executionStore';
import { createRunStreamBook, type RunStreamBook } from './runStreamBook';
import { renderTrace } from './traceRendering';

const toolCall = (jobId: string, id?: number) => ({
  id,
  job_id: jobId,
  event_type: 'tool_usage',
  output: { extra_data: { tool_name: 'Search', tool_args: '{"q": "kasal"}' } },
});
const toolResult = (jobId: string, id?: number) => ({
  id,
  job_id: jobId,
  event_type: 'search_run',
  output: { tool_name: 'Search', input: { q: 'kasal' }, content: 'Three hits' },
});

const messages = () => useSessionStore.getState().messages;
const traceKinds = () =>
  messages()
    .filter((m) => m.resultType === 'trace')
    .map((m) => (m.resultData as { kind: string }).kind);

let book: RunStreamBook;

beforeEach(() => {
  vi.clearAllMocks();
  book = createRunStreamBook();
  book.jobOwners.set('job-1', 's-1');
  useSessionStore.setState({ currentSessionId: 's-1', messages: [] });
  useExecutionStore.setState({ executionOwnerSessionId: null });
});

describe('tool pills', () => {
  it('pairs a tool call and its result into one pill, promoted to the result', () => {
    renderTrace(book, '', toolCall('job-1'));
    renderTrace(book, '', toolResult('job-1'));

    expect(traceKinds()).toEqual(['tool_result']);
    // resultType is re-sent with the promotion, so the stored row stays a trace.
    expect(messages()[0].resultType).toBe('trace');
  });

  it('keeps the result pill when the call arrives after it', () => {
    renderTrace(book, '', toolResult('job-1'));
    renderTrace(book, '', toolCall('job-1'));

    expect(traceKinds()).toEqual(['tool_result']);
  });

  it('renders a trace id only once, whichever transport delivers it', () => {
    renderTrace(book, '', toolCall('job-1', 7));
    book.tracePills.clear(); // a second delivery must not lean on pill pairing
    renderTrace(book, '', toolCall('job-1', 7));

    expect(traceKinds()).toEqual(['tool_call']);
  });
});

describe('routing', () => {
  it('posts to the session that started the job, not the one on screen', () => {
    book.jobOwners.set('job-bg', 's-bg');

    renderTrace(book, '', toolCall('job-bg'));

    expect(messages()).toHaveLength(0);
    expect(persisted.addMessageToSession).toHaveBeenCalledWith(
      's-bg',
      expect.objectContaining({ resultType: 'trace', sessionId: 's-bg' }),
    );
  });
});

describe('task headers', () => {
  const started = {
    job_id: 'job-1',
    event_type: 'task_started',
    event_source: 'Researcher',
    trace_metadata: { task_name: 'Research the market' },
  };
  const completed = {
    job_id: 'job-1',
    event_type: 'task_completed',
    trace_metadata: { task_name: 'Research the market' },
    output: 'The market is growing.',
  };

  it('posts one header per task and leaves the label off that task\'s body', () => {
    renderTrace(book, '', started);
    renderTrace(book, '', started); // the poller re-delivers it
    renderTrace(book, '', completed);

    expect(messages().map((m) => m.content)).toEqual(['**Researcher**', 'The market is growing.']);
  });

  it('labels a task body that was never announced', () => {
    renderTrace(book, '', completed);

    expect(messages().map((m) => m.content)).toEqual(['**Research the market** — The market is growing.']);
  });
});
