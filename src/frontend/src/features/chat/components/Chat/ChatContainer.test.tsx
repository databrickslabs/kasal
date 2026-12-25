import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, fireEvent } from '@testing-library/react';
import ChatContainer from './ChatContainer';
import { liveStepLine } from './runProgressUtils';
import { makeEvent, makeProcessedTraces } from '../Preview/testTraceFixture';

// The expanded activity is the run's trace, fetched by job id. Mocked so these
// tests stay about the container (header, Stop, expand, pane hand-off).
const mockTimeline = vi.fn(() => ({ processed: makeProcessedTraces(), loading: false }));
vi.mock('../../hooks/useRunTimeline', () => ({
  useRunTimeline: (...args: unknown[]) => mockTimeline(...(args as [])),
}));
import type { ChatMessage as ChatMessageType } from '../../types/chat';

// Stub the heavy children so we can isolate ChatContainer logic. The run/
// generation status + Stop control now live INSIDE ChatInput, so the mock
// surfaces the forwarded props for assertions.
vi.mock('./ChatInput', () => ({
  default: (props: {
    onSend: (m: string) => void;
    disabled?: boolean;
    isExecuting?: boolean;
    isGenerating?: boolean;
    onStopExecution?: () => void;
  }) => (
    <div>
      <textarea aria-label="Chat composer" readOnly={props.disabled} />
      <button data-testid="chat-input" disabled={props.disabled} onClick={() => props.onSend('typed')}>
        input
      </button>
      {props.isExecuting && <span data-testid="input-executing">running</span>}
      {props.isGenerating && <span data-testid="input-generating">generating</span>}
      {props.isExecuting && props.onStopExecution && (
        <button data-testid="input-stop" aria-label="Stop execution" onClick={props.onStopExecution}>
          stop
        </button>
      )}
    </div>
  ),
}));

vi.mock('./ChatMessage', () => ({
  default: (props: { message: ChatMessageType; onCommand: (c: string) => void }) => (
    <button data-testid={`msg-${props.message.id}`} onClick={() => props.onCommand('cmd')}>
      {props.message.content}
    </button>
  ),
  // RunProgress's timeline uses formatDurationMs for each step.
  formatDurationMs: (ms?: number) => (typeof ms === 'number' ? `${ms}ms` : null),
  // The crew structure card is mounted inside the run-activity container.
  GenerationCompleteCard: (props: { messageId: string }) => (
    <div data-testid={`crew-card-${props.messageId}`}>crew card</div>
  ),
}));

// jsdom lacks scrollIntoView
beforeEach(() => {
  Element.prototype.scrollIntoView = vi.fn();
});

const msg = (id: string, content = 'hi'): ChatMessageType =>
  ({ id, role: 'assistant', content, timestamp: new Date() } as ChatMessageType);

const baseProps = {
  onSend: vi.fn(),
  isLoading: false,
  models: [],
  selectedModel: '',
  onModelChange: vi.fn(),
};

it('focuses the replacement composer after the first send, without stealing focus on replies', () => {
  const { rerender } = render(<ChatContainer {...baseProps} messages={[]} />);
  const landingInput = screen.getByRole('textbox');
  landingInput.focus();
  fireEvent.click(screen.getByTestId('chat-input'));
  rerender(<ChatContainer {...baseProps} messages={[msg('user')]} isLoading />);
  expect(screen.getByRole('textbox')).not.toBe(landingInput);
  expect(screen.getByRole('textbox')).toHaveFocus();
  screen.getByTestId('msg-user').focus();
  rerender(<ChatContainer {...baseProps} messages={[msg('user'), msg('reply')]} />);
  expect(screen.getByTestId('msg-user')).toHaveFocus();
});

describe('ChatContainer — the run activity sits above its answer', () => {
  const trace = (id: string) => ({
    id,
    role: 'assistant' as const,
    content: '',
    resultType: 'trace',
    resultData: { kind: 'tool_result', label: 'Memory', sublabel: 'context retrieved' },
  });

  it('renders the activity between the question and the answer', () => {
    // Tokens open the answer bubble on the model's first word, which is often
    // before any trace arrives — so anchoring the activity at its first trace
    // put it BELOW the finished answer, reading as though the work happened
    // after the reply.
    const messages = [
      { id: 'u1', role: 'user' as const, content: 'gather latest swiss news from today.' },
      { id: 'a1', role: 'assistant' as const, content: 'Here is what I found.' },
      trace('t1'),
    ];

    const { container } = render(<ChatContainer {...baseProps} messages={messages} />);

    const text = container.textContent || '';
    const question = text.indexOf('gather latest swiss news');
    const activity = text.indexOf('Run activity');
    const answer = text.indexOf('Here is what I found');

    expect(question).toBeGreaterThanOrEqual(0);
    expect(activity).toBeGreaterThan(question);
    expect(activity).toBeLessThan(answer);
  });

  it('renders it once, not once per trace', () => {
    const messages = [
      { id: 'u1', role: 'user' as const, content: 'a question' },
      trace('t1'),
      { id: 'a1', role: 'assistant' as const, content: 'an answer' },
      trace('t2'),
    ];

    const { container } = render(<ChatContainer {...baseProps} messages={messages} />);

    const occurrences = (container.textContent || '').split('Run activity').length - 1;
    expect(occurrences).toBe(1);
  });

  it('does not render an activity block for a turn that had none', () => {
    const messages = [
      { id: 'u1', role: 'user' as const, content: 'hello' },
      { id: 'a1', role: 'assistant' as const, content: 'hi there' },
    ];

    const { container } = render(<ChatContainer {...baseProps} messages={messages} />);

    expect(container.textContent).not.toContain('Run activity');
  });
});

describe('ChatContainer', () => {
  it('renders the empty state (greeting + input) when no messages and not executing', () => {
    render(<ChatContainer {...baseProps} messages={[]} />);
    expect(screen.getByText('What can I help you with?')).toBeInTheDocument();
    expect(screen.getByTestId('chat-input')).toBeInTheDocument();
  });

  it('holds the greeting while hydrating (restoring a session on refresh)', () => {
    // With no messages YET but a session being restored, the empty greeting must
    // not flash — the input still renders, but not the "new chat" greeting.
    render(<ChatContainer {...baseProps} messages={[]} hydrating />);
    expect(screen.queryByText('What can I help you with?')).not.toBeInTheDocument();
    expect(screen.getByTestId('chat-input')).toBeInTheDocument();
  });

  it('renders the conversation list when messages exist', () => {
    render(<ChatContainer {...baseProps} messages={[msg('a'), msg('b')]} />);
    expect(screen.getByTestId('msg-a')).toBeInTheDocument();
    expect(screen.getByTestId('msg-b')).toBeInTheDocument();
    // not the empty greeting
    expect(screen.queryByText('What can I help you with?')).not.toBeInTheDocument();
  });

  it('forwards executing state + Stop handler to the input (no top banner)', () => {
    const onStopExecution = vi.fn();
    render(
      <ChatContainer
        {...baseProps}
        messages={[]}
        isExecuting
        onStopExecution={onStopExecution}
      />,
    );
    // The old top-of-screen banner is gone; status lives in the input.
    expect(screen.queryByText('Running crew...')).not.toBeInTheDocument();
    expect(screen.getByTestId('input-executing')).toBeInTheDocument();
    fireEvent.click(screen.getByTestId('input-stop'));
    expect(onStopExecution).toHaveBeenCalled();
  });

  it('does not surface executing state in the input when not executing', () => {
    render(<ChatContainer {...baseProps} messages={[msg('a')]} />);
    expect(screen.queryByTestId('input-executing')).not.toBeInTheDocument();
    expect(screen.queryByTestId('input-stop')).not.toBeInTheDocument();
  });

  it('forwards generating state to the input', () => {
    render(<ChatContainer {...baseProps} messages={[msg('a')]} isGenerating />);
    expect(screen.queryByText('Generating crew...')).not.toBeInTheDocument();
    expect(screen.getByTestId('input-generating')).toBeInTheDocument();
  });

  it('handleCommand uses onCommand when provided', () => {
    const onCommand = vi.fn();
    render(<ChatContainer {...baseProps} messages={[msg('a')]} onCommand={onCommand} />);
    fireEvent.click(screen.getByTestId('msg-a'));
    expect(onCommand).toHaveBeenCalledWith('cmd');
  });

  it('handleCommand falls back to onSend when onCommand is not provided', () => {
    const onSend = vi.fn();
    render(<ChatContainer {...baseProps} onSend={onSend} messages={[msg('a')]} />);
    fireEvent.click(screen.getByTestId('msg-a'));
    expect(onSend).toHaveBeenCalledWith('cmd');
  });

  it('renders the reopen-preview pill above the composer (conversation + empty state) and wires the click', () => {
    const onReopenPreview = vi.fn();
    // Conversation state.
    const { unmount } = render(
      <ChatContainer {...baseProps} messages={[msg('a')]} showReopenPreview onReopenPreview={onReopenPreview} />,
    );
    fireEvent.click(screen.getByText('Show preview'));
    expect(onReopenPreview).toHaveBeenCalledTimes(1);
    unmount();
    // Empty state shows it too (e.g. a restored session whose deliverable persisted).
    render(<ChatContainer {...baseProps} messages={[]} showReopenPreview onReopenPreview={onReopenPreview} />);
    expect(screen.getByText('Show preview')).toBeInTheDocument();
  });

  it('hides the reopen-preview pill when not armed', () => {
    render(<ChatContainer {...baseProps} messages={[msg('a')]} />);
    expect(screen.queryByText('Show preview')).not.toBeInTheDocument();
  });

  it('disables the input while loading', () => {
    render(<ChatContainer {...baseProps} messages={[]} isLoading />);
    expect(screen.getByTestId('chat-input')).toBeDisabled();
  });
});

describe('liveStepLine — the live header one-liner', () => {
  const step = (over: Record<string, unknown>) =>
    ({ label: 'Tool', kind: 'tool_call', ...over } as never);

  it('Memory steps surface the retrieved context, falling back to the sublabel', () => {
    expect(liveStepLine(step({ label: 'Memory', detail: 'ctx line\nmore' }))).toEqual({
      name: 'Memory',
      line: 'ctx line',
    });
    expect(liveStepLine(step({ label: 'Memory', sublabel: 'context retrieved' }))).toEqual({
      name: 'Memory',
      line: 'context retrieved',
    });
  });

  it('other steps prefer the sublabel and fall back to the detail', () => {
    expect(liveStepLine(step({ sublabel: 'query', detail: 'full' })).line).toBe('query');
    expect(liveStepLine(step({ detail: 'full output' })).line).toBe('full output');
  });

  it('returns an empty line when the step has no text at all (or only blanks)', () => {
    expect(liveStepLine(step({})).line).toBe('');
    expect(liveStepLine(step({ sublabel: '\n  \n' })).line).toBe('');
  });

  it('truncates the line to 100 characters', () => {
    const { line } = liveStepLine(step({ sublabel: 'y'.repeat(140) }));
    expect(line).toBe(`${'y'.repeat(100)}…`);
  });
});

beforeEach(() => {
  // Each test states the run it expects; without this a fixture set by the
  // previous one leaks into the next.
  mockTimeline.mockReturnValue({ processed: makeProcessedTraces(), loading: false });
});

describe('ChatContainer — run-activity container (RunProgress)', () => {
  let runNumber = 0;
  beforeEach(() => { runNumber += 1; });
  const traceMsg = (id: string, label: string, extra: Record<string, unknown> = {}): ChatMessageType =>
    ({
      id,
      role: 'assistant',
      content: '',
      timestamp: new Date(),
      // The run these traces belong to: the expanded activity is read from the
      // trace API by this id.
      executionId: `activity-test-${runNumber}`,
      resultType: 'trace',
      resultData: { label, kind: 'tool_result', durationMs: 100, ...extra },
    } as unknown as ChatMessageType);

  it('shows a live "Thinking…" indicator with animated dots while generating', () => {
    render(<ChatContainer {...baseProps} messages={[msg('u', 'q')]} isGenerating />);
    const label = screen.getByText(/Thinking/);
    expect(label).toBeInTheDocument();
    expect(label.querySelector('.kasal-thinking-dots')).not.toBeNull();
    expect(screen.queryByLabelText('Stop execution')).toBeNull();
    expect(screen.queryByTestId('trace-group')).toBeNull();
  });

  it('while executing with traces: live header, Stop, and an expandable thinking stream (friendly phases)', () => {
    const onStop = vi.fn();
    render(
      <ChatContainer
        {...baseProps}
        messages={[
          msg('u', 'q'),
          traceMsg('t1', 'PerplexityTool', { sublabel: 'find stock photos' }),
          traceMsg('t2', 'Memory', { detail: 'recalled 3 items' }),
          traceMsg('t3', 'ScrapeTool'),
        ]}
        isExecuting
        onStopExecution={onStop}
      />,
    );
    // The header tracks the LATEST step (no static "Working…" once traces exist).
    expect(screen.queryByText('Working…')).toBeNull();
    fireEvent.click(screen.getByLabelText('Stop execution'));
    expect(screen.getByLabelText('Stop execution')).toHaveAttribute('data-testid', 'input-stop');
    expect(screen.getAllByLabelText('Stop execution')).toHaveLength(1);
    expect(onStop).toHaveBeenCalledTimes(1);
    // collapsed by default → the timeline is hidden.
    expect(screen.queryByText('postgres_execute_sql (output)')).toBeNull();
    // expand → the run's OWN events, named as the trace timeline names them.
    fireEvent.click(screen.getByLabelText('Expand run activity'));
    expect(screen.getByText('postgres_execute_sql (output)')).toBeInTheDocument();
    expect(screen.getByText('LLM Request — KAT-Coder (3,585 chars)')).toBeInTheDocument();
    expect(screen.getByText('Database Researcher and Data Storage Specialist')).toBeInTheDocument();
    // toggling closed again (Collapse label) hides it.
    fireEvent.click(screen.getByLabelText('Collapse run activity'));
    expect(screen.queryByText('postgres_execute_sql (output)')).toBeNull();
  });

  it('live header shows the latest step name + first line of its query (one-liner)', () => {
    render(
      <ChatContainer
        {...baseProps}
        messages={[
          msg('u', 'q'),
          traceMsg('t1', 'Search memory', { sublabel: 'oil price benchmarks\nsecond line ignored' }),
        ]}
        isExecuting
      />,
    );
    expect(screen.getByText('Search memory')).toBeInTheDocument();
    // Only the FIRST line of the sublabel, prefixed with an em dash.
    expect(screen.getByText(/—\s*oil price benchmarks/)).toBeInTheDocument();
    expect(screen.queryByText(/second line ignored/)).toBeNull();
  });

  it('live header shows the first line of the retrieved Memory context (not the generic sublabel)', () => {
    render(
      <ChatContainer
        {...baseProps}
        messages={[
          msg('u', 'q'),
          traceMsg('m1', 'Memory', {
            sublabel: 'context retrieved',
            detail: 'WTI closed at $78.12 yesterday\nBrent at $82.40',
          }),
        ]}
        isExecuting
      />,
    );
    expect(screen.getByText('Memory')).toBeInTheDocument();
    expect(screen.getByText(/—\s*WTI closed at \$78\.12 yesterday/)).toBeInTheDocument();
    expect(screen.queryByText(/Brent at/)).toBeNull();
  });

  it('expands into the thinking stream (no per-step "Show context" toggle)', () => {
    // Not executing → no live header one-liner, so the content appears once.
    render(
      <ChatContainer
        {...baseProps}
        messages={[msg('u'), traceMsg('e1', 'EchoTool', { sublabel: 'same text', detail: 'extra context' })]}
      />,
    );
    mockTimeline.mockReturnValue({
      processed: makeProcessedTraces([makeEvent({ description: 'EchoTool (output)' })]),
      loading: false,
    });
    fireEvent.click(screen.getByLabelText('Expand run activity'));
    // A tool nothing has a friendly name for keeps its own name — there is no
    // labeller left to guess, and so nothing left to fall through to raw JSON.
    expect(screen.getByText('EchoTool (output)')).toBeInTheDocument();
    expect(screen.queryByLabelText('Show context for EchoTool')).toBeNull();
  });

  it('renders each tool call as its own step in the thinking stream', () => {
    render(
      <ChatContainer
        {...baseProps}
        messages={[msg('u'), traceMsg('p1', 'PerplexityTool', { sublabel: 'q1' }), traceMsg('p2', 'PerplexityTool', { sublabel: 'q2' })]}
      />,
    );
    mockTimeline.mockReturnValue({
      processed: makeProcessedTraces([
        makeEvent({ description: 'perplexity_search (input)', traceId: 1 }),
        makeEvent({ description: 'perplexity_search (output)', traceId: 2 }),
      ]),
      loading: false,
    });
    fireEvent.click(screen.getByLabelText('Expand run activity'));
    // Each call is its own row — the pair a tool call actually writes.
    expect(screen.getByText('perplexity_search (input)')).toBeInTheDocument();
    expect(screen.getByText('perplexity_search (output)')).toBeInTheDocument();
  });

  it('keeps non-tool_result steps (pending calls, events) visible after the run completes', () => {
    // Regression: anything shown while the run streamed must not vanish when it
    // ends — the timeline previously filtered to kind==='tool_result' only.
    render(
      <ChatContainer
        {...baseProps}
        messages={[
          msg('u', 'q'),
          traceMsg('c1', 'ScrapeTool', { kind: 'tool_call', sublabel: 'fetching the page' }),
          traceMsg('e1', "⚠ MCP server 'x': HTTP 403 - Forbidden", { kind: 'event' }),
          traceMsg('r1', 'Memory', { detail: 'recalled 3 items' }),
        ]}
      />,
    );
    mockTimeline.mockReturnValue({
      processed: makeProcessedTraces([
        makeEvent({ description: 'scrape_website (input)', traceId: 1 }),
        makeEvent({ type: 'tool_error', description: "⚠ MCP server 'x': HTTP 403 - Forbidden", traceId: 2 }),
        makeEvent({ type: 'memory_retrieval', description: 'Memory Read — 3 results', traceId: 3 }),
      ]),
      loading: false,
    });
    fireEvent.click(screen.getByLabelText('Expand run activity'));
    expect(screen.getByText('scrape_website (input)')).toBeInTheDocument(); // the pending call
    expect(screen.getByText(/HTTP 403/)).toBeInTheDocument(); // the event
    expect(screen.getByText('Memory Read — 3 results')).toBeInTheDocument(); // the result
  });

  it('clicking a step ROW opens that step in the preview pane (focusStep passed through)', () => {
    const onShowRunInPane = vi.fn();
    render(
      <ChatContainer
        {...baseProps}
        messages={[msg('u'), traceMsg('m1', 'Memory', { sublabel: 'context retrieved', detail: 'WTI closed at $78.12' })]}
        onShowRunInPane={onShowRunInPane}
      />,
    );
    mockTimeline.mockReturnValue({
      processed: makeProcessedTraces([
        makeEvent({ type: 'memory_retrieval', description: 'Memory Read — 3 results', output: 'WTI closed at $78.12' }),
      ]),
      loading: false,
    });
    fireEvent.click(screen.getByLabelText('Expand run activity'));
    fireEvent.click(screen.getByText('Memory Read — 3 results'));
    expect(onShowRunInPane).toHaveBeenCalledTimes(1);
    const [, , focusStep] = onShowRunInPane.mock.calls[0];
    expect(focusStep).toMatchObject({
      label: 'Memory Read — 3 results',
      detail: 'WTI closed at $78.12',
    });
  });

  it('after the run (not executing) shows "Run activity" and no Stop', () => {
    render(<ChatContainer {...baseProps} messages={[msg('u', 'q'), traceMsg('t1', 'PerplexityTool')]} />);
    expect(screen.getByText('Run activity')).toBeInTheDocument();
    expect(screen.queryByLabelText('Stop execution')).toBeNull();
  });

  it('executing without a stop handler shows no Stop button', () => {
    render(<ChatContainer {...baseProps} messages={[msg('u', 'q'), traceMsg('t1', 'PerplexityTool')]} isExecuting />);
    // Live header shows the latest step instead of a static "Working…".
    expect(screen.getByText('PerplexityTool')).toBeInTheDocument();
    expect(screen.queryByLabelText('Stop execution')).toBeNull();
  });

  it('keeps activity readable when Stop is pressed in the composer', () => {
    const onStop = vi.fn();
    const stillRunning = [msg('u', 'q'), traceMsg('t1', 'PerplexityTool')];
    const { rerender } = render(
      <ChatContainer {...baseProps} messages={stillRunning} isExecuting onStopExecution={onStop} />,
    );
    expect(screen.getByText('PerplexityTool')).toBeInTheDocument();
    fireEvent.click(screen.getByLabelText('Stop execution'));
    expect(onStop).toHaveBeenCalledTimes(1);
    // Stop is owned by the composer; the activity remains readable while it stops.
    expect(screen.getByLabelText('Stop execution')).toHaveAttribute('data-testid', 'input-stop');
    expect(screen.getByText('PerplexityTool')).toBeInTheDocument();
    // run actually ends → state clears, container settles into the done view
    rerender(<ChatContainer {...baseProps} messages={stillRunning} />); // isExecuting now false
    expect(screen.queryByText('Stopping…')).toBeNull();
    expect(screen.getByText('Run activity')).toBeInTheDocument();
  });

  const genMsg = (id = 'gen1'): ChatMessageType =>
    ({
      id,
      role: 'assistant',
      content: '',
      timestamp: new Date(),
      resultType: 'generation_complete',
      resultData: { agents: [{ name: 'A' }], tasks: [{ name: 'T' }] },
    } as unknown as ChatMessageType);

  it('no longer mounts the crew card inside the run container', () => {
    render(<ChatContainer {...baseProps} messages={[msg('u', 'q'), genMsg('gen1')]} />);
    // The run container no longer hosts a crew card (new generations never
    // produce these messages; legacy ones flow through ChatMessage as a
    // normal bubble instead).
    expect(screen.queryByTestId('crew-card-gen1')).toBeNull();
    expect(screen.getByTestId('msg-gen1')).toBeInTheDocument();
    expect(screen.queryByText('Crew ready')).toBeNull();
    // the user's prompt still renders normally
    expect(screen.getByTestId('msg-u')).toBeInTheDocument();
  });

  it('folds activity into the collapsible while executing — no crew card anywhere', () => {
    const onStop = vi.fn();
    render(
      <ChatContainer
        {...baseProps}
        messages={[msg('u', 'q'), genMsg('gen1'), traceMsg('t1', 'PerplexityTool', { sublabel: 'find stock photos' })]}
        isExecuting
        onStopExecution={onStop}
      />,
    );
    // Live header shows the latest step name (the timeline itself stays collapsed).
    expect(screen.getByText('PerplexityTool')).toBeInTheDocument();
    expect(screen.queryByText('postgres_execute_sql (output)')).toBeNull();
    expect(screen.queryByTestId('crew-card-gen1')).toBeNull();
    expect(screen.getByLabelText('Stop execution')).toBeInTheDocument();
    // Collapsed by default; expands into that run's timeline.
    fireEvent.click(screen.getByLabelText('Expand run activity'));
    expect(screen.getByText('postgres_execute_sql (output)')).toBeInTheDocument();
    // The query still shows in the live header while executing.
    expect(screen.getAllByText(/find stock photos/).length).toBeGreaterThan(0);
  });

  it('folds a Genie trace into the run-activity container (answers render via the A2UI surface)', () => {
    // Genie's inline trace renderer was removed on purpose: its ANSWER now
    // arrives as the shared A2UI surface like every other deliverable, so the
    // trace itself is plain run activity — grouped, not a standalone bubble.
    const genie = {
      id: 'g1',
      role: 'assistant',
      content: '',
      timestamp: new Date(),
      resultType: 'trace',
      resultData: { label: 'GenieTool', kind: 'tool_result', detail: 'SQL Query:\nSELECT 1' },
    } as unknown as ChatMessageType;
    render(<ChatContainer {...baseProps} messages={[msg('u', 'q'), genie]} />);
    expect(screen.queryByTestId('msg-g1')).toBeNull();
    expect(screen.getByText('Run activity')).toBeInTheDocument();
  });

  it('renders a completed run as plain conversation — no card, no leftover container', () => {
    // Regression: a completed run with an inline Genie answer + a result message
    // but NO trace groups. The run container (crew card) must stay anchored above
    // the result it produced, not pin to the bottom below it.
    const genie = {
      id: 'g1', role: 'assistant', content: '', timestamp: new Date(),
      resultType: 'trace',
      resultData: { label: 'GenieTool', kind: 'tool_result', detail: 'SQL Query:\nSELECT 1' },
    } as unknown as ChatMessageType;
    const result = msg('res', 'Generated an app. View it in the preview pane.');
    render(
      <ChatContainer {...baseProps} messages={[msg('u', 'q'), genMsg('gen1'), genie, result]} />,
    );
    // No crew card and no leftover container chrome: the inline Genie answer
    // and the result render as normal conversation, nothing pinned below.
    expect(screen.queryByTestId('crew-card-gen1')).toBeNull();
    expect(screen.queryByText('Crew ready')).toBeNull();
    expect(screen.getByTestId('msg-res')).toBeInTheDocument();
  });
});

describe('ChatContainer — one run-activity section per prompt', () => {
  const userMsg = (id: string, content: string) =>
    ({ id, role: 'user', content, timestamp: new Date() } as unknown as ChatMessageType);
  const trace = (id: string, label: string, sublabel?: string, executionId?: string) =>
    ({
      id, role: 'assistant', content: '', timestamp: new Date(),
      executionId,
      resultType: 'trace',
      resultData: { label, ...(sublabel ? { sublabel } : {}), kind: 'tool_result', timestamp: Date.now() },
    } as unknown as ChatMessageType);

  it('a second prompt gets its OWN activity section under it (not merged into the first)', () => {
    render(
      <ChatContainer
        {...baseProps}
        messages={[
          userMsg('u1', 'first prompt'),
          trace('t1', 'PerplexityTool', 'alpha query', 'job-a'),
          userMsg('u2', 'second prompt'),
          trace('t2', 'GenieTool', 'beta query', 'job-b'),
        ]}
      />,
    );
    // Two separate containers, both idle → both labelled "Run activity"
    const containers = screen.getAllByText('Run activity');
    expect(containers).toHaveLength(2);

    // First section sits between prompt 1 and prompt 2; second sits after prompt 2
    const [first, second] = containers;
    const p2 = screen.getByText('second prompt');
    expect(first.compareDocumentPosition(p2) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(p2.compareDocumentPosition(second) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();

    // Each section reads ITS OWN run: expanding one asks the timeline for that
    // segment's job, not the other's.
    mockTimeline.mockReturnValue({
      processed: makeProcessedTraces([makeEvent({ description: 'perplexity_search (output)' })]),
      loading: false,
    });
    fireEvent.click(screen.getAllByLabelText('Expand run activity')[0]);
    expect(mockTimeline).toHaveBeenCalledWith('job-a', false, true);
    expect(screen.getByText('perplexity_search (output)')).toBeInTheDocument();
    // The first toggle now reads "Collapse…" — the remaining Expand is section 2
    fireEvent.click(screen.getAllByLabelText('Expand run activity')[0]);
    expect(mockTimeline).toHaveBeenCalledWith('job-b', false, true);
  });

  it('a skill being drafted opens its run activity live — the LLM request from its trace', () => {
    // The drafting step carries the draft run's id before the model answers
    // (runSkillDraft), so the activity reads that run's trace while it drafts.
    mockTimeline.mockReturnValue({
      processed: makeProcessedTraces([
        makeEvent({ type: 'llm', description: 'LLM Request — served-model (812 chars)', traceId: 1 }),
      ]),
      loading: false,
    });
    render(
      <ChatContainer
        {...baseProps}
        isGenerating
        messages={[
          userMsg('u1', '/skill release notes'),
          trace('t1', 'Drafting skill', 'release notes', 'skill-job'),
        ]}
      />,
    );
    fireEvent.click(screen.getByLabelText('Expand run activity'));
    expect(mockTimeline).toHaveBeenLastCalledWith('skill-job', true, true);
    expect(screen.getByText('LLM Request — served-model (812 chars)')).toBeInTheDocument();
  });

  it('only the LATEST prompt section is live while running (Stop only there)', () => {
    const onStop = vi.fn();
    render(
      <ChatContainer
        {...baseProps}
        messages={[
          userMsg('u1', 'first prompt'),
          trace('t1', 'Crew planned'),
          userMsg('u2', 'second prompt'),
          trace('t2', 'Crew planned'),
        ]}
        isExecuting
        onStopExecution={onStop}
      />,
    );
    // First container is finished; the second is live and shows its latest step
    expect(screen.getByText('Run activity')).toBeInTheDocument();
    expect(screen.getByText('Crew planned')).toBeInTheDocument();
    expect(screen.getAllByLabelText('Stop execution')).toHaveLength(1);
  });

  it('a follow-up prompt with no traces yet shows a fresh Thinking section at the end', () => {
    render(
      <ChatContainer
        {...baseProps}
        messages={[
          userMsg('u1', 'first prompt'),
          trace('t1', 'Crew planned'),
          userMsg('u2', 'second prompt'),
        ]}
        isGenerating
      />,
    );
    // Previous run keeps its own finished section; the new one thinks fresh
    expect(screen.getByText('Run activity')).toBeInTheDocument();
    expect(screen.getByText(/Thinking/)).toBeInTheDocument();
  });
});

describe('ChatContainer — run activity in the chat ("chat" placement)', () => {
  it('shows the Working bar with a "Show in panel" icon that opens the run in the pane, expandable to the timeline', () => {
    const onShow = vi.fn();
    render(
      <ChatContainer
        {...baseProps}
        messages={[{ ...msg('u', 'q'), role: 'user' }]}
        isExecuting
        // The run in flight. Before this, a live segment had no run to open
        // until the message carrying the execution id arrived — so the bar's
        // chevron was dead for the first part of every run.
        liveJobId="job-live"
        onShowRunInPane={onShow}
      />,
    );
    expect(screen.getByText('Working…')).toBeInTheDocument();
    fireEvent.click(screen.getByLabelText('Show in panel'));
    // The latest run is left unpinned so the pane tracks the live run; it has no
    // deliverable yet (no answer message), so the deliverable is undefined.
    expect(onShow).toHaveBeenCalledWith(undefined, undefined);
    // Expanding the bar reveals that run's timeline.
    fireEvent.click(screen.getByLabelText('Expand run activity'));
    expect(mockTimeline).toHaveBeenCalledWith('job-live', true, true);
    expect(screen.getByText('postgres_execute_sql (output)')).toBeInTheDocument();
  });

  it('opens a HISTORICAL run\'s plain-text answer in the pane as a text deliverable, pinned to its own steps', () => {
    const onShow = vi.fn();
    render(
      <ChatContainer
        {...baseProps}
        messages={[
          // Run 1 (historical): user prompt, a tool-result trace, the text answer.
          { ...msg('u1', 'q1'), role: 'user' },
          { ...msg('t', ''), executionId: 'job-old', resultType: 'trace', resultData: { kind: 'tool_result', label: 'PerplexityTool', sublabel: 'q1', detail: 'x' } },
          { ...msg('a', 'Here is your answer.') },
          // Run 2 makes run 1 historical (so it isn't the latest segment).
          { ...msg('u2', 'q2'), role: 'user' },
        ]}
        onShowRunInPane={onShow}
      />,
    );
    fireEvent.click(screen.getByLabelText('Show in panel'));
    // Pinned to ITS OWN run, so the pane shows that run's activity rather than
    // following the live one.
    expect(onShow).toHaveBeenCalledWith({ type: 'text', data: 'Here is your answer.' }, 'job-old');
  });
});


describe('ChatContainer — jump to latest', () => {
  it('appears when scrolled well above the bottom and jumps on click', () => {
    window.HTMLElement.prototype.scrollIntoView = vi.fn();
    const { container } = render(
      <ChatContainer {...baseProps} messages={[msg('m1', 'hi'), msg('m2', 'hello')]} />,
    );
    const scroller = container.querySelector('.overflow-y-auto') as HTMLElement;
    // jsdom has no layout — stub the metrics of a long, scrolled-up transcript.
    Object.defineProperty(scroller, 'scrollHeight', { value: 2000, configurable: true });
    Object.defineProperty(scroller, 'clientHeight', { value: 600, configurable: true });
    Object.defineProperty(scroller, 'scrollTop', { value: 100, writable: true, configurable: true });
    fireEvent.scroll(scroller);
    const btn = screen.getByLabelText('Jump to latest');
    expect(btn).toBeInTheDocument();
    fireEvent.click(btn);
    expect(window.HTMLElement.prototype.scrollIntoView).toHaveBeenCalled();
    expect(screen.queryByLabelText('Jump to latest')).not.toBeInTheDocument();
  });

  it('stays hidden near the bottom', () => {
    const { container } = render(
      <ChatContainer {...baseProps} messages={[msg('m1', 'hi')]} />,
    );
    const scroller = container.querySelector('.overflow-y-auto') as HTMLElement;
    Object.defineProperty(scroller, 'scrollHeight', { value: 700, configurable: true });
    Object.defineProperty(scroller, 'clientHeight', { value: 600, configurable: true });
    Object.defineProperty(scroller, 'scrollTop', { value: 80, writable: true, configurable: true });
    fireEvent.scroll(scroller);
    expect(screen.queryByLabelText('Jump to latest')).not.toBeInTheDocument();
  });
});
