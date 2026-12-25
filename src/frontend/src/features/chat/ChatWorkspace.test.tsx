/**
 * ChatWorkspace component tests: layout, sending messages, and the execution
 * stream callbacks (traces, task output previews, completion). The other
 * subjects live in the sibling ChatWorkspace.<subject>.test.tsx files; the
 * shared mocks and per-test reset are in ChatWorkspace.testUtils.ts.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { h, resetChatWorkspaceHarness, send } from './ChatWorkspace.testUtils';

// The module mocks every ChatWorkspace test file needs. Their state lives in
// ChatWorkspace.testUtils (`h`); `mocks` holds one factory per mocked module.
const { mocks } = await vi.hoisted(() => import('./ChatWorkspace.testUtils'));
vi.mock('../../app/sessions/sessionStore', () => mocks.sessionStore());
vi.mock('./store/executionStore', () => mocks.executionStore());
vi.mock('./store/appStore', () => mocks.appStore());
vi.mock('../../store/models', () => mocks.modelsStore());
vi.mock('../../store/theme', () => mocks.themeStore());
vi.mock('./hooks/useDispatcher', () => mocks.dispatcher());
vi.mock('./hooks/useExecutionStream', () => mocks.executionStream());
vi.mock('./utils/generationStreamManager', () => mocks.generationStreamManager());
vi.mock('./api/executions', () => mocks.executionsApi());
vi.mock('./api/crews', () => mocks.crewsApi());
vi.mock('./persistence/sessionApi', () => mocks.sessionApi());
vi.mock('./components/Preview/PreviewPanel', () => mocks.previewPanel());
vi.mock('./utils/preview', () => mocks.preview());
vi.mock('./components/Chat/ChatContainer', () => mocks.chatContainer());
vi.mock('../../utils/variableDetector', () => mocks.variableDetector());
vi.mock('./utils/crewConfigBuilder', () => mocks.crewConfigBuilder());

import ChatWorkspace from './ChatWorkspace';

// Unmount every rendered ChatWorkspace between tests. Without this, a prior test's
// component stays mounted and its async reconnect effect can fire startExecution on
// the next test's shared mock — polluting the reconnect assertions (got 2× not 1×).
afterEach(() => cleanup());
beforeEach(resetChatWorkspaceHarness);

describe('ChatWorkspace — layout and theme', () => {
  it('renders the chat content and initializes models independently of session navigation', () => {
    render(<ChatWorkspace />);
    expect(document.getElementById('kasal-chat-root')).toBeInTheDocument();
    expect(screen.getByTestId('chat-container')).toBeInTheDocument();
    expect(h.app.init).toHaveBeenCalled();
    expect(h.app.syncModelSelection).toHaveBeenCalled();
    expect(h.models.ensureFresh).toHaveBeenCalled();
    expect(document.getElementById('kasal-chat-root')).toHaveAttribute('data-theme', 'light');
  });

  it('shows the preview panel only when previewOwnerSessionId matches the current session', () => {
    h.exec.previewContent = { type: 'ui', data: '<p>x</p>' };
    h.exec.previewPaneOpen = true; // pane is opt-in — the user opened it
    h.exec.previewOwnerSessionId = 's2'; // different session
    const { rerender } = render(<ChatWorkspace />);
    expect(screen.queryByTestId('preview-panel')).not.toBeInTheDocument();
    // now matching
    h.exec.previewOwnerSessionId = 's1';
    rerender(<ChatWorkspace />);
    expect(screen.getByTestId('preview-panel')).toBeInTheDocument();
  });

  it('reflects owned execution/generation/loading flags and hides chat when collapsed with a preview', () => {
    h.exec.isExecuting = true;
    h.exec.isGenerating = true;
    h.exec.isLoading = true;
    h.exec.chatCollapsed = true;
    h.exec.previewContent = { type: 'ui', data: '<p>x</p>' };
    h.exec.previewPaneOpen = true;
    h.exec.previewOwnerSessionId = 's1';
    h.exec.executionOwnerSessionId = 's1';
    render(<ChatWorkspace />);
    // chatCollapsed && previewPaneOpen && previewContent -> the chat main panel is hidden
    expect(screen.queryByTestId('chat-container')).not.toBeInTheDocument();
    expect(screen.getByTestId('preview-panel')).toBeInTheDocument();
  });

  it('applies the dark theme when Kasal is in dark mode', () => {
    h.theme.isDarkMode = true;
    render(<ChatWorkspace />);
    expect(document.getElementById('kasal-chat-root')).toHaveAttribute('data-theme', 'dark');
  });

  it('preview panel close + toggle-chat buttons call the store', () => {
    h.exec.previewContent = { type: 'ui', data: '<p>x</p>' };
    h.exec.previewPaneOpen = true;
    h.exec.previewOwnerSessionId = 's1';
    render(<ChatWorkspace />);
    fireEvent.click(screen.getByTestId('preview-close'));
    expect(h.exec.clearPreview).toHaveBeenCalled();
    fireEvent.click(screen.getByTestId('preview-toggle'));
    expect(h.exec.toggleChatCollapsed).toHaveBeenCalled();
  });
});

describe('ChatWorkspace — sending messages', () => {
  it('routes a normal message through the dispatcher', async () => {
    render(<ChatWorkspace />);
    await act(async () => {
      fireEvent.click(screen.getByTestId('cc-send'));
    });
    // dispatcher signature: (message, model, tools?, dispatchSuffix?, attachments?, displayAs?, knowledgeFilePaths?, images?)
    expect(h.dispatcherSend).toHaveBeenCalledWith('hello world', 'm1', undefined, undefined, undefined, undefined, undefined, undefined);
  });

  it('sends a message with an undefined model when none is selected', async () => {
    h.app.selectedModel = '';
    render(<ChatWorkspace />);
    await send('hello there');
    expect(h.dispatcherSend).toHaveBeenCalledWith('hello there', undefined, undefined, undefined, undefined, undefined, undefined, undefined);
  });

  it('forwards model selection to the app store', () => {
    render(<ChatWorkspace />);
    fireEvent.click(screen.getByTestId('cc-model'));
    expect(h.app.setSelectedModel).toHaveBeenCalledWith('m2');
  });
});

describe('ChatWorkspace — execution stream callbacks', () => {
  it('invokes execution-stream callbacks (trace/taskOutput/status/complete/error)', () => {
    render(<ChatWorkspace />);
    // trace: a tool_call then its tool_result with the same matchKey
    act(() => {
      h.streamOpts.onTrace('', {
        event_type: 'tool_usage',
        output: { extra_data: { tool_name: 'S', tool_args: '{"q":"a"}' } },
      });
      h.streamOpts.onTrace('', {
        event_type: 's_run',
        output: { tool_name: 'S', input: '{"q":"a"}', content: 'done', duration_ms: 10 },
      });
      // a plain event trace
      h.streamOpts.onTrace('a readable event', {});
      h.streamOpts.onStatusChange('running');
      h.streamOpts.onComplete({ result: 'final text' });
      h.streamOpts.onError('boom');
    });
    expect(h.exec.completeExecution).toHaveBeenCalled();
    // Promoting the tool_call pill to its tool_result MUST re-send resultType so
    // the persisted row stays a 'trace' — otherwise the tool context is lost on
    // refresh (generation_result is overwritten with packExtras(updates)).
    expect(h.session.updateMessageInTargetSession).toHaveBeenCalledWith(
      's1', 'mid', expect.objectContaining({ resultType: 'trace' }),
    );
    // No run was started in this test, so the SSE path stamps an undefined jobId.
    expect(h.exec.failExecution).toHaveBeenCalledWith('boom', undefined);
  });

  it('a real onComplete completes the execution', () => {
    h.exec.executionOwnerSessionId = 's1';
    render(<ChatWorkspace />);
    act(() => {
      h.streamOpts.onTrace('', { event_type: 'task_completed', trace_metadata: { task_name: 'Task' }, output: 'some intermediate output' });
      h.streamOpts.onComplete({ result: 'real final' });
    });
    expect(h.exec.completeExecution).toHaveBeenCalledWith('real final', undefined);
  });

  it('a real onError fails the execution and never completes it', () => {
    h.exec.executionOwnerSessionId = 's1';
    render(<ChatWorkspace />);
    act(() => {
      h.streamOpts.onTrace('', { event_type: 'task_completed', trace_metadata: { task_name: 'Task' }, output: 'some intermediate output' });
      h.streamOpts.onError('stream failed');
    });
    expect(h.exec.failExecution).toHaveBeenCalledWith('stream failed', undefined);
    expect(h.exec.completeExecution).not.toHaveBeenCalled();
  });
});

describe('ChatWorkspace — onTrace pairing and routing', () => {
  it('onTrace pairs a tool_result arriving before its tool_call', () => {
    render(<ChatWorkspace />);
    act(() => {
      h.streamOpts.onTrace('', { event_type: 's_run', output: { tool_name: 'S', input: '{"q":"a"}', content: 'r', duration_ms: 5 } });
      // a second tool_call with the same matchKey should be dropped (already resolved)
      h.streamOpts.onTrace('', { event_type: 'tool_usage', output: { extra_data: { tool_name: 'S', tool_args: '{"q":"a"}' } } });
    });
    // owner session is set, so traces are routed to the target session
    expect(h.session.addMessageToTargetSession).toHaveBeenCalled();
  });

  it('onTrace ignores noise events that yield no trace entry', () => {
    render(<ChatWorkspace />);
    h.session.addMessage.mockClear();
    h.session.addMessageToTargetSession.mockClear();
    act(() => { h.streamOpts.onTrace('', { event_type: 'llm_retry' }); });
    expect(h.session.addMessage).not.toHaveBeenCalled();
    expect(h.session.addMessageToTargetSession).not.toHaveBeenCalled();
  });

  it('routes trace/taskOutput/generation messages to addMessage when no owner session', () => {
    h.exec.executionOwnerSessionId = null;
    h.parsePreview.mockReturnValue(null);
    render(<ChatWorkspace />);
    act(() => {
      // matched pill update with no owner -> updateMessage
      h.streamOpts.onTrace('', { event_type: 'tool_usage', output: { extra_data: { tool_name: 'S', tool_args: '{"q":"a"}' } } });
      h.streamOpts.onTrace('', { event_type: 's_run', output: { tool_name: 'S', input: '{"q":"a"}', content: 'r', duration_ms: 5 } });
      // task output with no owner -> addMessage
      h.streamOpts.onTrace('', { event_type: 'task_completed', trace_metadata: { task_name: 'Task' }, output: 'a normal textual result' });
    });
    expect(h.session.addMessage).toHaveBeenCalled();
    expect(h.session.updateMessage).toHaveBeenCalled();
  });

  it('resolves trace ownership from the trace job_id when present', () => {
    h.exec.executionOwnerSessionId = 's1';
    h.session.addMessageToTargetSession.mockClear();
    render(<ChatWorkspace />);
    act(() => {
      h.streamOpts.onTrace('', {
        event_type: 'tool_usage',
        job_id: 'job-x', // present → exercises the `jobId && jobOwnerRef.get(jobId)` branch
        output: { extra_data: { tool_name: 'S', tool_args: '{"q":"a"}' } },
      });
    });
    expect(h.session.addMessageToTargetSession).toHaveBeenCalled();
  });
});

describe('ChatWorkspace — task output previews', () => {
  it('onTaskOutput shows the preview live WITHOUT a per-task server upload (perf W4.4)', () => {
    // Mid-run task outputs used to PUT the full artifact to the server per
    // task; durable persistence now happens once at completion, so the live
    // path only updates the in-memory pane.
    h.parsePreview.mockReturnValue({ type: 'ui', data: '<p>x</p>' });
    render(<ChatWorkspace />);
    act(() => {
      h.streamOpts.onTrace('', { event_type: 'task_completed', trace_metadata: { task_name: 'Build' }, output: '<p>x</p>' });
    });
    expect(h.exec.setPreviewContent).toHaveBeenCalled();
    expect(h.saveSessionPreview).not.toHaveBeenCalled();
  });

  it('onTaskOutput never auto-completes the execution on a timer (banner persists until real completion)', () => {
    vi.useFakeTimers();
    h.parsePreview.mockReturnValue(null);
    h.exec.executionOwnerSessionId = 's1';
    render(<ChatWorkspace />);
    act(() => {
      // intermediate task output, then a later one — neither schedules a timer
      h.streamOpts.onTrace('', { event_type: 'task_completed', trace_metadata: { task_name: 'Task 1' }, output: JSON.stringify({ content: 'intermediate markdown brief' }) });
      h.streamOpts.onTrace('', { event_type: 'task_completed', trace_metadata: { task_name: 'Task 2' }, output: 'a later task output' });
    });
    // advancing far past any old window must NOT trigger a completion
    act(() => { vi.advanceTimersByTime(120000); });
    vi.useRealTimers();
    // the task output still routes its summary message to the owner session
    expect(h.session.addMessageToTargetSession).toHaveBeenCalled();
    // ...but the crew is only "done" when a real onComplete/onError arrives
    expect(h.exec.completeExecution).not.toHaveBeenCalled();
  });

  it('each previewable task output is pushed to the preview store (history accumulates)', () => {
    const first = { type: 'ui' as const, data: '# first' };
    const second = { type: 'ui' as const, data: '<p>second</p>' };
    h.parsePreview.mockReturnValueOnce(first).mockReturnValueOnce(second);
    h.exec.executionOwnerSessionId = 's1';
    h.session.currentSessionId = 's1';
    render(<ChatWorkspace />);
    act(() => {
      h.streamOpts.onTrace('', { event_type: 'task_completed', trace_metadata: { task_name: 'Task 1' }, output: '# first' });
      h.streamOpts.onTrace('', { event_type: 'task_completed', trace_metadata: { task_name: 'Task 2' }, output: '<p>second</p>' });
    });
    expect(h.exec.setPreviewContent).toHaveBeenCalledWith(first);
    expect(h.exec.setPreviewContent).toHaveBeenCalledWith(second);
  });

  it('onTaskOutput sets the live preview when viewing the owner session', () => {
    h.parsePreview.mockReturnValue({ type: 'ui', data: '<p>x</p>' });
    h.session.currentSessionId = 's1';
    h.exec.executionOwnerSessionId = 's1';
    render(<ChatWorkspace />);
    act(() => { h.streamOpts.onTrace('', { event_type: 'task_completed', trace_metadata: { task_name: 'Build' }, output: '<p>x</p>' }); });
    expect(h.exec.setPreviewContent).toHaveBeenCalled();
  });
});

describe('ChatWorkspace — task output routing', () => {
  it('onTaskOutput persists a preview but does not set the live one when viewing another session', () => {
    h.parsePreview.mockReturnValue({ type: 'ui', data: '<p>x</p>' });
    h.session.currentSessionId = 's1';
    h.exec.executionOwnerSessionId = 's2';
    render(<ChatWorkspace />);
    act(() => { h.streamOpts.onTrace('', { event_type: 'task_completed', trace_metadata: { task_name: 'Build' }, output: '<p>x</p>' }); });
    // Parked into the owner's snapshot; no mid-run server upload (perf W4.4).
    expect(h.exec.stashSessionPreview).toHaveBeenCalledWith('s2', expect.anything());
    expect(h.saveSessionPreview).not.toHaveBeenCalled();
    expect(h.exec.setPreviewContent).not.toHaveBeenCalled();
  });

  it('onTaskOutput with a preview but no owner session neither sets nor persists it', () => {
    h.parsePreview.mockReturnValue({ type: 'ui', data: '<p>x</p>' });
    h.exec.executionOwnerSessionId = null;
    h.session.currentSessionId = 's1';
    render(<ChatWorkspace />);
    act(() => { h.streamOpts.onTrace('', { event_type: 'task_completed', trace_metadata: { task_name: 'Build' }, output: '<p>x</p>' }); });
    expect(h.exec.setPreviewContent).not.toHaveBeenCalled();
    expect(h.saveSessionPreview).not.toHaveBeenCalled();
  });

  it('onTaskOutput skips the chat summary when the output is pure status noise', () => {
    h.parsePreview.mockReturnValue(null);
    h.exec.executionOwnerSessionId = 's1';
    render(<ChatWorkspace />);
    h.session.addMessageToTargetSession.mockClear();
    act(() => { h.streamOpts.onTrace('', { event_type: 'task_completed', trace_metadata: { task_name: 'Task' }, output: 'Calling tools.' }); });
    expect(h.session.addMessageToTargetSession).not.toHaveBeenCalled();
  });

  it('a task_completed with no output/result uses the message and a default task name', () => {
    render(<ChatWorkspace />);
    act(() => {
      h.streamOpts.onTrace('the message body', { event_type: 'task_completed' });
    });
    expect(h.session.addMessageToTargetSession).toHaveBeenCalled();
  });
});

describe('ChatWorkspace — onComplete result extraction', () => {
  it.each([
    ['string result', { result: 'plain' }],
    ['json string result', { result: '{"result":"inner"}' }],
    ['json string content', { result: '{"content":"c"}' }],
    ['object nested result', { result: { result: 'deep' } }],
    ['object nested content', { result: { content: 'deepc' } }],
    ['object deep content', { result: { result: { content: 'x' } } }],
    ['top-level content', { content: 'topc' }],
    ['output field', { output: 'outp' }],
    ['unparseable string', { result: 'not json {' }],
  ])('onComplete extracts result from %s', (_label, data) => {
    render(<ChatWorkspace />);
    act(() => { h.streamOpts.onComplete(data); });
    expect(h.exec.completeExecution).toHaveBeenCalled();
  });

  it('onComplete handles a deeply nested object whose inner is stringified', () => {
    render(<ChatWorkspace />);
    act(() => { h.streamOpts.onComplete({ result: { result: { foo: 'bar' } } }); });
    act(() => { h.streamOpts.onComplete({ result: {} }); });
    act(() => { h.streamOpts.onComplete({}); });
    expect(h.exec.completeExecution).toHaveBeenCalled();
  });

  it('onComplete handles a string result that JSON-parses to a non-object', () => {
    render(<ChatWorkspace />);
    act(() => { h.streamOpts.onComplete({ result: '123' }); });
    expect(h.exec.completeExecution).toHaveBeenCalledWith('123', undefined);
  });

  it('onComplete swallows extraction errors and completes with empty text', () => {
    render(<ChatWorkspace />);
    act(() => {
      h.streamOpts.onComplete({ get result() { throw new Error('boom'); } } as unknown as Record<string, unknown>);
    });
    expect(h.exec.completeExecution).toHaveBeenCalledWith('', undefined);
  });

  it('onComplete falls back to the raw string when parsed JSON has neither result nor content', () => {
    render(<ChatWorkspace />);
    act(() => { h.streamOpts.onComplete({ result: '{"foo":"bar"}' }); });
    expect(h.exec.completeExecution).toHaveBeenCalledWith('{"foo":"bar"}', undefined);
  });
});
