/**
 * ChatWorkspace component tests: the REST polling fallback (Job-History style)
 * and reconnecting to a run after a refresh. Shared mocks:
 * ChatWorkspace.testUtils.ts.
 *
 * ChatMode renders trace pills / completion from the live SSE stream, but the
 * Databricks Apps HTTP/2 proxy frequently kills SSE. So it also announces each
 * job via a 'jobCreated' window event (picked up by the globally-mounted
 * useTracePolling) and consumes the poller's 'traceUpdate' / 'jobCompleted' /
 * 'jobFailed' / 'jobStopped' window events — the same path crew-mode Job
 * History uses. These tests cover that wiring.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { h, resetChatWorkspaceHarness } from './ChatWorkspace.testUtils';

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

describe('ChatWorkspace — jobCreated announcement', () => {
  it('announces the job via a jobCreated window event so the global poller polls it', async () => {
    const seen: (string | undefined)[] = [];
    const onCreated = (e: Event) => seen.push((e as CustomEvent).detail?.jobId);
    window.addEventListener('jobCreated', onCreated as EventListener);
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-crew')); });
    window.removeEventListener('jobCreated', onCreated as EventListener);
    expect(seen).toContain('job-1');
  });

  it('jobCreated carries the selected workspace groupId (regression: runStatus drops groupless events)', async () => {
    // Without groupId, runStatus's security gate ignores the event, so the run
    // never enters activeRuns and the 10s reconciliation can't finalize it if
    // the poller gets retargeted before the first status flip.
    localStorage.setItem('selectedGroupId', 'group-ws-1');
    const details: Array<{ jobId?: string; groupId?: string }> = [];
    const onCreated = (e: Event) => details.push((e as CustomEvent).detail || {});
    window.addEventListener('jobCreated', onCreated as EventListener);
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-exec-crew')); });
    window.removeEventListener('jobCreated', onCreated as EventListener);
    localStorage.removeItem('selectedGroupId');
    const evt = details.find((d) => d.jobId === 'job-1');
    expect(evt?.groupId).toBe('group-ws-1');
  });
});

describe('ChatWorkspace — polled traceUpdate', () => {
  it('renders a polled trace (traceUpdate) for the active job through the same pipeline', () => {
    h.exec.activeExecution = { jobId: 'job-poll', status: 'running' };
    render(<ChatWorkspace />);
    act(() => {
      window.dispatchEvent(new CustomEvent('traceUpdate', {
        detail: {
          jobId: 'job-poll',
          trace: { id: 1, event_type: 'tool_usage', output: { extra_data: { tool_name: 'S', tool_args: '{"q":"a"}' } } },
        },
      }));
    });
    expect(h.session.addMessageToTargetSession).toHaveBeenCalled();
  });

  it('ignores a polled traceUpdate for an untracked job (no owner)', () => {
    // The gate is OWNERSHIP, not the live slot: a job that isn't tracked
    // (jobOwnerOf -> null, e.g. never started or already finalized) is dropped.
    h.exec.activeExecution = { jobId: 'job-poll', status: 'running' };
    render(<ChatWorkspace />);
    act(() => {
      window.dispatchEvent(new CustomEvent('traceUpdate', {
        detail: { jobId: 'other-job', trace: { id: 2, job_id: 'other-job', event_type: 'tool_usage', output: { extra_data: { tool_name: 'S', tool_args: '{}' } } } },
      }));
    });
    expect(h.session.addMessageToTargetSession).not.toHaveBeenCalled();
  });

  it('processes a polled traceUpdate for an OWNED job that is not the live slot', () => {
    // Backgrounded run: its job owns no live slot (activeExecution is null or
    // holds another session's job), but jobOwnerOf still resolves its owner — so
    // its traces must be processed and routed to ITS session, not dropped.
    h.exec.activeExecution = null;
    h.exec.executionOwnerSessionId = 's2';
    h.session.currentSessionId = 's1';
    h.exec.jobOwnerOf = vi.fn((id: string) => (id === 'job-bg' ? 's2' : null));
    render(<ChatWorkspace />);
    act(() => {
      window.dispatchEvent(new CustomEvent('traceUpdate', {
        detail: { jobId: 'job-bg', trace: { id: 7, job_id: 'job-bg', event_type: 'tool_usage', output: { extra_data: { tool_name: 'S', tool_args: '{"q":"a"}' } } } },
      }));
    });
    expect(h.session.addMessageToTargetSession).toHaveBeenCalled();
  });

  it('renders a polled trace only once even if delivered twice (dedup by trace id)', () => {
    h.exec.activeExecution = { jobId: 'job-dd', status: 'running' };
    render(<ChatWorkspace />);
    const trace = { id: 99, event_type: 'tool_usage', output: { extra_data: { tool_name: 'S', tool_args: '{"q":"a"}' } } };
    act(() => {
      window.dispatchEvent(new CustomEvent('traceUpdate', { detail: { jobId: 'job-dd', trace } }));
      window.dispatchEvent(new CustomEvent('traceUpdate', { detail: { jobId: 'job-dd', trace } }));
    });
    expect(h.session.addMessageToTargetSession).toHaveBeenCalledTimes(1);
  });
});

describe('ChatWorkspace — polled task_completed', () => {
  it('stashes a backgrounded session\'s polled task_completed preview into its snapshot (deployed / poller-only repro)', () => {
    // The exact "lose the preview on switch-back" repro: in a deployed Databricks
    // App SSE is dead, so a backgrounded run's deliverable (a task_completed
    // trace) arrives ONLY via the poller. The buggy live-slot gate dropped it, so
    // the preview was never parked into the owner's snapshot nor persisted, and
    // the pane was blank on switch-back. The ownership gate must let it through.
    h.parsePreview.mockReturnValue({ type: 'ui', data: '<p>deliverable</p>' });
    h.session.currentSessionId = 's1';        // on screen
    h.exec.executionOwnerSessionId = 's2';    // backgrounded run owns this job
    h.exec.activeExecution = null;            // s2's job is NOT the live slot
    h.exec.jobOwnerOf = vi.fn((id: string) => (id === 'job-bg' ? 's2' : null));
    render(<ChatWorkspace />);
    act(() => {
      window.dispatchEvent(new CustomEvent('traceUpdate', {
        detail: {
          jobId: 'job-bg',
          trace: { id: 99, job_id: 'job-bg', event_type: 'task_completed', trace_metadata: { task_name: 'Build' }, output: '<p>deliverable</p>' },
        },
      }));
    });
    // Parked into s2's snapshot (for switch-back); the owner is off screen, so
    // the live preview slot is deliberately untouched. No mid-run server upload
    // (perf W4.4) — completion persists once and derivation covers refreshes.
    expect(h.exec.stashSessionPreview).toHaveBeenCalledWith('s2', expect.anything());
    expect(h.saveSessionPreview).not.toHaveBeenCalled();
    expect(h.exec.setPreviewContent).not.toHaveBeenCalled();
  });

  it('a polled task_completed falls back to event_context name and stringifies non-string output', () => {
    h.exec.activeExecution = { jobId: 'job-tc', status: 'running' };
    render(<ChatWorkspace />);
    act(() => {
      window.dispatchEvent(new CustomEvent('traceUpdate', {
        detail: { jobId: 'job-tc', trace: { id: 7, event_type: 'task_completed', event_context: 'My Task', result: { foo: 'bar' } } },
      }));
    });
    expect(h.session.addMessageToTargetSession).toHaveBeenCalled();
  });
});

describe('ChatWorkspace — polled job completion', () => {
  it('completes the run from the polling-fallback jobCompleted event', () => {
    h.exec.isExecuting = true;
    h.exec.activeExecution = { jobId: 'job-done', status: 'running' };
    render(<ChatWorkspace />);
    act(() => {
      window.dispatchEvent(new CustomEvent('jobCompleted', { detail: { jobId: 'job-done', result: 'final answer' } }));
    });
    expect(h.exec.completeExecution).toHaveBeenCalledWith('final answer', 'job-done');
  });

  it('ignores jobCompleted when it is not the active job', () => {
    h.exec.isExecuting = true;
    h.exec.activeExecution = { jobId: 'job-A', status: 'running' };
    render(<ChatWorkspace />);
    act(() => {
      window.dispatchEvent(new CustomEvent('jobCompleted', { detail: { jobId: 'job-B', result: 'x' } }));
    });
    expect(h.exec.completeExecution).not.toHaveBeenCalled();
  });

  it('completes a run only once even if jobCompleted is delivered twice (SSE + poll)', () => {
    h.exec.isExecuting = true;
    h.exec.activeExecution = { jobId: 'job-dupe', status: 'running' };
    render(<ChatWorkspace />);
    act(() => {
      window.dispatchEvent(new CustomEvent('jobCompleted', { detail: { jobId: 'job-dupe', result: 'one' } }));
      window.dispatchEvent(new CustomEvent('jobCompleted', { detail: { jobId: 'job-dupe', result: 'one' } }));
    });
    expect(h.exec.completeExecution).toHaveBeenCalledTimes(1);
  });

  it('handles polling-fallback events dispatched without a detail payload', () => {
    h.exec.activeExecution = null;
    h.exec.isExecuting = false;
    render(<ChatWorkspace />);
    act(() => {
      window.dispatchEvent(new Event('traceUpdate'));
      window.dispatchEvent(new Event('jobCompleted'));
      window.dispatchEvent(new Event('jobFailed'));
      window.dispatchEvent(new Event('jobStopped'));
    });
    expect(h.session.addMessageToTargetSession).not.toHaveBeenCalled();
    expect(h.exec.completeExecution).not.toHaveBeenCalled();
    expect(h.exec.failExecution).not.toHaveBeenCalled();
  });
});

describe('ChatWorkspace — polled jobFailed and jobStopped', () => {
  it('fails the run from the polling-fallback jobFailed event', () => {
    h.exec.isExecuting = true;
    h.exec.activeExecution = { jobId: 'job-bad', status: 'running' };
    render(<ChatWorkspace />);
    act(() => {
      window.dispatchEvent(new CustomEvent('jobFailed', { detail: { jobId: 'job-bad', error: 'kaboom' } }));
    });
    expect(h.exec.failExecution).toHaveBeenCalledWith('kaboom', 'job-bad');
  });

  it('jobFailed with no error message falls back to a default', () => {
    h.exec.isExecuting = true;
    h.exec.activeExecution = { jobId: 'job-bad2', status: 'running' };
    render(<ChatWorkspace />);
    act(() => {
      window.dispatchEvent(new CustomEvent('jobFailed', { detail: { jobId: 'job-bad2' } }));
    });
    expect(h.exec.failExecution).toHaveBeenCalledWith('Execution failed', 'job-bad2');
  });

  it('ignores jobFailed for an untracked job (not owned)', () => {
    // The gate is now ownership, not the foreground isExecuting flag: a job that
    // isn't tracked (jobOwnerOf -> null) is ignored even mid-run.
    h.exec.isExecuting = true;
    h.exec.activeExecution = { jobId: 'job-bad3', status: 'running' };
    render(<ChatWorkspace />);
    act(() => {
      window.dispatchEvent(new CustomEvent('jobFailed', { detail: { jobId: 'job-other', error: 'x' } }));
    });
    expect(h.exec.failExecution).not.toHaveBeenCalled();
  });

  it('stops the run from the polling-fallback jobStopped event', () => {
    h.exec.isExecuting = true;
    h.exec.activeExecution = { jobId: 'job-stop', status: 'running' };
    render(<ChatWorkspace />);
    act(() => {
      window.dispatchEvent(new CustomEvent('jobStopped', { detail: { jobId: 'job-stop', status: 'stopped' } }));
    });
    expect(h.exec.failExecution).toHaveBeenCalledWith('Execution stopped', 'job-stop');
  });

  it('ignores jobStopped when it is not the active job', () => {
    h.exec.isExecuting = true;
    h.exec.activeExecution = { jobId: 'job-stop-A', status: 'running' };
    render(<ChatWorkspace />);
    act(() => {
      window.dispatchEvent(new CustomEvent('jobStopped', { detail: { jobId: 'job-stop-B' } }));
    });
    expect(h.exec.failExecution).not.toHaveBeenCalled();
  });
});

describe('ChatWorkspace — reconnect after refresh', () => {
  it('reconnects to a job that finished while away and posts its stored answer', async () => {
    h.getSessionRunningJob.mockResolvedValueOnce('job-rc');
    h.exec.activeExecution = null;
    h.exec.startExecution.mockImplementationOnce((jobId: string) => {
      h.exec.activeExecution = { jobId, status: 'running' };
      h.exec.isExecuting = true;
    });
    h.getExecutionStatus.mockResolvedValueOnce({ status: 'completed' });
    h.getExecution.mockResolvedValueOnce({ status: 'completed', result: 'stored answer' });
    h.session.currentSessionId = 's1';
    await act(async () => {
      render(<ChatWorkspace />);
      await new Promise((r) => setTimeout(r, 0));
    });
    expect(h.exec.startExecution).toHaveBeenCalledWith('job-rc', 's1', { preservePreview: true });
    expect(h.getExecutionStatus).toHaveBeenCalledWith('job-rc');
    expect(h.exec.completeExecution).toHaveBeenCalledWith('stored answer', 'job-rc');
  });

  it('reconnect keeps the optimistic running state when status is missing/not terminal', async () => {
    h.getSessionRunningJob.mockResolvedValueOnce('job-rc2');
    h.exec.activeExecution = null;
    h.exec.startExecution.mockImplementationOnce((jobId: string) => {
      h.exec.activeExecution = { jobId, status: 'running' };
      h.exec.isExecuting = true;
    });
    // No status field -> String(exec?.status || '') falls back to '' (not finished).
    h.getExecutionStatus.mockResolvedValueOnce({});
    h.session.currentSessionId = 's1';
    await act(async () => {
      render(<ChatWorkspace />);
      await new Promise((r) => setTimeout(r, 0));
    });
    expect(h.getExecutionStatus).toHaveBeenCalledWith('job-rc2');
    // not finished -> the marker is NOT cleared
    expect(h.clearSessionRunningJob).not.toHaveBeenCalled();
  });

  it('reconnect bails when a run is already active (no hijack)', async () => {
    h.getSessionRunningJob.mockResolvedValueOnce('job-other');
    h.exec.activeExecution = { jobId: 'already-running', status: 'running' };
    h.session.currentSessionId = 's1';
    await act(async () => {
      render(<ChatWorkspace />);
      await new Promise((r) => setTimeout(r, 0));
    });
    expect(h.exec.startExecution).not.toHaveBeenCalledWith('job-other', 's1', { preservePreview: true });
  });
});

describe('ChatWorkspace — reconnect to a gone job', () => {
  it('reconnect to a job whose status 404s abandons it (gone) instead of looping', async () => {
    // The job's row no longer exists for this workspace (deleted, or different
    // group). getExecutionStatus 404s. The backstop must treat it as terminal:
    // stop the stream + abandonExecution — NOT keep the optimistic state (which
    // left the global poller hammering 404s and a refresh re-detecting the dead
    // job, AND — once abandon cleared activeExecution — re-attaching in a loop).
    h.exec.runningJobBySession = {}; // marker (IndexedDB) is the only source here
    // mockReset clears any queued mockResolvedValueOnce a prior reconnect test
    // left UNCONSUMED (e.g. the "bails when already active" test, which returns
    // before reading the marker) — otherwise our first read gets that stale value.
    h.getSessionRunningJob.mockReset();
    h.getSessionRunningJob.mockResolvedValue('job-gone');
    h.getExecutionStatus.mockReset();
    h.exec.activeExecution = null;
    h.exec.startExecution.mockImplementation((jobId: string) => {
      h.exec.activeExecution = { jobId, status: 'running' };
      h.exec.isExecuting = true;
    });
    // Mirror the real store: abandonExecution clears the live slot. This removes
    // the activeExecution re-entry guard, so any re-attach loop would surface as
    // repeated startExecution calls — the dead-job guard must prevent that.
    h.exec.abandonExecution.mockImplementation(() => {
      h.exec.activeExecution = null;
      h.exec.isExecuting = false;
    });
    h.getExecutionStatus.mockRejectedValue({ response: { status: 404 } });
    h.session.currentSessionId = 's1';

    let utils!: ReturnType<typeof render>;
    await act(async () => {
      utils = render(<ChatWorkspace />);
      await new Promise((r) => setTimeout(r, 0));
    });
    // Force extra render passes — a dead job must never be re-attached.
    await act(async () => {
      utils.rerender(<ChatWorkspace />);
      await new Promise((r) => setTimeout(r, 0));
    });

    expect(h.exec.startExecution).toHaveBeenCalledWith('job-gone', 's1', { preservePreview: true });
    expect(h.exec.abandonExecution).toHaveBeenCalledWith('job-gone');
    expect(h.stopStream).toHaveBeenCalled();
    // Optimistically re-attached exactly once — no loop.
    expect(h.exec.startExecution).toHaveBeenCalledTimes(1);
    // 404 is the "gone" path, not the "already-finished" path (which clears the
    // marker directly): abandonExecution owns the cleanup here.
    expect(h.clearSessionRunningJob).not.toHaveBeenCalled();

    // These persistent mocks would otherwise leak into later tests (beforeEach
    // only clearAllMocks — clears calls, not implementations). Restore defaults.
    h.getExecutionStatus.mockResolvedValue({ status: 'running' });
    h.getSessionRunningJob.mockResolvedValue(null);
    h.exec.startExecution.mockReset();
    h.exec.abandonExecution.mockReset();
  });
});
