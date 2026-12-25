/**
 * Status classification and the outcome events the run-status store
 * dispatches. Listeners (chat, flow and task stores) key off these exact
 * event names and detail shapes.
 */
import { describe, it, expect, afterEach, vi } from 'vitest';
import {
  announceRunOutcome,
  isActiveStatus,
  isFinishedStatus,
  isStartedStatus,
  isTerminalStatus,
} from './runStatusEvents';

const captured: { type: string; detail: unknown }[] = [];
const capture = (event: Event) => captured.push({ type: event.type, detail: (event as CustomEvent).detail });
const EVENT_NAMES = ['jobCompleted', 'jobFailed', 'jobStopped'];

const listen = () => EVENT_NAMES.forEach(name => window.addEventListener(name, capture));

afterEach(() => {
  EVENT_NAMES.forEach(name => window.removeEventListener(name, capture));
  captured.length = 0;
  vi.restoreAllMocks();
});

describe('status classification', () => {
  it.each([
    ['running', true, false, false, true],
    ['QUEUED', true, false, false, true],
    ['pending', true, false, false, false],
    ['completed', false, true, true, false],
    ['Failed', false, true, true, false],
    ['stopped', false, true, false, false],
    ['cancelled', false, true, false, false],
    ['paused', false, false, false, false],
    [undefined, false, false, false, false],
  ])('%s: active=%s terminal=%s finished=%s started=%s', (status, active, terminal, finished, started) => {
    expect(isActiveStatus(status)).toBe(active);
    expect(isTerminalStatus(status)).toBe(terminal);
    expect(isFinishedStatus(status)).toBe(finished);
    expect(isStartedStatus(status)).toBe(started);
  });
});

describe('announceRunOutcome', () => {
  it('announces a completion with its result', () => {
    listen();
    announceRunOutcome('job-1', 'completed', { result: { output: 'done' }, error: 'ignored' });
    expect(captured).toEqual([{ type: 'jobCompleted', detail: { jobId: 'job-1', result: { output: 'done' } } }]);
  });

  it('announces a failure with its error, or a generic one', () => {
    listen();
    announceRunOutcome('job-1', 'failed', { error: 'boom' });
    announceRunOutcome('job-2', 'failed', {});
    expect(captured).toEqual([
      { type: 'jobFailed', detail: { jobId: 'job-1', error: 'boom' } },
      { type: 'jobFailed', detail: { jobId: 'job-2', error: 'Job execution failed' } },
    ]);
  });

  it('announces a stop and a cancel as jobStopped, keeping which one it was', () => {
    listen();
    announceRunOutcome('job-1', 'stopped', {});
    announceRunOutcome('job-2', 'cancelled', {});
    expect(captured).toEqual([
      { type: 'jobStopped', detail: { jobId: 'job-1', status: 'stopped' } },
      { type: 'jobStopped', detail: { jobId: 'job-2', status: 'cancelled' } },
    ]);
  });

  it('dispatches nothing for a status that is not an outcome', () => {
    listen();
    const dispatch = vi.spyOn(window, 'dispatchEvent');
    ['running', 'pending', 'toString', 'constructor'].forEach(status => announceRunOutcome('job-1', status, {}));
    expect(dispatch).not.toHaveBeenCalled();
    expect(captured).toEqual([]);
  });
});
