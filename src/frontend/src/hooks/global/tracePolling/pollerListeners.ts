/**
 * Window/document event wiring for the trace poller: job lifecycle events
 * start and stop it, early SSE traffic defers it, tab visibility re-paces it.
 */
import { SSE_ENABLED } from '../../../utils/sseTransport';
import { useRunStatusStore } from '../../../store/runStatus';
import { SSE_GRACE_PERIOD_MS, SSE_SILENCE_MS } from './constants';
import type { TracePoller } from './TracePoller';
import type { PollerEventDetail } from './types';

type PollerEvent = CustomEvent<PollerEventDetail | null | undefined>;
type PollerEventHandler = (event: PollerEvent) => void;

function createJobCreatedHandler(poller: TracePoller): PollerEventHandler {
  return (event) => {
    const { jobId } = event.detail || {};
    if (!jobId) return;

    console.log(`[TracePolling] jobCreated received | job=${jobId} | sseConnected=${useRunStatusStore.getState().sseConnected}`);

    poller.stopPolling();

    // SSE is disabled — it's the primary transport now, so
    // poll immediately instead of waiting out the SSE grace period.
    if (!SSE_ENABLED) {
      poller.activeJobId = jobId;
      poller.startPolling(jobId);
      return;
    }

    // Early traces extend this grace period with a silence watchdog.
    poller.activeJobId = jobId;
    poller.armGraceTimer(SSE_GRACE_PERIOD_MS, () => {
      console.log(`[TracePolling] SSE did NOT deliver data in ${SSE_GRACE_PERIOD_MS}ms, activating polling fallback`);
      poller.startPolling(jobId);
    });
  };
}

/** Early SSE traces defer polling while traffic keeps arriving. */
function createSSETraceHandler(poller: TracePoller): PollerEventHandler {
  return (event) => {
    const detail = event.detail;
    if (!detail?.trace || !poller.activeJobId) return;

    // Only count it as "SSE working" if the trace came from SSE, not from our own polling.
    // We detect this by checking if polling is currently active — if it is, the trace
    // might have been dispatched by us. But if polling hasn't started yet (grace period),
    // then this trace definitely came from SSE.
    if (!poller.isPolling && detail.jobId === poller.activeJobId) {
      // Keep a watchdog after early success: a later silent stream must
      // not suppress REST reconciliation for the rest of the run.
      poller.armGraceTimer(SSE_SILENCE_MS, () => {
        if (poller.activeJobId) poller.startPolling(poller.activeJobId);
      });
    }
  };
}

/**
 * Terminal events must only stop the poller when they are for OUR job.
 * Multiple runs can be live at once (ChatMode backgrounds older runs), so
 * an unGated stop meant any run completing anywhere froze the foreground
 * run's traces until the 10s reconciliation loop. jobNotFound — another
 * consumer (the ChatMode reconnect backstop) proved this job is gone before
 * our grace timer even fired — is gated the same way, so a jobNotFound for a
 * different job can't kill a live poll, and our OWN dispatch (which clears
 * the active job first) is a harmless no-op.
 */
function createActiveJobStopHandler(poller: TracePoller, kind: string): PollerEventHandler {
  return (event) => {
    const { jobId } = event.detail || {};
    if (jobId && jobId === poller.activeJobId) {
      console.log(`[TracePolling] ${kind} received for active job — stopping`);
      poller.stopPolling();
    }
  };
}

/**
 * Re-pace polling when tab visibility flips: hidden → slow heartbeat,
 * visible → immediate poll + fast cadence. Only acts while a poll is live.
 */
function createVisibilityHandler(poller: TracePoller): () => void {
  return () => {
    if (!poller.activeJobId) return;
    if (!poller.isPolling && !document.hidden) {
      poller.startPolling(poller.activeJobId);
      return;
    }
    if (!poller.isPolling) return;
    poller.armInterval();
    if (!document.hidden) {
      console.log('[TracePolling] Tab visible again — polling immediately');
      void poller.pollStates();
    }
  };
}

/** Register every listener the poller needs; returns the unmount cleanup. */
export function attachPollerListeners(poller: TracePoller): () => void {
  const handleVisibilityChange = createVisibilityHandler(poller);
  const windowListeners: Array<[string, PollerEventHandler | (() => void)]> = [
    ['online', handleVisibilityChange],
    ['jobCreated', createJobCreatedHandler(poller)],
    ['traceUpdate', createSSETraceHandler(poller)],
    ['jobCompleted', createActiveJobStopHandler(poller, 'jobCompleted')],
    ['jobFailed', createActiveJobStopHandler(poller, 'jobFailed')],
    ['jobStopped', createActiveJobStopHandler(poller, 'jobStopped')],
    ['jobNotFound', createActiveJobStopHandler(poller, 'jobNotFound')],
  ];

  for (const [name, handler] of windowListeners) {
    window.addEventListener(name, handler as EventListener);
  }
  document.addEventListener('visibilitychange', handleVisibilityChange);

  console.log('[TracePolling] Hook mounted, event listeners registered');

  return () => {
    for (const [name, handler] of windowListeners) {
      window.removeEventListener(name, handler as EventListener);
    }
    document.removeEventListener('visibilitychange', handleVisibilityChange);
    poller.stopPolling();
    console.log('[TracePolling] Hook unmounted');
  };
}
