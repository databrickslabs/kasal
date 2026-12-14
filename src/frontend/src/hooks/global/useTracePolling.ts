/**
 * Trace polling fallback for when SSE is unavailable (e.g. Databricks Apps HTTP/2 proxy).
 *
 * When SSE fails, this hook polls lightweight REST endpoints for execution
 * state updates and dispatches the same window events that SSE would, so all
 * downstream consumers (useExecutionMonitoring, flowExecutionStore,
 * taskExecutionStore) work identically regardless of the transport.
 *
 * Uses server-computed endpoints to minimize payload size:
 *   - GET /traces/job/{id}/crew-node-states  (~200 bytes per crew)
 *   - GET /traces/job/{id}/task-states       (~200 bytes per task)
 *   - GET /executions/{id}                   (for job lifecycle status)
 *   - GET /traces/job/{id}?since_id=N&limit=50 (only NEW traces via id cursor
 *     — the server filters id > N, so a poll never re-ships prior rows)
 *   - GET /hitl/execution/{id}               (pending-approval probe, every
 *     2nd tick — surfaces HITL gates as 'hitlRequest' window events, exactly
 *     like SSE does, so approval prompts appear without SSE)
 *
 * ACTIVATION STRATEGY:
 *   Polling always starts on jobCreated (after a short delay to give SSE a chance).
 *   Early SSE traces defer polling; silence or disconnection activates it.
 *   This avoids relying on the flapping sseConnected state.
 */

import { useEffect, useRef, useCallback } from 'react';
import { apiClient } from '../../shared/api/client';
import { fetchExecutionRow } from '../../shared/api/executionRow';
import { recordConnectionDiagnostic } from '../../utils/connectionDiagnostics';
import { SSE_ENABLED } from '../../utils/sseTransport';
import { HITLService } from '../../api/execution/HITLService';
import { useRunStatusStore } from '../../store/runStatus';
import { useFlowExecutionStore } from '../../store/flowExecutionStore';
import { useTaskExecutionStore } from '../../store/taskExecutionStore';

const POLL_INTERVAL_MS = 2000;
/**
 * Cadence while the tab is hidden. Background tabs used to keep polling at the
 * full 2s × 3-requests rate for the whole run — the single biggest source of
 * sustained deployed backend load. A hidden tab only needs a slow heartbeat;
 * returning to the tab polls immediately and restores the fast cadence.
 */
const HIDDEN_POLL_INTERVAL_MS = 15000;
/** Delay before starting polling after jobCreated — gives SSE a chance to work */
const SSE_GRACE_PERIOD_MS = 4000;
const SSE_SILENCE_MS = 15000;
const POLL_TIMEOUT_MS = 15000;
/**
 * Consecutive 404s on the /executions/{id} status probe before we conclude the
 * job is gone (deleted, or it belongs to a workspace you no longer have
 * selected) and stop polling. Requiring several in a row — not just one — keeps
 * a brief just-created/not-yet-persisted race from killing a real run.
 */
const NOT_FOUND_LIMIT = 3;
/**
 * How often the HITL pending-approval probe runs, in poll ticks. The endpoint
 * is cheap (~300 bytes) but there's no need to hit it on every 2s tick — every
 * 2nd tick (≈4s) is fast enough for a human-facing approval prompt. While the
 * run is WAITING_FOR_APPROVAL the probe runs on EVERY tick instead, so a
 * freshly opened gate surfaces at the full poll cadence.
 */
const HITL_POLL_EVERY_N_TICKS = 2;
/** Preview length for task_review output — mirrors the backend's SSE payload
 *  (_OUTPUT_PREVIEW_CHARS = 500 in human_review_guardrail.py). */
const HITL_OUTPUT_PREVIEW_CHARS = 500;

/**
 * Hook that polls for execution state when SSE is unavailable.
 * Uses a grace period for SSE, then reconciles on silence or disconnection.
 */
export const useTracePolling = (connectionState = 'connected') => {
  const intervalRef = useRef<ReturnType<typeof setInterval> | null>(null);
  const graceTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const activeJobIdRef = useRef<string | null>(null);
  const pollControllerRef = useRef<AbortController | null>(null);
  const latestPollRef = useRef<AbortController | null>(null);
  /** Highest trace id seen — the server-side `since_id` cursor. */
  const lastTraceIdRef = useRef<number>(0);
  /** execution_type from the status probe — gates run-type-specific requests. */
  const executionTypeRef = useRef<string | null>(null);
  const lastStatusRef = useRef<string | null>(null);
  /** Consecutive 404s on the status probe — a gone job (deleted / different group). */
  const notFoundCountRef = useRef(0);
  /** Approval ids already announced — each gate fires 'hitlRequest' exactly once. */
  const seenApprovalIdsRef = useRef<Set<string>>(new Set());
  /** Poll tick counter driving the HITL probe cadence. */
  const pollTickRef = useRef(0);

  /**
   * HITL pending-approval probe — polling-fallback parity for SSE's
   * `hitl_request` push.
   *
   * With SSE the backend broadcasts `hitl_request` the instant a gate opens
   * and SSEConnectionManager re-dispatches it as a window 'hitlRequest'
   * CustomEvent. Without SSE nothing surfaced pending approvals at all —
   * runs silently sat in WAITING_FOR_APPROVAL. This probe rebuilds the SAME
   * flat event detail from GET /hitl/execution/{id} (approval row +
   * gate_config) and dispatches the SAME window event, so every existing
   * consumer (ChatWorkspace inline approval card, ToolApprovalListener
   * dialog) lights up identically with zero changes. Deduped by approval id
   * so each gate fires once per page load.
   */
  const pollHitlStatus = useCallback(async (jobId: string, signal: AbortSignal) => {
    try {
      const status = await HITLService.getExecutionHITLStatus(jobId, signal, { includeSnapshot: false });
      if (signal.aborted) return;
      const pending = status?.pending_approval;
      if (!status?.has_pending_approval || !pending || pending.is_expired) return;

      const key = String(pending.id);
      if (seenApprovalIdsRef.current.has(key)) return;

      // Rebuild the flat shape the SSE event carries: the backend spreads
      // gate_config (kind, tool_name, tool_args, agent_role, task_name,
      // message, timeout_*) next to job_id + approval_id.
      const gateConfig = (pending.gate_config ?? {}) as Record<string, unknown>;
      const detail: Record<string, unknown> = {
        ...gateConfig,
        job_id: jobId,
        approval_id: key,
      };

      // task_review gates carry an output preview over SSE (sliced from the
      // raw task output). gate_config doesn't include it and the status
      // endpoint omits the potentially-huge previous_crew_output, so fetch
      // the trimmed 'ui' view on demand. Non-fatal: the card renders without
      // the preview if this fails.
      if (
        gateConfig.kind === 'task_review' &&
        detail.output_preview === undefined &&
        pending.has_previous_crew_output
      ) {
        try {
          const full = await HITLService.getApproval(pending.id, 'ui', signal);
          if (typeof full?.previous_crew_output === 'string') {
            detail.output_preview = full.previous_crew_output.slice(0, HITL_OUTPUT_PREVIEW_CHARS);
          }
        } catch {
          /* preview is cosmetic */
        }
      }

      if (signal.aborted) return;
      console.log(`[TracePolling] Pending HITL approval ${key} for job ${jobId} — dispatching hitlRequest`);
      seenApprovalIdsRef.current.add(key);
      window.dispatchEvent(new CustomEvent('hitlRequest', { detail }));
    } catch {
      /* best-effort probe — never break the main poll */
    }
  }, []);

  const pollStates = useCallback(async () => {
    const jobId = activeJobIdRef.current;
    if (!jobId || pollControllerRef.current) return;

    const controller = new AbortController();
    pollControllerRef.current = controller;
    latestPollRef.current = controller;
    const { signal } = controller;
    const deadline = setTimeout(() => {
      recordConnectionDiagnostic({ kind: 'poll-timeout' });
      controller.abort();
      if (pollControllerRef.current === controller) pollControllerRef.current = null;
    }, POLL_TIMEOUT_MS);
    signal.addEventListener('abort', () => clearTimeout(deadline), { once: true });
    try {
      const isFlow = useFlowExecutionStore.getState().currentJobId === jobId;

      // Build requests — always poll status + new traces; add crew-node-states for flows.
      // The status probe is a RAW /executions/{id}: a 404 must surface as a rejected
      // result so we can act on it (a job that 404s for several consecutive polls is
      // gone — see NOT_FOUND_LIMIT below — and we stop instead of looping 404s
      // forever). The previous /executions/history?job_id={id} fallback was dead code:
      // /executions/history is shadowed by the /executions/{execution_id} route, so it
      // resolved as execution_id="history" and just 404'd, adding noise without ever
      // matching the job.
      // The status probe is lean: a run's result is its whole deliverable (MBs)
      // and the status publish below never needs it. The full row is read once,
      // when the run reaches a terminal state (see the terminal branch).
      const requests: Promise<any>[] = [
        apiClient.get(`/executions/${jobId}`, { signal, params: { include_result: false } }),
        apiClient.get(`/traces/job/${jobId}`, {
          signal,
          params: { limit: 50, since_id: lastTraceIdRef.current }
        }),
      ];

      if (isFlow) {
        requests.push(apiClient.get(`/traces/job/${jobId}/crew-node-states`, { signal }));
      }

      console.log(`[TracePolling] Polling | job=${jobId} | isFlow=${isFlow} | since_id=${lastTraceIdRef.current}`);
      const results = await Promise.allSettled(requests);
      if (signal.aborted) return;

      // --- 1. Process execution status ---
      if (results[0].status === 'fulfilled') {
        notFoundCountRef.current = 0;
        const execData = results[0].value.data;
        if (execData?.execution_type) {
          executionTypeRef.current = String(execData.execution_type).toLowerCase();
        }
        if (execData?.status) {
          const status = execData.status.toLowerCase();

          const terminal = ['completed', 'failed', 'stopped', 'cancelled'].includes(status);
          const publishStatus = (row: any = execData) => {
            useRunStatusStore.getState().handleSSEUpdate({
              job_id: jobId,
              status: execData.status,
              run_name: execData.run_name,
              error: execData.error,
              result: row.result,
              created_at: execData.created_at,
              updated_at: execData.updated_at,
              completed_at: execData.completed_at,
              group_id: execData.group_id,
              execution_type: execData.execution_type,
            });
          };
          if (!terminal && status !== lastStatusRef.current) {
            lastStatusRef.current = status;
            publishStatus();
          }

          // If job finished, do a final poll and stop
          if (terminal) {
            console.log(`[TracePolling] Job ${jobId} finished (${status}), final trace fetch`);
            try {
              const finalResp = await apiClient.get(`/traces/job/${jobId}`, {
                signal,
                params: { limit: 500, since_id: lastTraceIdRef.current }
              });
              const finalTraces = finalResp.data?.traces;
              if (!signal.aborted && Array.isArray(finalTraces) && finalTraces.length > 0) {
                console.log(`[TracePolling] Final fetch: ${finalTraces.length} traces`);
                // ONE store update for the whole batch (was: a Map copy per trace).
                useRunStatusStore.getState().addTraces(jobId, finalTraces);
                for (const trace of finalTraces) {
                  window.dispatchEvent(new CustomEvent('traceUpdate', {
                    detail: { jobId, trace }
                  }));
                  if (typeof trace?.id === 'number' && trace.id > lastTraceIdRef.current) {
                    lastTraceIdRef.current = trace.id;
                  }
                }
              }
            } catch { /* non-fatal */ }

            // The one full-row read for this run: the terminal publish carries its
            // result. A failed read leaves the result unset; it is then read on demand.
            // No signal here: the poll's timeout must not cancel the one read that
            // carries the result, and the terminal publish below must still happen.
            let finalRow: any = execData;
            try {
              finalRow = (await fetchExecutionRow(jobId)) ?? execData;
            } catch { /* non-fatal — the lean row still ends the run */ }

            // A trace timeout must not hide a known terminal status. A newer
            // poll/job, however, owns the state and must not be stopped here.
            if (latestPollRef.current !== controller) return;
            // Stop polling inline
            if (intervalRef.current) {
              clearInterval(intervalRef.current);
              intervalRef.current = null;
            }
            activeJobIdRef.current = null;
            lastTraceIdRef.current = 0;
            lastStatusRef.current = null;
            publishStatus(finalRow);
            console.log(`[TracePolling] Stopped after job finished`);
            return;
          }
        }
      } else {
        // The status probe was rejected. A 404 (NotFoundError) means the row no
        // longer exists for this workspace — deleted, or it belongs to a group you
        // no longer have selected. Anything else (offline, 5xx, timeout) is
        // transient. Stop only after several CONSECUTIVE 404s, so a momentary
        // just-created/not-yet-persisted race can't kill a real run; otherwise the
        // poller would hammer /executions + /traces every 2s with 404s forever (and
        // a page refresh would re-detect the dead job and resume the storm).
        const reason = results[0].status === 'rejected'
          ? (results[0].reason as { response?: { status?: number }; message?: string })
          : undefined;
        const httpStatus = reason?.response?.status;
        if (httpStatus === 404) {
          notFoundCountRef.current += 1;
          console.log(`[TracePolling] Status 404 for job ${jobId} (${notFoundCountRef.current}/${NOT_FOUND_LIMIT})`);
          if (notFoundCountRef.current >= NOT_FOUND_LIMIT) {
            console.warn(`[TracePolling] Job ${jobId} not found after ${NOT_FOUND_LIMIT} polls — stopping and abandoning`);
            if (intervalRef.current) {
              clearInterval(intervalRef.current);
              intervalRef.current = null;
            }
            activeJobIdRef.current = null;
            lastTraceIdRef.current = 0;
            lastStatusRef.current = null;
            notFoundCountRef.current = 0;
            // Let ChatMode (and any other consumer) drop the running banner + the
            // durable IndexedDB reconnect marker so a refresh / session-switch
            // can't resurrect this dead job.
            window.dispatchEvent(new CustomEvent('jobNotFound', { detail: { jobId } }));
            return;
          }
        } else {
          // Transient failure — don't count it toward "gone".
          notFoundCountRef.current = 0;
          console.log(`[TracePolling] Execution status poll failed (transient):`, reason?.message || httpStatus || 'unknown');
        }
      }

      // --- 1b. HITL pending-approval probe (SSE parity for approval gates) ---
      // Every HITL_POLL_EVERY_N_TICKS ticks, or on EVERY tick while the run
      // sits in WAITING_FOR_APPROVAL (the status create_approval_request
      // flips the execution to the moment a gate opens).
      pollTickRef.current += 1;
      if (
        pollTickRef.current % HITL_POLL_EVERY_N_TICKS === 0 ||
        lastStatusRef.current === 'waiting_for_approval'
      ) {
        await pollHitlStatus(jobId, signal);
        if (signal.aborted) return;
      }

      // --- 2. Process new traces (incremental via since_id cursor) ---
      if (results[1].status === 'fulfilled') {
        const traces = results[1].value.data?.traces;
        if (Array.isArray(traces) && traces.length > 0) {
          console.log(`[TracePolling] ${traces.length} new traces for job ${jobId}`);

          // ONE store update for the whole tick (was: a Map copy per trace).
          useRunStatusStore.getState().addTraces(jobId, traces);
          for (const trace of traces) {
            window.dispatchEvent(new CustomEvent('traceUpdate', {
              detail: { jobId, trace }
            }));
            if (typeof trace?.id === 'number' && trace.id > lastTraceIdRef.current) {
              lastTraceIdRef.current = trace.id;
            }
          }
        }
      }

      // --- 3. Process crew node states (flow monitoring) ---
      if (isFlow && results.length > 2 && results[2].status === 'fulfilled') {
        const crewStates = results[2].value.data;
        if (crewStates && typeof crewStates === 'object' && Object.keys(crewStates).length > 0) {
          const store = useFlowExecutionStore.getState();
          const newCrewNodeStates = new Map(store.crewNodeStates);
          let changed = false;

          for (const [crewName, state] of Object.entries(crewStates)) {
            const serverState = state as any;
            const current = newCrewNodeStates.get(crewName);

            if (!current || current.status !== serverState.status) {
              newCrewNodeStates.set(crewName, {
                status: serverState.status,
                started_at: serverState.started_at,
                completed_at: serverState.completed_at,
                failed_at: serverState.failed_at,
                task_count: serverState.task_count,
                completed_count: serverState.completed_count,
              });
              changed = true;
            }
          }

          if (changed) {
            useFlowExecutionStore.setState({ crewNodeStates: newCrewNodeStates });
            console.log('[TracePolling] Updated crew node states:', Object.keys(crewStates));
          }
        }
      }

      // --- 4. Update task states (for TaskNode visual indicators) ---
      // Light/agent (ChatMode) runs have no task nodes and nothing consumes
      // taskExecutionStore for them — skip the extra request per tick.
      if (!isFlow && executionTypeRef.current !== 'agent') {
        try {
          const taskResp = await apiClient.get(`/traces/job/${jobId}/task-states`, { signal });
          if (signal.aborted) return;
          const taskStates = taskResp.data;
          if (taskStates && typeof taskStates === 'object' && Object.keys(taskStates).length > 0) {
            const store = useTaskExecutionStore.getState();
            for (const [taskId, state] of Object.entries(taskStates)) {
              const serverState = state as any;
              store.transition(taskId, serverState.status, {
                task_name: serverState.task_name || '',
                started_at: serverState.started_at,
                completed_at: serverState.completed_at,
                failed_at: serverState.failed_at,
              });
            }
            console.log('[TracePolling] Updated task states:', Object.keys(taskStates).length, 'tasks');
          }
        } catch { /* non-fatal */ }
      }
    } catch (error) {
      console.log('[TracePolling] Poll error (non-fatal):', error);
    } finally {
      clearTimeout(deadline);
      if (pollControllerRef.current === controller) pollControllerRef.current = null;
    }
  }, [pollHitlStatus]);

  /**
   * (Re)arm the poll interval at the cadence appropriate for tab visibility:
   * fast while the user is watching, slow heartbeat while the tab is hidden.
   */
  const armInterval = useCallback(() => {
    if (intervalRef.current) {
      clearInterval(intervalRef.current);
    }
    const cadence = typeof document !== 'undefined' && document.hidden
      ? HIDDEN_POLL_INTERVAL_MS
      : POLL_INTERVAL_MS;
    intervalRef.current = setInterval(pollStates, cadence);
  }, [pollStates]);

  const cancelPoll = useCallback(() => {
    latestPollRef.current = null;
    pollControllerRef.current?.abort();
    pollControllerRef.current = null;
  }, []);

  const startPolling = useCallback((jobId: string) => {
    cancelPoll();
    if (graceTimerRef.current) clearTimeout(graceTimerRef.current);
    graceTimerRef.current = null;
    activeJobIdRef.current = jobId;
    lastTraceIdRef.current = 0;
    lastStatusRef.current = null;
    notFoundCountRef.current = 0;
    executionTypeRef.current = null;
    pollTickRef.current = 0;
    // seenApprovalIdsRef is intentionally NOT cleared: approval ids are
    // globally unique DB rows, and re-announcing one after a poll restart
    // would duplicate the prompt.
    console.log(`[TracePolling] ▶ Starting polling for job ${jobId}`);

    // Poll immediately, then at intervals
    pollStates();
    armInterval();
  }, [pollStates, armInterval, cancelPoll]);

  const stopPolling = useCallback(() => {
    cancelPoll();
    if (intervalRef.current) {
      console.log('[TracePolling] ■ Stopping polling');
      clearInterval(intervalRef.current);
      intervalRef.current = null;
    }
    if (graceTimerRef.current) {
      clearTimeout(graceTimerRef.current);
      graceTimerRef.current = null;
    }
    activeJobIdRef.current = null;
    lastTraceIdRef.current = 0;
    lastStatusRef.current = null;
    notFoundCountRef.current = 0;
    executionTypeRef.current = null;
    pollTickRef.current = 0;
  }, [cancelPoll]);

  useEffect(() => {
    if (connectionState !== 'connected' && activeJobIdRef.current && !intervalRef.current) {
      startPolling(activeJobIdRef.current);
    }
  }, [connectionState, startPolling]);

  // Listen for job lifecycle events
  useEffect(() => {
    const handleJobCreated = (event: CustomEvent) => {
      const { jobId } = event.detail || {};
      if (!jobId) return;

      console.log(`[TracePolling] jobCreated received | job=${jobId} | sseConnected=${useRunStatusStore.getState().sseConnected}`);

      stopPolling();

      // SSE is disabled — it's the primary transport now, so
      // poll immediately instead of waiting out the SSE grace period.
      if (!SSE_ENABLED) {
        activeJobIdRef.current = jobId;
        startPolling(jobId);
        return;
      }

      // Early traces extend this grace period with a silence watchdog.
      activeJobIdRef.current = jobId;

      if (graceTimerRef.current) {
        clearTimeout(graceTimerRef.current);
      }

      graceTimerRef.current = setTimeout(() => {
        graceTimerRef.current = null;
        console.log(`[TracePolling] SSE did NOT deliver data in ${SSE_GRACE_PERIOD_MS}ms, activating polling fallback`);
        startPolling(jobId);
      }, SSE_GRACE_PERIOD_MS);
    };

    // Early SSE traces defer polling while traffic keeps arriving.
    const handleSSETrace = (event: CustomEvent) => {
      const detail = event.detail;
      if (!detail?.trace || !activeJobIdRef.current) return;

      // Only count it as "SSE working" if the trace came from SSE, not from our own polling.
      // We detect this by checking if polling is currently active — if it is, the trace
      // might have been dispatched by us. But if polling hasn't started yet (grace period),
      // then this trace definitely came from SSE.
      if (!intervalRef.current && detail.jobId === activeJobIdRef.current) {
        // Keep a watchdog after early success: a later silent stream must
        // not suppress REST reconciliation for the rest of the run.
        if (graceTimerRef.current) clearTimeout(graceTimerRef.current);
        graceTimerRef.current = setTimeout(() => {
          graceTimerRef.current = null;
          if (activeJobIdRef.current) startPolling(activeJobIdRef.current);
        }, SSE_SILENCE_MS);
      }
    };

    // Terminal events must only stop the poller when they are for OUR job.
    // Multiple runs can be live at once (ChatMode backgrounds older runs), so
    // an unGated stop meant any run completing anywhere froze the foreground
    // run's traces until the 10s reconciliation loop. Mirror the
    // handleJobNotFound gate: act only on the active job.
    const makeTerminalHandler = (kind: string) => (event: CustomEvent) => {
      const { jobId } = event.detail || {};
      if (jobId && jobId === activeJobIdRef.current) {
        console.log(`[TracePolling] ${kind} received for active job — stopping`);
        stopPolling();
      }
    };
    const handleJobCompleted = makeTerminalHandler('jobCompleted');
    const handleJobFailed = makeTerminalHandler('jobFailed');
    const handleJobStopped = makeTerminalHandler('jobStopped');
    // Another consumer (the ChatMode reconnect backstop) proved this job is gone
    // before our grace timer even fired. Stop for it specifically — gated on the
    // active job so a jobNotFound for a different job can't kill a live poll, and
    // so our OWN dispatch (which clears activeJobIdRef first) is a harmless no-op.
    const handleJobNotFound = (event: CustomEvent) => {
      const { jobId } = event.detail || {};
      if (jobId && jobId === activeJobIdRef.current) {
        console.log(`[TracePolling] jobNotFound received for active job — stopping`);
        stopPolling();
      }
    };

    // Re-pace polling when tab visibility flips: hidden → slow heartbeat,
    // visible → immediate poll + fast cadence. Only acts while a poll is live.
    const handleVisibilityChange = () => {
      if (!activeJobIdRef.current) return;
      if (!intervalRef.current && !document.hidden) {
        startPolling(activeJobIdRef.current);
        return;
      }
      if (!intervalRef.current) return;
      armInterval();
      if (!document.hidden) {
        console.log('[TracePolling] Tab visible again — polling immediately');
        pollStates();
      }
    };

    window.addEventListener('online', handleVisibilityChange);
    window.addEventListener('jobCreated', handleJobCreated as EventListener);
    window.addEventListener('traceUpdate', handleSSETrace as EventListener);
    window.addEventListener('jobCompleted', handleJobCompleted as EventListener);
    window.addEventListener('jobFailed', handleJobFailed as EventListener);
    window.addEventListener('jobStopped', handleJobStopped as EventListener);
    window.addEventListener('jobNotFound', handleJobNotFound as EventListener);
    document.addEventListener('visibilitychange', handleVisibilityChange);

    console.log('[TracePolling] Hook mounted, event listeners registered');

    return () => {
      window.removeEventListener('online', handleVisibilityChange);
      window.removeEventListener('jobCreated', handleJobCreated as EventListener);
      window.removeEventListener('traceUpdate', handleSSETrace as EventListener);
      window.removeEventListener('jobCompleted', handleJobCompleted as EventListener);
      window.removeEventListener('jobFailed', handleJobFailed as EventListener);
      window.removeEventListener('jobStopped', handleJobStopped as EventListener);
      window.removeEventListener('jobNotFound', handleJobNotFound as EventListener);
      document.removeEventListener('visibilitychange', handleVisibilityChange);
      stopPolling();
      console.log('[TracePolling] Hook unmounted');
    };
  }, [startPolling, stopPolling, armInterval, pollStates]);

  return { startPolling, stopPolling };
};
