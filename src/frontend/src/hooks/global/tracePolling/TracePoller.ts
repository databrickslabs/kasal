/**
 * The REST poll engine behind useTracePolling: one instance per mounted hook.
 *
 * Owns the poll session for the active job — interval, grace timer, in-flight
 * request, the `since_id` trace cursor, the last published status and the
 * gone-job counter — and runs one tick at a time:
 *   1. status probe (lean /executions/{id}); a terminal status does the final
 *      trace read + full-row read and stops; consecutive 404s abandon the job
 *   1b. HITL pending-approval probe (SSE parity for approval gates)
 *   2. new traces via the since_id cursor
 *   3. crew node states (flow runs)
 *   4. task states (crew runs; skipped for agent/ChatMode runs)
 */
import type { AxiosResponse } from 'axios';
import { apiClient } from '../../../shared/api/client';
import { fetchExecutionRow } from '../../../shared/api/executionRow';
import { recordConnectionDiagnostic } from '../../../utils/connectionDiagnostics';
import { useFlowExecutionStore } from '../../../store/flowExecutionStore';
import type { Trace } from '../../../types/execution/trace';
import {
  FINAL_TRACE_PAGE_LIMIT, HIDDEN_POLL_INTERVAL_MS, HITL_POLL_EVERY_N_TICKS, NOT_FOUND_LIMIT,
  POLL_INTERVAL_MS, POLL_TIMEOUT_MS, TERMINAL_STATUSES, TRACE_PAGE_LIMIT,
} from './constants';
import { probePendingApproval } from './hitlProbe';
import {
  applyCrewNodeStates, describeRejection, publishRunStatus, publishTraceBatch, syncTaskStates,
} from './pollSteps';
import type { ExecutionStatusRow, ServerCrewNodeState, TickOutcome, TracePage } from './types';

type IntervalHandle = ReturnType<typeof setInterval>;
type TimeoutHandle = ReturnType<typeof setTimeout>;
type CrewNodeStatesPayload = Record<string, ServerCrewNodeState> | null;
type CrewStatesResponse = AxiosResponse<CrewNodeStatesPayload>;

interface TickResults {
  status: PromiseSettledResult<AxiosResponse<ExecutionStatusRow>>;
  traces: PromiseSettledResult<AxiosResponse<TracePage>>;
  crewStates: PromiseSettledResult<CrewStatesResponse | null>;
}

export class TracePoller {
  activeJobId: string | null = null;
  private interval: IntervalHandle | null = null;
  private graceTimer: TimeoutHandle | null = null;
  private pollController: AbortController | null = null;
  private latestPoll: AbortController | null = null;
  /** Highest trace id seen — the server-side `since_id` cursor. */
  private lastTraceId = 0;
  /** execution_type from the status probe — gates run-type-specific requests. */
  private executionType: string | null = null;
  private lastStatus: string | null = null;
  /** Consecutive 404s on the status probe — a gone job (deleted / different group). */
  private notFoundCount = 0;
  /** Approval ids already announced — each gate fires 'hitlRequest' exactly once. */
  private readonly seenApprovalIds = new Set<string>();
  /** Poll tick counter driving the HITL probe cadence. */
  private pollTick = 0;

  /** True while the poll interval is armed. */
  get isPolling(): boolean {
    return this.interval !== null;
  }

  /** Run one tick for the active job, unless one is already in flight. */
  readonly pollStates = async (): Promise<void> => {
    const jobId = this.activeJobId;
    if (!jobId || this.pollController) return;

    const controller = new AbortController();
    this.pollController = controller;
    this.latestPoll = controller;
    const deadline = this.armDeadline(controller);
    try {
      await this.runTick(jobId, controller);
    } catch (error) {
      console.log('[TracePolling] Poll error (non-fatal):', error);
    } finally {
      clearTimeout(deadline);
      if (this.pollController === controller) this.pollController = null;
    }
  };

  /**
   * (Re)arm the poll interval at the cadence appropriate for tab visibility:
   * fast while the user is watching, slow heartbeat while the tab is hidden.
   */
  readonly armInterval = (): void => {
    if (this.interval) {
      clearInterval(this.interval);
    }
    const cadence = typeof document !== 'undefined' && document.hidden
      ? HIDDEN_POLL_INTERVAL_MS
      : POLL_INTERVAL_MS;
    this.interval = setInterval(this.pollStates, cadence);
  };

  readonly startPolling = (jobId: string): void => {
    this.cancelPoll();
    this.clearGraceTimer();
    this.activeJobId = jobId;
    // seenApprovalIds is intentionally NOT cleared: approval ids are
    // globally unique DB rows, and re-announcing one after a poll restart
    // would duplicate the prompt.
    this.resetSession();
    console.log(`[TracePolling] ▶ Starting polling for job ${jobId}`);

    // Poll immediately, then at intervals
    void this.pollStates();
    this.armInterval();
  };

  readonly stopPolling = (): void => {
    this.cancelPoll();
    if (this.interval) {
      console.log('[TracePolling] ■ Stopping polling');
      clearInterval(this.interval);
      this.interval = null;
    }
    this.clearGraceTimer();
    this.activeJobId = null;
    this.resetSession();
  };

  /** A dropped transport resumes polling the active job if nothing polls it. */
  resumeIfDisconnected(connectionState: string): void {
    if (connectionState !== 'connected' && this.activeJobId && !this.interval) {
      this.startPolling(this.activeJobId);
    }
  }

  /** Replace the grace/silence timer; `onFire` runs once it elapses. */
  armGraceTimer(delayMs: number, onFire: () => void): void {
    if (this.graceTimer) clearTimeout(this.graceTimer);
    this.graceTimer = setTimeout(() => {
      this.graceTimer = null;
      onFire();
    }, delayMs);
  }

  private clearGraceTimer(): void {
    if (this.graceTimer) clearTimeout(this.graceTimer);
    this.graceTimer = null;
  }

  private cancelPoll(): void {
    this.latestPoll = null;
    this.pollController?.abort();
    this.pollController = null;
  }

  /** Forget everything the previous job's ticks learned. */
  private resetSession(): void {
    this.lastTraceId = 0;
    this.lastStatus = null;
    this.notFoundCount = 0;
    this.executionType = null;
    this.pollTick = 0;
  }

  /** Stop from inside a tick: the job finished or is gone. */
  private haltFromTick(): void {
    if (this.interval) {
      clearInterval(this.interval);
      this.interval = null;
    }
    this.activeJobId = null;
    this.lastTraceId = 0;
    this.lastStatus = null;
  }

  /** Abort a tick that outlives POLL_TIMEOUT_MS so the next one can run. */
  private armDeadline(controller: AbortController): TimeoutHandle {
    const deadline = setTimeout(() => {
      recordConnectionDiagnostic({ kind: 'poll-timeout' });
      controller.abort();
      if (this.pollController === controller) this.pollController = null;
    }, POLL_TIMEOUT_MS);
    controller.signal.addEventListener('abort', () => clearTimeout(deadline), { once: true });
    return deadline;
  }

  private async runTick(jobId: string, controller: AbortController): Promise<void> {
    const { signal } = controller;
    const isFlow = useFlowExecutionStore.getState().currentJobId === jobId;
    const results = await this.fetchTick(jobId, isFlow, signal);
    if (signal.aborted) return;

    // --- 1. Process execution status ---
    if ((await this.applyStatus(jobId, results.status, controller)) === 'halt') return;
    // --- 1b. HITL pending-approval probe (SSE parity for approval gates) ---
    if ((await this.probeApprovals(jobId, signal)) === 'halt') return;
    // --- 2. Process new traces (incremental via since_id cursor) ---
    if (results.traces.status === 'fulfilled') {
      this.publishNewTraces(jobId, results.traces.value.data?.traces);
    }
    // --- 3. Process crew node states (flow monitoring) ---
    if (isFlow && results.crewStates.status === 'fulfilled') {
      applyCrewNodeStates(results.crewStates.value?.data);
    }
    // --- 4. Update task states (for TaskNode visual indicators) ---
    // Light/agent (ChatMode) runs have no task nodes and nothing consumes
    // taskExecutionStore for them — skip the extra request per tick.
    if (!isFlow && this.executionType !== 'agent') {
      await syncTaskStates(jobId, signal);
    }
  }

  /**
   * Always poll status + new traces; add crew-node-states for flows.
   * The status probe is a RAW /executions/{id}: a 404 must surface as a rejected
   * result so we can act on it (a job that 404s for several consecutive polls is
   * gone — see NOT_FOUND_LIMIT — and we stop instead of looping 404s forever).
   * The status probe is lean: a run's result is its whole deliverable (MBs)
   * and the status publish never needs it. The full row is read once,
   * when the run reaches a terminal state (see finishTerminalRun).
   */
  private async fetchTick(jobId: string, isFlow: boolean, signal: AbortSignal): Promise<TickResults> {
    const status = apiClient.get<ExecutionStatusRow>(
      `/executions/${jobId}`,
      { signal, params: { include_result: false } },
    );
    const traces = apiClient.get<TracePage>(`/traces/job/${jobId}`, {
      signal,
      params: { limit: TRACE_PAGE_LIMIT, since_id: this.lastTraceId }
    });
    const crewStates: Promise<CrewStatesResponse | null> = isFlow
      ? apiClient.get<CrewNodeStatesPayload>(`/traces/job/${jobId}/crew-node-states`, { signal })
      : Promise.resolve(null);

    console.log(`[TracePolling] Polling | job=${jobId} | isFlow=${isFlow} | since_id=${this.lastTraceId}`);
    const [statusResult, tracesResult, crewResult] = await Promise.allSettled([status, traces, crewStates]);
    return { status: statusResult, traces: tracesResult, crewStates: crewResult };
  }

  private async applyStatus(
    jobId: string,
    result: TickResults['status'],
    controller: AbortController,
  ): Promise<TickOutcome> {
    if (result.status === 'rejected') return this.handleStatusRejected(jobId, result.reason);

    this.notFoundCount = 0;
    const execData = result.value.data;
    if (execData?.execution_type) {
      this.executionType = String(execData.execution_type).toLowerCase();
    }
    if (!execData?.status) return 'continue';

    const status = execData.status.toLowerCase();
    if (!TERMINAL_STATUSES.includes(status)) {
      if (status !== this.lastStatus) {
        this.lastStatus = status;
        publishRunStatus(jobId, execData);
      }
      return 'continue';
    }
    // If job finished, do a final poll and stop
    await this.finishTerminalRun(jobId, status, execData, controller);
    return 'halt';
  }

  private async finishTerminalRun(
    jobId: string,
    status: string,
    execData: ExecutionStatusRow,
    controller: AbortController,
  ): Promise<void> {
    console.log(`[TracePolling] Job ${jobId} finished (${status}), final trace fetch`);
    await this.fetchFinalTraces(jobId, controller.signal);

    // The one full-row read for this run: the terminal publish carries its
    // result. A failed read leaves the result unset; it is then read on demand.
    // No signal here: the poll's timeout must not cancel the one read that
    // carries the result, and the terminal publish below must still happen.
    let finalRow = execData;
    try {
      finalRow = (await fetchExecutionRow<ExecutionStatusRow>(jobId)) ?? execData;
    } catch { /* non-fatal — the lean row still ends the run */ }

    // A trace timeout must not hide a known terminal status. A newer
    // poll/job, however, owns the state and must not be stopped here.
    if (this.latestPoll !== controller) return;
    this.haltFromTick();
    publishRunStatus(jobId, execData, finalRow);
    console.log(`[TracePolling] Stopped after job finished`);
  }

  private async fetchFinalTraces(jobId: string, signal: AbortSignal): Promise<void> {
    try {
      const finalResp = await apiClient.get<TracePage>(`/traces/job/${jobId}`, {
        signal,
        params: { limit: FINAL_TRACE_PAGE_LIMIT, since_id: this.lastTraceId }
      });
      const finalTraces = finalResp.data?.traces;
      if (!signal.aborted && Array.isArray(finalTraces) && finalTraces.length > 0) {
        console.log(`[TracePolling] Final fetch: ${finalTraces.length} traces`);
        this.lastTraceId = publishTraceBatch(jobId, finalTraces, this.lastTraceId);
      }
    } catch { /* non-fatal */ }
  }

  /**
   * The status probe was rejected. A 404 (NotFoundError) means the row no
   * longer exists for this workspace — deleted, or it belongs to a group you
   * no longer have selected. Anything else (offline, 5xx, timeout) is
   * transient. Stop only after several CONSECUTIVE 404s, so a momentary
   * just-created/not-yet-persisted race can't kill a real run; otherwise the
   * poller would hammer /executions + /traces every 2s with 404s forever (and
   * a page refresh would re-detect the dead job and resume the storm).
   */
  private handleStatusRejected(jobId: string, reason: unknown): TickOutcome {
    const { httpStatus, message } = describeRejection(reason);
    if (httpStatus !== 404) {
      // Transient failure — don't count it toward "gone".
      this.notFoundCount = 0;
      console.log(`[TracePolling] Execution status poll failed (transient):`, message || httpStatus || 'unknown');
      return 'continue';
    }
    this.notFoundCount += 1;
    console.log(`[TracePolling] Status 404 for job ${jobId} (${this.notFoundCount}/${NOT_FOUND_LIMIT})`);
    if (this.notFoundCount < NOT_FOUND_LIMIT) return 'continue';

    console.warn(`[TracePolling] Job ${jobId} not found after ${NOT_FOUND_LIMIT} polls — stopping and abandoning`);
    this.haltFromTick();
    this.notFoundCount = 0;
    // Let ChatMode (and any other consumer) drop the running banner + the
    // durable IndexedDB reconnect marker so a refresh / session-switch
    // can't resurrect this dead job.
    window.dispatchEvent(new CustomEvent('jobNotFound', { detail: { jobId } }));
    return 'halt';
  }

  /**
   * Every HITL_POLL_EVERY_N_TICKS ticks, or on EVERY tick while the run
   * sits in WAITING_FOR_APPROVAL (the status create_approval_request
   * flips the execution to the moment a gate opens).
   */
  private async probeApprovals(jobId: string, signal: AbortSignal): Promise<TickOutcome> {
    this.pollTick += 1;
    const due = this.pollTick % HITL_POLL_EVERY_N_TICKS === 0 || this.lastStatus === 'waiting_for_approval';
    if (!due) return 'continue';
    await probePendingApproval(jobId, signal, this.seenApprovalIds);
    return signal.aborted ? 'halt' : 'continue';
  }

  private publishNewTraces(jobId: string, traces: Trace[] | undefined): void {
    if (!Array.isArray(traces) || traces.length === 0) return;
    console.log(`[TracePolling] ${traces.length} new traces for job ${jobId}`);
    this.lastTraceId = publishTraceBatch(jobId, traces, this.lastTraceId);
  }
}
