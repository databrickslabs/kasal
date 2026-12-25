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
import { HITLService, type HITLApprovalResponse } from '../../../api/execution/HITLService';
import { HITL_OUTPUT_PREVIEW_CHARS } from './constants';

/**
 * Rebuild the flat shape the SSE event carries: the backend spreads
 * gate_config (kind, tool_name, tool_args, agent_role, task_name,
 * message, timeout_*) next to job_id + approval_id.
 */
function buildHitlRequestDetail(
  jobId: string,
  approvalId: string,
  gateConfig: Record<string, unknown>,
): Record<string, unknown> {
  return { ...gateConfig, job_id: jobId, approval_id: approvalId };
}

/**
 * task_review gates carry an output preview over SSE (sliced from the
 * raw task output). gate_config doesn't include it and the status
 * endpoint omits the potentially-huge previous_crew_output, so fetch
 * the trimmed 'ui' view on demand. Non-fatal: the card renders without
 * the preview if this fails.
 */
async function attachOutputPreview(
  detail: Record<string, unknown>,
  gateConfig: Record<string, unknown>,
  pending: HITLApprovalResponse,
  signal: AbortSignal,
): Promise<void> {
  const wantsPreview =
    gateConfig.kind === 'task_review' &&
    detail.output_preview === undefined &&
    pending.has_previous_crew_output;
  if (!wantsPreview) return;
  try {
    const full = await HITLService.getApproval(pending.id, 'ui', signal);
    if (typeof full?.previous_crew_output === 'string') {
      detail.output_preview = full.previous_crew_output.slice(0, HITL_OUTPUT_PREVIEW_CHARS);
    }
  } catch {
    /* preview is cosmetic */
  }
}

/** The open, unexpired approval for this run, or null when there is none. */
async function readPendingApproval(
  jobId: string,
  signal: AbortSignal,
): Promise<HITLApprovalResponse | null> {
  const status = await HITLService.getExecutionHITLStatus(jobId, signal, { includeSnapshot: false });
  if (signal.aborted) return null;
  const pending = status?.pending_approval;
  if (!status?.has_pending_approval || !pending || pending.is_expired) return null;
  return pending;
}

/**
 * Probe once and dispatch 'hitlRequest' for a gate not announced before.
 * `seen` holds the approval ids already announced; the probe adds to it.
 */
export async function probePendingApproval(
  jobId: string,
  signal: AbortSignal,
  seen: Set<string>,
): Promise<void> {
  try {
    const pending = await readPendingApproval(jobId, signal);
    if (!pending) return;

    const key = String(pending.id);
    if (seen.has(key)) return;

    const gateConfig: Record<string, unknown> = pending.gate_config ?? {};
    const detail = buildHitlRequestDetail(jobId, key, gateConfig);
    await attachOutputPreview(detail, gateConfig, pending, signal);

    if (signal.aborted) return;
    console.log(`[TracePolling] Pending HITL approval ${key} for job ${jobId} — dispatching hitlRequest`);
    seen.add(key);
    window.dispatchEvent(new CustomEvent('hitlRequest', { detail }));
  } catch {
    /* best-effort probe — never break the main poll */
  }
}
