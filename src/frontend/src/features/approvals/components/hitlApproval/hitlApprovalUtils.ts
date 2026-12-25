/** Pure helpers behind the HITL approval dialog. */
import type { ExecutionHITLStatus, HITLApprovalResponse } from '../../../../api/execution/HITLService';

/** The gate_config fields the dialog reads. */
export interface GateConfigView {
  kind?: string;
  message?: string;
  agent_role?: string;
  tool_name?: string;
  tool_args?: Record<string, string>;
}

export const gateConfigOf = (approval: HITLApprovalResponse): GateConfigView =>
  (approval.gate_config ?? {}) as GateConfigView;

/** The ask, as the dialog's headline: the tool to run, or the gate's message. */
export const gateHeadline = (gateConfig: GateConfigView): string => {
  if (gateConfig.kind === 'tool_call' && gateConfig.tool_name) return `Run ${gateConfig.tool_name}?`;
  return gateConfig.message || 'Approval Required';
};

/**
 * The approval to show: the requested pending one when an id is given (from the
 * history or the current pending gate), otherwise the current pending gate.
 */
export const selectPendingApproval = (
  status: ExecutionHITLStatus,
  approvalId: number | undefined,
): HITLApprovalResponse | null | undefined => {
  if (!approvalId) return status.pending_approval;
  const candidates = [...status.approval_history, ...(status.pending_approval ? [status.pending_approval] : [])];
  return candidates.find(item => item.id === approvalId && item.status === 'pending');
};

/** previous_crew_output parsed as an object, or null when absent or not a JSON object. */
export const parsePreviousOutput = (raw: string | null | undefined): Record<string, unknown> | null => {
  if (!raw) return null;
  try {
    const p = JSON.parse(raw);
    return p && typeof p === 'object' ? (p as Record<string, unknown>) : null;
  } catch {
    return null;
  }
};

/** Format time remaining */
export const formatTimeRemaining = (expiresAt: string | null | undefined): string => {
  if (!expiresAt) return 'No expiry';

  const now = new Date();
  const expires = new Date(expiresAt);
  const diff = expires.getTime() - now.getTime();

  if (diff <= 0) return 'Expired';

  const hours = Math.floor(diff / (1000 * 60 * 60));
  const minutes = Math.floor((diff % (1000 * 60 * 60)) / (1000 * 60));

  if (hours > 24) {
    const days = Math.floor(hours / 24);
    return `${days}d ${hours % 24}h remaining`;
  }
  if (hours > 0) {
    return `${hours}h ${minutes}m remaining`;
  }
  return `${minutes}m remaining`;
};

const PIPELINE_CONFIG_KEYS = ['join_key_map', 'enrichment_joins', 'switch_decompositions', 'filter_sets', 'measure_resolutions'];

/** A pipeline config in the previous output (its proposed_config, or the output itself), for the Config Editor. */
export const extractPipelineConfig = (parsed: Record<string, unknown> | null): Record<string, unknown> | null => {
  if (parsed?.proposed_config) return parsed.proposed_config as Record<string, unknown>;
  if (parsed && PIPELINE_CONFIG_KEYS.some(k => k in parsed)) return parsed;
  return null;
};

/** "Loading output for review (879 KB)…" — the size suffix when the status gave one. */
export const outputSizeSuffix = (size: number | null | undefined): string =>
  size ? ` (${Math.round(size / 1024)} KB)…` : '…';

/** The gate node id's last two segments, for the metadata row. */
export const shortGateId = (gateNodeId: string | null | undefined): string =>
  gateNodeId?.split('-').slice(-2).join('-') || 'N/A';
