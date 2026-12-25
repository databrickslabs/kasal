/** Cadences, budgets and limits for the REST trace poller (see useTracePolling). */

export const POLL_INTERVAL_MS = 2000;
/**
 * Cadence while the tab is hidden. Background tabs used to keep polling at the
 * full 2s × 3-requests rate for the whole run — the single biggest source of
 * sustained deployed backend load. A hidden tab only needs a slow heartbeat;
 * returning to the tab polls immediately and restores the fast cadence.
 */
export const HIDDEN_POLL_INTERVAL_MS = 15000;
/** Delay before starting polling after jobCreated — gives SSE a chance to work */
export const SSE_GRACE_PERIOD_MS = 4000;
export const SSE_SILENCE_MS = 15000;
export const POLL_TIMEOUT_MS = 15000;
/**
 * Consecutive 404s on the /executions/{id} status probe before we conclude the
 * job is gone (deleted, or it belongs to a workspace you no longer have
 * selected) and stop polling. Requiring several in a row — not just one — keeps
 * a brief just-created/not-yet-persisted race from killing a real run.
 */
export const NOT_FOUND_LIMIT = 3;
/**
 * How often the HITL pending-approval probe runs, in poll ticks. The endpoint
 * is cheap (~300 bytes) but there's no need to hit it on every 2s tick — every
 * 2nd tick (≈4s) is fast enough for a human-facing approval prompt. While the
 * run is WAITING_FOR_APPROVAL the probe runs on EVERY tick instead, so a
 * freshly opened gate surfaces at the full poll cadence.
 */
export const HITL_POLL_EVERY_N_TICKS = 2;
/** Preview length for task_review output — mirrors the backend's SSE payload
 *  (_OUTPUT_PREVIEW_CHARS = 500 in human_review_guardrail.py). */
export const HITL_OUTPUT_PREVIEW_CHARS = 500;
/** Page size of the per-tick incremental trace read. */
export const TRACE_PAGE_LIMIT = 50;
/** Page size of the one final trace read once a run reaches a terminal state. */
export const FINAL_TRACE_PAGE_LIMIT = 500;
/** Run statuses after which the poller does its final read and stops. */
export const TERMINAL_STATUSES = ['completed', 'failed', 'stopped', 'cancelled'];
