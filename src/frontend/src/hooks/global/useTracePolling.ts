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

import { useEffect, useRef } from 'react';
import { TracePoller } from './tracePolling/TracePoller';
import { attachPollerListeners } from './tracePolling/pollerListeners';

/**
 * Hook that polls for execution state when SSE is unavailable.
 * Uses a grace period for SSE, then reconciles on silence or disconnection.
 * The poll engine lives in tracePolling/TracePoller; this hook owns one
 * instance for its lifetime and wires it to the transport state and the
 * job lifecycle window events.
 */
export const useTracePolling = (connectionState = 'connected') => {
  const pollerRef = useRef<TracePoller | null>(null);
  if (pollerRef.current === null) pollerRef.current = new TracePoller();
  const poller = pollerRef.current;

  useEffect(() => {
    poller.resumeIfDisconnected(connectionState);
  }, [connectionState, poller]);

  // Listen for job lifecycle events
  useEffect(() => attachPollerListeners(poller), [poller]);

  return { startPolling: poller.startPolling, stopPolling: poller.stopPolling };
};
