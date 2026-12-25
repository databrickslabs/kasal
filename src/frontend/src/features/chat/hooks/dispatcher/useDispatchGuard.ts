import { useCallback, useRef, useState } from 'react';
import type { DispatchLease } from './types';

/**
 * The one-dispatch-at-a-time guard of the ChatMode dispatcher.
 *
 * Held as a ref (read synchronously by a send) and mirrored as state: the
 * composer holds a message typed while one is in flight (ChatInput `sending`)
 * instead of clearing it into a dropped send.
 */
export function useDispatchGuard() {
  const isDispatchingRef = useRef(false);
  const [dispatching, setDispatching] = useState(false);
  const setGuard = useCallback((on: boolean) => {
    isDispatchingRef.current = on;
    setDispatching(on);
  }, []);
  // The dispatch holding the guard. Cancel aborts its request and releases the
  // guard at once; the cancelled dispatch, when it unwinds, must not release a
  // guard a later dispatch now holds.
  const inFlightRef = useRef<AbortController | null>(null);
  const cancelDispatch = useCallback(() => {
    const inFlight = inFlightRef.current;
    if (!inFlight) return;
    inFlightRef.current = null;
    inFlight.abort();
    setGuard(false);
  }, [setGuard]);
  /** Take the guard for one send, or null when another send holds it. */
  const tryBeginDispatch = useCallback((): DispatchLease | null => {
    if (isDispatchingRef.current) return null;
    setGuard(true);
    const inFlight = new AbortController();
    inFlightRef.current = inFlight;
    const release = () => {
      if (inFlightRef.current !== inFlight) return; // cancelled: already released
      inFlightRef.current = null;
      setGuard(false);
    };
    return { signal: inFlight.signal, release };
  }, [setGuard]);
  return { isDispatchingRef, dispatching, cancelDispatch, tryBeginDispatch };
}
