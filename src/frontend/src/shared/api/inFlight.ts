/**
 * De-duplicate concurrent reads of the same resource.
 *
 * Callers that fire the same GET at the same moment (two previews deriving the
 * same run, a status probe racing a result fetch) share ONE request and its
 * promise. The entry is dropped as soon as the request settles, success or
 * failure, so this is not a cache: a later call asks the backend again, and
 * resolved-value caching stays with the caller that owns it.
 *
 * An abort signal is never forwarded into the shared request. A caller that
 * aborts stops waiting and rejects with the signal's reason; the request keeps
 * running for the other callers that joined it.
 */
const inFlight = new Map<string, Promise<unknown>>();

export function shareInFlight<T>(
  key: string,
  load: () => Promise<T>,
  signal?: AbortSignal,
): Promise<T> {
  let shared = inFlight.get(key) as Promise<T> | undefined;
  if (!shared) {
    shared = Promise.resolve()
      .then(load)
      .finally(() => {
        inFlight.delete(key);
      });
    inFlight.set(key, shared);
  }
  if (!signal) return shared;
  return new Promise<T>((resolve, reject) => {
    if (signal.aborted) {
      reject(signal.reason);
      return;
    }
    const onAbort = () => reject(signal.reason);
    signal.addEventListener('abort', onAbort, { once: true });
    shared!.then(resolve, reject).finally(() => {
      signal.removeEventListener('abort', onAbort);
    });
  });
}

/** Number of requests currently in flight under the de-dupe map (tests and diagnostics). */
export function inFlightCount(): number {
  return inFlight.size;
}
