// Serialises run starts: a second click while one is starting is ignored.

/**
 * Ignore Run (and the inputs dialog's confirm) while an earlier one is still
 * starting its run.
 *
 * Before the POST, a click spends a second or two on the tool list and the
 * agent and task refreshes, and the button only turns into Stop once the job
 * exists. A second click in that window used to start a second, billed run.
 * `onStarting` lets the button show the start in progress.
 */
let runStartInFlight = false;
export function oneStartAtATime<A extends unknown[]>(
  onStarting: (starting: boolean) => void,
  start: (...args: A) => Promise<void>,
) {
  return async (...args: A): Promise<void> => {
    if (runStartInFlight) return;
    runStartInFlight = true;
    onStarting(true);
    try {
      await start(...args);
    } finally {
      runStartInFlight = false;
      onStarting(false);
    }
  };
}
