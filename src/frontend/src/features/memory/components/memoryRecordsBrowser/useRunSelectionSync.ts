import { useEffect } from 'react';
import { type Run } from '../../../../types/execution/run';
import { BULK_FETCH } from '../memoryData';
import { ALL_RUNS } from './recordsBrowserModel';

interface RunSelectionSyncOptions {
  open: boolean;
  runs: Run[];
  runsLoaded: boolean;
  selectedRunId: string;
  setSelectedRunId: (runId: string) => void;
  loadAll: boolean;
  loading: boolean;
  fullyLoaded: boolean;
  load: (limit: number) => Promise<void>;
}

/**
 * Keeps the run selection and the store load in step with the runs list: a
 * default run is picked once runs arrive, and "load everything" fires once
 * when the user asks for more than the default latest run.
 */
export function useRunSelectionSync({
  open,
  runs,
  runsLoaded,
  selectedRunId,
  setSelectedRunId,
  loadAll,
  loading,
  fullyLoaded,
  load,
}: RunSelectionSyncOptions): void {
  // Default the view to the LATEST run (newest first), like the job history —
  // that's the run you just kicked off. Set once, as soon as runs load.
  useEffect(() => {
    if (!runsLoaded || selectedRunId) return;
    setSelectedRunId(runs.length ? runs[0].job_id : ALL_RUNS);
  }, [runsLoaded, selectedRunId, runs, setSelectedRunId]);

  // On demand, load the WHOLE store in ONE request (offset 0, replace) — no
  // paging loop, so no flicker. Runs once when the user asks for more than the
  // default latest run (loadAll) and we don't already have everything.
  useEffect(() => {
    if (!open || !runsLoaded || !loadAll || loading || fullyLoaded) return;
    load(BULK_FETCH);
  }, [open, runsLoaded, loadAll, loading, fullyLoaded, load]);
}
