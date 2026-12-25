import { useEffect, useState } from 'react';
import { fetchRunMemoryTraces } from '../memoryTraces';
import {
  EMPTY_RUN_TRACE_FACTS,
  type RunTraceFacts,
  runTraceFacts,
} from '../memoryData';
import { ALL_RUNS } from './recordsBrowserModel';

/**
 * For the selected run, the record ids it RECALLED and SAVED, read from its
 * memory_* traces. Resolved against the loaded store records by the caller.
 */
export function useRunTraces(open: boolean, selectedRunId: string): RunTraceFacts {
  const [traceFacts, setTraceFacts] = useState<RunTraceFacts>(EMPTY_RUN_TRACE_FACTS);

  useEffect(() => {
    if (!open || !selectedRunId || selectedRunId === ALL_RUNS) {
      setTraceFacts(EMPTY_RUN_TRACE_FACTS);
      return;
    }
    let cancelled = false;
    (async () => {
      try {
        // Only the run's memory_* rows, and ALL of them, a page at a time.
        const traces = await fetchRunMemoryTraces(selectedRunId, () => cancelled);
        if (!cancelled) setTraceFacts(runTraceFacts(traces));
      } catch {
        if (!cancelled) setTraceFacts(EMPTY_RUN_TRACE_FACTS);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [open, selectedRunId]);

  return traceFacts;
}
