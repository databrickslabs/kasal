import { useCallback, useEffect, useState } from 'react';
import { runService } from '../../../../api/execution/ExecutionHistoryService';
import { type Run } from '../../../../types/execution/run';
import { timeMs } from '../memoryData';

/**
 * The group's crew runs, newest first — exactly like the crew-canvas job
 * history. Bypasses the runs cache so a crew you JUST ran shows up as latest.
 */
export function useRunsList(open: boolean) {
  const [runs, setRuns] = useState<Run[]>([]);
  const [runsLoaded, setRunsLoaded] = useState(false);

  const loadRuns = useCallback(async () => {
    try {
      runService.invalidateRunsCache();
      const resp = await runService.getRuns(100);
      const sorted = [...(resp.runs || [])].sort(
        (a, b) => timeMs(b.created_at) - timeMs(a.created_at),
      );
      setRuns(sorted);
    } catch {
      setRuns([]);
    } finally {
      setRunsLoaded(true);
    }
  }, []);

  useEffect(() => {
    if (open) loadRuns();
  }, [open, loadRuns]);

  return { runs, runsLoaded, loadRuns };
}
