import { useCallback, useRef } from 'react';
import { runService } from '../../../../api/execution/ExecutionHistoryService';
import type { UCMVResult } from '../UCMVResultViewer';

/** Saves edits to a UCMV result against its run, and tracks which run was auto-saved. */
export function useUcmvAutoSave(jobId: string | undefined) {
  // Track latest edited UCMV result for save
  const editedUcmvResult = useRef<UCMVResult | null>(null);

  // Save handler for UCMVResultViewer edits
  const onSaveUcmv = useCallback(async (updated: UCMVResult) => {
    if (!jobId) return;
    editedUcmvResult.current = updated;
    await runService.updateExecutionResult(
      jobId,
      updated as unknown as Record<string, unknown>
    );
  }, [jobId]);

  // Auto-save UCMV result when displayed (so UCMV Validator can find it in the flow).
  // This mirrors what the Pipeline Config Generator does: persisting output so the
  // next crew in the flow can pick it up from the DB without manual "Save Changes".
  const autoSavedUcmvJobRef = useRef<string | null>(null);

  return { onSaveUcmv, autoSavedUcmvJobRef };
}
