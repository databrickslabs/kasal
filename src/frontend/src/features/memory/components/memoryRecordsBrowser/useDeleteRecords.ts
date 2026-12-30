import { useCallback, useState } from 'react';
import { useCanClearWorkspace } from '../../../../hooks/useCanClearWorkspace';
import { apiClient } from '../../../../shared/api/client';
import { apiErrorMessage } from '../../../configuration/components/apiErrorMessage';
import { type RecordsFeedback, deleteSuccessMessage } from './recordsBrowserModel';

interface DeleteRecordsOptions {
  fetchRecords: () => Promise<void>;
  resetFilters: () => void;
}

/** "Delete all memory records" confirmation, its request and the result toast. */
export function useDeleteRecords({ fetchRecords, resetFilters }: DeleteRecordsOptions) {
  const canDelete = useCanClearWorkspace();
  const [confirmOpen, setConfirmOpen] = useState(false);
  const [deleting, setDeleting] = useState(false);
  const [feedback, setFeedback] = useState<RecordsFeedback | null>(null);

  const deleteAll = useCallback(async () => {
    setDeleting(true);
    try {
      const response = await apiClient.delete<{
        backend: string;
        deleted: number;
      }>('/memory-backend/records');
      const deleted = response.data?.deleted ?? 0;
      setFeedback({
        severity: 'success',
        message: deleteSuccessMessage(deleted),
      });
      resetFilters();
      await fetchRecords();
    } catch (err: unknown) {
      const msg = apiErrorMessage(err, err instanceof Error ? err.message : String(err));
      setFeedback({ severity: 'error', message: `Delete failed: ${msg}` });
    } finally {
      setDeleting(false);
      setConfirmOpen(false);
    }
  }, [fetchRecords, resetFilters]);

  return { canDelete, confirmOpen, setConfirmOpen, deleting, feedback, setFeedback, deleteAll };
}
