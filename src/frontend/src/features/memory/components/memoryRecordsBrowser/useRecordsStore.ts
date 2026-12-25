import { useCallback, useEffect, useState } from 'react';
import { apiClient } from '../../../../shared/api/client';
import { type MemoryRecord, type RecordsResponse } from '../memoryData';
import { PAGE_SIZE } from './recordsBrowserModel';

interface RecordsStoreOptions {
  open: boolean;
  initialRunId?: string;
  setSelectedRunId: (runId: string) => void;
  setLoadAll: (loadAll: boolean) => void;
}

/**
 * The record page held by the browser. Loads from the top of the store,
 * REPLACING the list (one fetch, one update), and re-picks the default run
 * whenever a fresh load starts.
 */
export function useRecordsStore({
  open,
  initialRunId,
  setSelectedRunId,
  setLoadAll,
}: RecordsStoreOptions) {
  const [records, setRecords] = useState<MemoryRecord[]>([]);
  const [total, setTotal] = useState(0);
  // True once a fetch returns fewer rows than asked for — i.e. we've pulled the
  // whole store. Derived from the result (not records.length >= total) so an
  // over-estimated `total` can't drive an endless reload loop.
  const [fullyLoaded, setFullyLoaded] = useState(false);
  const [backend, setBackend] = useState<string>('');
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  // Load the newest `limit` records from the top of the store, REPLACING the
  // list. We always read from offset 0 (no append/dedup paging) so there's no
  // offset drift and no per-chunk re-render loop — one fetch, one update.
  const load = useCallback(async (limit: number) => {
    setLoading(true);
    setError(null);
    try {
      const response = await apiClient.get<RecordsResponse>('/memory-backend/records', {
        params: { limit, offset: 0 },
      });
      const page = response.data.records || [];
      setRecords(page);
      setBackend(response.data.backend || '');
      setTotal(response.data.total ?? page.length);
      // Fewer rows than requested ⇒ that's the whole store.
      setFullyLoaded(page.length < limit);
    } catch (err: unknown) {
      const msg = err instanceof Error ? err.message : String(err);
      setError(`Failed to load memory records: ${msg}`);
      setRecords([]);
      setTotal(0);
    } finally {
      setLoading(false);
    }
  }, []);

  const fetchRecords = useCallback(() => {
    // Re-pick the default run once the fresh page is in — unless we were opened
    // pinned to a specific run (ChatMode graph), in which case keep that.
    setSelectedRunId(initialRunId || '');
    // Back to the fast default (latest run only) unless pinned to a run.
    setLoadAll(Boolean(initialRunId));
    return load(PAGE_SIZE);
  }, [load, initialRunId, setSelectedRunId, setLoadAll]);

  const hasMore = !fullyLoaded && records.length < total;

  useEffect(() => {
    if (open) {
      fetchRecords();
    }
  }, [open, fetchRecords]);

  return {
    records,
    total,
    fullyLoaded,
    backend,
    loading,
    error,
    hasMore,
    load,
    fetchRecords,
  };
}
