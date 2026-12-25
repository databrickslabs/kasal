import { useRecordsStore } from './useRecordsStore';
import { useBrowserSelection } from './useBrowserSelection';
import { useRunsList } from './useRunsList';
import { useRunTraces } from './useRunTraces';
import { useRunSelectionSync } from './useRunSelectionSync';
import { useRecordsFilters } from './useRecordsFilters';
import { useRecordsDerived } from './useRecordsDerived';
import { useDeleteRecords } from './useDeleteRecords';
import { type BrowserViewMode, backendChipColor, backendChipLabel } from './recordsBrowserModel';

interface RecordsBrowserOptions {
  open: boolean;
  initialRunId?: string;
  initialView?: BrowserViewMode;
}

/**
 * The whole view model of the Memory Browser. Hooks are called in this order
 * on purpose: React runs effects in call order, and the browser's effects
 * (fetch records, load runs, load traces, default run, load-all) must keep the
 * sequence they had in the single-component version.
 */
export function useRecordsBrowser({ open, initialRunId, initialView }: RecordsBrowserOptions) {
  const selection = useBrowserSelection(initialRunId, initialView);
  const store = useRecordsStore({
    open,
    initialRunId,
    setSelectedRunId: selection.setSelectedRunId,
    setLoadAll: selection.setLoadAll,
  });
  const runsList = useRunsList(open);
  const traceFacts = useRunTraces(open, selection.selectedRunId);
  useRunSelectionSync({
    open,
    runs: runsList.runs,
    runsLoaded: runsList.runsLoaded,
    selectedRunId: selection.selectedRunId,
    setSelectedRunId: selection.setSelectedRunId,
    loadAll: selection.loadAll,
    loading: store.loading,
    fullyLoaded: store.fullyLoaded,
    load: store.load,
  });
  const filterState = useRecordsFilters();
  const derived = useRecordsDerived({
    records: store.records,
    selectedRunId: selection.selectedRunId,
    memoryMode: selection.memoryMode,
    traceFacts,
    filters: filterState.filters,
  });
  const deletion = useDeleteRecords({
    fetchRecords: store.fetchRecords,
    resetFilters: filterState.resetFilters,
  });

  return {
    ...store,
    ...selection,
    ...runsList,
    ...filterState,
    traceFacts,
    derived,
    deletion,
    latestRunId: runsList.runs[0]?.job_id,
    backendLabel: backendChipLabel(store.backend),
    backendColor: backendChipColor(store.backend),
  };
}

export type RecordsBrowserModel = ReturnType<typeof useRecordsBrowser>;
