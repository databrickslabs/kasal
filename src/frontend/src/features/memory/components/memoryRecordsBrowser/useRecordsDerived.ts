import { useMemo } from 'react';
import {
  type DerivedIndex,
  type MemoryRecord,
  type RunMemoryMode,
  type RunTraceFacts,
  deriveIndex,
  recordsForRun,
} from '../memoryData';
import {
  ALL_RUNS,
  type RecordFilters,
  filterAndSortRecords,
  hasActiveFilters,
  sortAgentStats,
  sortCategoryStats,
} from './recordsBrowserModel';

interface RecordsDerivedOptions {
  records: MemoryRecord[];
  selectedRunId: string;
  memoryMode: RunMemoryMode;
  traceFacts: RunTraceFacts;
  filters: RecordFilters;
}

export interface RecordsDerived {
  scopedRecords: MemoryRecord[];
  index: DerivedIndex;
  categoryStats: ReturnType<typeof sortCategoryStats>;
  agentStats: ReturnType<typeof sortAgentStats>;
  filteredRecords: MemoryRecord[];
  filtersActive: boolean;
}

/**
 * Everything the views derive from the loaded store: the run's scope, the
 * concept/agent index and the filtered card list.
 */
export function useRecordsDerived({
  records,
  selectedRunId,
  memoryMode,
  traceFacts,
  filters,
}: RecordsDerivedOptions): RecordsDerived {
  // Records scoped to the selected run (or all records for the full graph).
  const scopedRecords = useMemo(() => {
    if (selectedRunId === ALL_RUNS || !selectedRunId) return records;
    return recordsForRun(records, memoryMode, traceFacts, selectedRunId);
  }, [records, selectedRunId, memoryMode, traceFacts]);

  const index = useMemo(() => deriveIndex(scopedRecords), [scopedRecords]);
  const categoryStats = useMemo(() => sortCategoryStats(index), [index]);
  const agentStats = useMemo(() => sortAgentStats(index), [index]);
  const filteredRecords = useMemo(
    () => filterAndSortRecords(scopedRecords, filters),
    [scopedRecords, filters],
  );

  return {
    scopedRecords,
    index,
    categoryStats,
    agentStats,
    filteredRecords,
    filtersActive: hasActiveFilters(filters),
  };
}
