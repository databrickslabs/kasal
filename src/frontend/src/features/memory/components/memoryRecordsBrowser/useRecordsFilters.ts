import { useCallback, useMemo, useState } from 'react';
import { type RecordFilters, toggleSetMember } from './recordsBrowserModel';

/** Sidebar and pinned-concept filter state, plus the expansion state of cards. */
export function useRecordsFilters() {
  const [search, setSearch] = useState('');
  const [selectedAgents, setSelectedAgents] = useState<Set<string>>(new Set());
  const [selectedCategories, setSelectedCategories] = useState<Set<string>>(new Set());
  const [importanceRange, setImportanceRange] = useState<[number, number]>([0, 1]);
  const [expandedIds, setExpandedIds] = useState<Set<string>>(new Set());

  const filters = useMemo<RecordFilters>(
    () => ({ search, selectedAgents, selectedCategories, importanceRange }),
    [search, selectedAgents, selectedCategories, importanceRange],
  );

  const toggleCategory = useCallback((key: string) => {
    setSelectedCategories((prev) => toggleSetMember(prev, key));
  }, []);

  const toggleAgent = useCallback((name: string) => {
    setSelectedAgents((prev) => toggleSetMember(prev, name));
  }, []);

  const toggleExpanded = useCallback((id: string | null) => {
    if (!id) return;
    setExpandedIds((prev) => toggleSetMember(prev, id));
  }, []);

  const resetFilters = useCallback(() => {
    setSearch('');
    setSelectedAgents(new Set());
    setSelectedCategories(new Set());
    setImportanceRange([0, 1]);
  }, []);

  return {
    filters,
    setSearch,
    setImportanceRange,
    toggleCategory,
    toggleAgent,
    toggleExpanded,
    resetFilters,
    expandedIds,
  };
}
