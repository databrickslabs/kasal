/**
 * Pure helpers for the Memory Browser dialog: constants, filter rules, sort
 * order, labels and per-card facts. No React, no MUI.
 */
import type { Run } from '../../../../types/execution/run';
import {
  type DerivedIndex,
  type MemoryRecord,
  formatRelative,
  normalizeCategory,
  parseCrewFromScope,
  recordAgent,
} from '../memoryData';

// Sentinel run id for the opt-in "show every run at once" (full graph) view.
export const ALL_RUNS = '__all__';

// Records fetched per page for the card list. We page through the store with
// `offset` ("Load more") so we never mount thousands of card DOM nodes at once.
export const PAGE_SIZE = 250;

export type BrowserViewMode = 'cards' | 'concepts' | 'graph' | 'ontology';

export interface RecordFilters {
  search: string;
  selectedAgents: Set<string>;
  selectedCategories: Set<string>;
  importanceRange: [number, number];
}

export interface RecordsFeedback {
  severity: 'success' | 'error';
  message: string;
}

/** Id used for expansion state; records without an id fall back to their index. */
export const expansionKey = (record: MemoryRecord, idx: number): string =>
  record.id ?? `idx-${idx}`;

/** A copy of `prev` with `key` added, or removed when already present. */
export const toggleSetMember = (prev: Set<string>, key: string): Set<string> => {
  const next = new Set(prev);
  if (next.has(key)) next.delete(key);
  else next.add(key);
  return next;
};

const matchesImportance = (record: MemoryRecord, range: [number, number]): boolean =>
  !(record.importance < range[0] || record.importance > range[1]);

const matchesAgents = (record: MemoryRecord, selectedAgents: Set<string>): boolean => {
  if (selectedAgents.size === 0) return true;
  const agent = recordAgent(record);
  return !!agent && selectedAgents.has(agent);
};

const matchesCategories = (record: MemoryRecord, selectedCategories: Set<string>): boolean => {
  if (selectedCategories.size === 0) return true;
  const recordKeys = new Set((record.categories || []).map(normalizeCategory));
  for (const pinned of selectedCategories) {
    if (!recordKeys.has(pinned)) return false;
  }
  return true;
};

const matchesSearch = (record: MemoryRecord, q: string): boolean => {
  if (!q) return true;
  const hay = `${record.content} ${record.scope} ${(record.categories || []).join(' ')}`.toLowerCase();
  return hay.includes(q);
};

const byImportanceThenRecent = (a: MemoryRecord, b: MemoryRecord): number => {
  const byImp = b.importance - a.importance;
  if (byImp !== 0) return byImp;
  return (b.created_at || '').localeCompare(a.created_at || '');
};

/** Records passing every active filter, most important and most recent first. */
export function filterAndSortRecords(records: MemoryRecord[], filters: RecordFilters): MemoryRecord[] {
  const q = filters.search.trim().toLowerCase();
  const filtered = records.filter(
    (record) =>
      matchesImportance(record, filters.importanceRange) &&
      matchesAgents(record, filters.selectedAgents) &&
      matchesCategories(record, filters.selectedCategories) &&
      matchesSearch(record, q),
  );
  return filtered.sort(byImportanceThenRecent);
}

export function hasActiveFilters(filters: RecordFilters): boolean {
  return (
    !!filters.search ||
    filters.selectedAgents.size > 0 ||
    filters.selectedCategories.size > 0 ||
    filters.importanceRange[0] > 0 ||
    filters.importanceRange[1] < 1
  );
}

/** Min–max importance of the scoped records, as shown on the Avg importance tile. */
export function importanceRangeHint(records: MemoryRecord[]): string {
  return `Range ${Math.min(...records.map((r) => r.importance) || [0]).toFixed(2)} – ${Math.max(
    ...records.map((r) => r.importance) || [0],
  ).toFixed(2)}`;
}

export const backendChipLabel = (backend: string): string =>
  backend === 'default' ? 'Local (SQLite)' : backend || '…';

export const backendChipColor = (backend: string): 'primary' | 'success' | 'default' =>
  backend === 'databricks' ? 'primary' : backend === 'lakebase' ? 'success' : 'default';

export const runOptionLabel = (run: Run, latestRunId: string | undefined): string =>
  (run.job_id === latestRunId ? 'Latest · ' : '') +
  (run.run_name || `Run ${run.job_id.slice(0, 8)}`) +
  ` · ${formatRelative(run.created_at)}`;

export const deleteSuccessMessage = (deleted: number): string =>
  deleted > 0
    ? `Deleted ${deleted} local memory store${deleted === 1 ? '' : 's'}.`
    : 'No memory stores were found to delete.';

/** Who wrote a card's record and where in the crew it sits. */
export function recordCardFacts(record: MemoryRecord): {
  agent: string;
  crew: string | null;
  subScope: string;
} {
  const agent = recordAgent(record) || 'unknown agent';
  const crew = parseCrewFromScope(record.scope);
  const tail = record.scope
    .split('/agent/')
    .slice(1)
    .join('/agent/')
    .split('/')
    .slice(1) // drop the role segment itself
    .join('/');
  const subScope = tail ? `/${tail}` : '';
  return { agent, crew, subScope };
}

export const sortCategoryStats = (index: DerivedIndex) =>
  [...index.categories.values()].sort(
    (a, b) => b.count - a.count || b.avgImportance - a.avgImportance,
  );

export const sortAgentStats = (index: DerivedIndex) =>
  [...index.agents.values()].sort((a, b) => b.count - a.count);
