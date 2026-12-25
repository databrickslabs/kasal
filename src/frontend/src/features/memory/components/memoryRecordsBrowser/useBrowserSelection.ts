import { useState } from 'react';
import type { RunMemoryMode } from '../memoryData';
import { type BrowserViewMode } from './recordsBrowserModel';

/**
 * What the browser is pointed at: the selected run, whether the whole store
 * has been requested, the saved/recalled lens and the active view. Plain state
 * only; the effects that act on it live in the hooks that own the data.
 */
export function useBrowserSelection(initialRunId?: string, initialView?: BrowserViewMode) {
  // When opened scoped to a specific run (e.g. from a ChatMode message), start
  // on that run; otherwise '' lets the latest run-with-memory be auto-picked.
  const [selectedRunId, setSelectedRunId] = useState<string>(initialRunId || '');
  // Load the WHOLE store only on demand — the default (latest run) loads just
  // the first page so opening is fast and doesn't flicker. Turns true when the
  // user picks a run / "All runs", or when opened pinned to a run (ChatMode),
  // because then we need every record to show that run's full context.
  const [loadAll, setLoadAll] = useState<boolean>(Boolean(initialRunId));
  // For a selected run: 'saved' = what it WROTE; 'recalled' = what it READ.
  const [memoryMode, setMemoryMode] = useState<RunMemoryMode>('saved');
  const [viewMode, setViewMode] = useState<BrowserViewMode>(initialView || 'cards');
  return {
    selectedRunId,
    setSelectedRunId,
    loadAll,
    setLoadAll,
    memoryMode,
    setMemoryMode,
    viewMode,
    setViewMode,
  };
}
