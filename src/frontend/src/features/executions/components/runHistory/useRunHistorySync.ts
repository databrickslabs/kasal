/** The effects that keep the run history panel in sync with the server and its parent. */
import { useEffect, useRef, type MutableRefObject } from 'react';
import type { Run } from '../../../../api/execution/ExecutionHistoryService';
import { refreshRecipeIndexIfStale } from '../recipeIndexCache';

type FetchRuns = () => Promise<unknown>;

interface RunHistorySyncOptions {
  runs: Run[];
  searchQuery: string;
  fetchRuns: FetchRuns;
  showTraceOpen: boolean;
  showLogsDialog: boolean;
  onExecutionCountChange?: (count: number) => void;
  setLocalPage: (page: number) => void;
}

/** Initial fetch, once per mounted panel. */
const useInitialFetch = (fetchRuns: FetchRuns, isInitializedRef: MutableRefObject<boolean>) => {
  useEffect(() => {
    // Prevent duplicate initialization
    if (isInitializedRef.current) {
      return;
    }

    console.log('=== DEBUG: RunHistory useEffect - initializing ===');
    isInitializedRef.current = true;

    // Initial fetch and setup function
    const initializeAndSetup = async () => {
      try {
        await fetchRuns();
      } catch (err) {
        console.error('[RunHistory] Error in initial fetch:', err);
      }

      // SSE handles all updates automatically - no polling or user activity tracking needed
      // Just return empty cleanup function
      return () => {
        // Cleanup handled by SSE connection manager
      };
    };

    // Store cleanup function
    const cleanup = initializeAndSetup();

    // Return cleanup function
    return () => {
      console.log('=== DEBUG: RunHistory useEffect cleanup running ===');
      cleanup.then(cleanupFn => cleanupFn());
    };
  }, [fetchRuns, isInitializedRef]);
};

/** Immediate refresh on execution creation or update (the refreshRunHistory event). */
const useRefreshEvent = (fetchRuns: FetchRuns) => {
  useEffect(() => {
    // Create an event listener for the refreshRunHistory event
    const handleRefreshRunHistory = () => {
      console.log('[RunHistory] Received refreshRunHistory event, fetching latest runs');
      fetchRuns().catch(err => console.error('[RunHistory] Error refreshing on event:', err));
    };

    // Add event listener
    window.addEventListener('refreshRunHistory', handleRefreshRunHistory);

    // Clean up listener on component unmount
    return () => {
      window.removeEventListener('refreshRunHistory', handleRefreshRunHistory);
    };
  }, [fetchRuns]);
};

/**
 * SSE handles all run updates, so there is no polling here: the panel fetches
 * once, re-fetches when a dialog closes or a refreshRunHistory event fires, and
 * reports its run count to the parent. The effects keep their original order.
 */
export const useRunHistorySync = ({
  runs, searchQuery, fetchRuns, showTraceOpen, showLogsDialog, onExecutionCountChange, setLocalPage,
}: RunHistorySyncOptions) => {
  const isInitializedRef = useRef<boolean>(false);
  const previousTraceOpenRef = useRef<boolean>(false);
  const previousLogsDialogRef = useRef<boolean>(false);

  // Effect for initializing ref values
  useEffect(() => {
    previousTraceOpenRef.current = showTraceOpen;
    previousLogsDialogRef.current = showLogsDialog;
  }, [showTraceOpen, showLogsDialog]);

  // Reset local page when runs change or search query changes
  useEffect(() => {
    setLocalPage(1);
  }, [runs.length, searchQuery, setLocalPage]);

  // Notify parent of execution count changes
  useEffect(() => {
    if (onExecutionCountChange) {
      onExecutionCountChange(runs.length);
    }
  }, [runs.length, onExecutionCountChange]);

  // A row is on screen before its recipe is mined, so re-read the job→recipe
  // index as the list changes (self-throttled by a TTL) — otherwise the Reusable
  // control never appears for a just-finished run until a full page reload. The
  // cache also re-reads on job completion, which is when mining actually runs.
  useEffect(() => {
    refreshRecipeIndexIfStale();
  }, [runs]);

  useInitialFetch(fetchRuns, isInitializedRef);

  // Effect for handling dialog state changes
  useEffect(() => {
    if (!isInitializedRef.current) {
      return;
    }

    // Only re-load data if we're closing dialogs (potentially stale data)
    const isClosingTrace = previousTraceOpenRef.current && !showTraceOpen;
    const isClosingLogs = previousLogsDialogRef.current && !showLogsDialog;

    if (isClosingTrace || isClosingLogs) {
      console.log('[RunHistory] Dialog closed, refreshing data');
      fetchRuns().catch(err => console.error('[RunHistory] Error refreshing after dialog close:', err));
    }
  }, [showTraceOpen, showLogsDialog, fetchRuns]);

  useRefreshEvent(fetchRuns);
};
