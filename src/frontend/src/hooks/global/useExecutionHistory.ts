import { useState, useCallback, useEffect, useMemo, useRef } from 'react';
import type { Run } from '../../api/execution/ExecutionHistoryService';
import { useShallow } from 'zustand/react/shallow';
import { useRunStatusStore } from '../../store/runStatus';
import { toast } from 'react-hot-toast';
import { useTranslation } from 'react-i18next';
import { runService } from '../../api/execution/ExecutionHistoryService';
import { logger } from '../../utils/logger';
import { useScopedRuns } from '../../features/executions/components/useScopedRuns';
import { useGroupStore } from '../../store/groups';

// Create a specialized logger for this module
const historyLogger = logger.createChild('ExecutionHistory');

type SortField = 'status' | 'duration' | 'created_at';

export const useRunHistory = (jobIds?: string[]) => {
  const scoped = useScopedRuns(jobIds);
  const refreshScoped = scoped.refresh;
  const isScoped = jobIds !== undefined;
  const { t } = useTranslation();
  const [searchQuery, setSearchQuery] = useState('');
  const [page, setPage] = useState(1);
  const [sortField, setSortField] = useState<SortField>('created_at');
  const [sortOrder, setSortOrder] = useState<'asc' | 'desc'>('desc');
  const [showSkeleton, setShowSkeleton] = useState(false);
  const jobsPerPage = 200;

  const {
    runHistory: workspaceRuns,
    isLoading: workspaceLoading,
    error: workspaceError,
    fetchInitialRunHistory,
    setError
  } = useRunStatusStore(useShallow(state => ({
    runHistory: state.runHistory,
    isLoading: state.isLoading,
    error: state.error,
    fetchInitialRunHistory: state.fetchInitialRunHistory,
    setError: state.setError,
  })));

  const runHistory = isScoped ? scoped.runs : workspaceRuns;
  const isLoading = isScoped ? scoped.loading : workspaceLoading;
  const error = isScoped ? scoped.error : workspaceError;

  // Get the current group ID from the store (reactive)
  const currentGroupId = useGroupStore(state => state.currentGroupId);

  // Helper function to calculate duration for sorting
  const calculateSortDuration = (run: Run): number => {
    if (!run?.created_at) return 0;
    
    // Use completed_at, updated_at, or current time depending on status
    let endTime;
    if (run.status === 'running' || run.status === 'queued' || run.status === 'pending') {
      endTime = new Date(); // For active jobs, use current time
    } else {
      // For completed/failed jobs, use completed_at or updated_at
      endTime = run.completed_at ? new Date(run.completed_at) : 
                run.updated_at ? new Date(run.updated_at) : new Date();
    }
    
    const startTime = new Date(run.created_at);
    return endTime.getTime() - startTime.getTime();
  };

  // Memoize fetchRuns to prevent unnecessary re-renders
  const fetchRuns = useCallback(async () => {
    if (isScoped) {
      await refreshScoped();
      return { runs: [], total: 0, limit: 50, offset: 0 };
    }
    try {
      historyLogger.debug('fetchRuns called, updating via store...');
      // Use the store's built-in fetchInitialRunHistory method
      await fetchInitialRunHistory();

      // Get the latest state from the store after fetching
      const storeState = useRunStatusStore.getState();

      // Log the result
      historyLogger.debug(`fetchInitialRunHistory completed with ${storeState.runHistory.length} items`);

      // Return a properly structured response using the store's data
      return {
        runs: storeState.runHistory,
        total: storeState.runHistory.length,
        limit: 50,
        offset: 0
      };
    } catch (err) {
      historyLogger.error('Error in fetchRuns:', err);
      toast.error(t('runHistory.fetchRunsError'));

      // Even on error, return the current state
      const currentState = useRunStatusStore.getState();
      return {
        runs: currentState.runHistory || [],
        total: currentState.runHistory?.length || 0,
        limit: 50,
        offset: 0
      };
    }
  }, [fetchInitialRunHistory, t, isScoped, refreshScoped]);

  const handlePageChange = (_event: React.ChangeEvent<unknown>, value: number) => {
    setPage(value);
  };

  const handleSearchChange = (event: React.ChangeEvent<HTMLInputElement>) => {
    setSearchQuery(event.target.value);
    setPage(1); // Reset to first page when searching
  };

  const handleDeleteRun = async (runId: string) => {
    try {
      historyLogger.info(`Deleting run with ID: ${runId}`);
      const result = await runService.deleteRun(runId);
      historyLogger.debug('Delete result:', result);
      
      // Immediately remove the deleted run from the UI
      const currentState = useRunStatusStore.getState();
      
      // Remove this specific run from both runHistory and activeRuns
      useRunStatusStore.setState({
        ...currentState,
        runHistory: currentState.runHistory.filter(run => run.job_id !== runId),
        activeRuns: Object.fromEntries(
          Object.entries(currentState.activeRuns)
            .filter(([id]) => id !== runId)
        )
      });
      
      // Then fetch from scratch to ensure we have the latest data
      if (isScoped) await scoped.refresh();
      else await fetchInitialRunHistory();
    } catch (err) {
      historyLogger.error('Error deleting run:', err);
      toast.error(t('runHistory.deleteRunError'));
      setError('Failed to delete run');
    }
  };

  const handleDeleteAllRuns = async () => {
    if (isScoped) return;
    try {
      historyLogger.info('Deleting all runs');
      const result = await runService.deleteAllRuns();
      historyLogger.debug('Delete all result:', result);
      
      // Immediately clear all runs from the UI
      const currentState = useRunStatusStore.getState();
      
      // Clear both runHistory and activeRuns
      useRunStatusStore.setState({
        ...currentState,
        runHistory: [],
        activeRuns: {}
      });
      
      // Then fetch from scratch to ensure we have the latest data
      await fetchInitialRunHistory();
      
      toast.success(t('runHistory.deleteAllSuccess'));
    } catch (err) {
      historyLogger.error('Error deleting all runs:', err);
      toast.error(t('runHistory.deleteAllError'));
      setError('Failed to delete all runs');
    }
  };

  const handleSort = (field: SortField) => {
    if (sortField === field) {
      setSortOrder(sortOrder === 'asc' ? 'desc' : 'asc');
    } else {
      setSortField(field);
      setSortOrder('asc');
    }
  };

  // Filter the runs based on the search query AND group
  const filteredRuns = useMemo(() => {
    // Ensure runHistory is an array
    const safeRunHistory = Array.isArray(runHistory) ? runHistory : [];

    // Log for debugging
    historyLogger.debug(`Filtering runs - Total: ${safeRunHistory.length}, Selected Group: ${currentGroupId}`);

    // Filter by group first (security filter)
    let groupFilteredRuns = safeRunHistory;
    if (currentGroupId) {
      const beforeFilter = safeRunHistory.length;
      groupFilteredRuns = safeRunHistory.filter((run) => {
        // If the run has a group_id, it must match the selected workspace
        // If no group_id, check if it's an old run that should be filtered out
        if (run?.group_id) {
          const matches = run.group_id === currentGroupId;
          if (!matches) {
            historyLogger.debug(`Filtering out run ${run.run_name} - group ${run.group_id} doesn't match ${currentGroupId}`);
          }
          return matches;
        }
        // For runs without group_id (legacy), we can't verify ownership
        // These should be filtered out for security
        historyLogger.debug(`Filtering out run ${run?.run_name} - no group_id (legacy/orphan)`);
        return false;
      });
      historyLogger.debug(`Group filter applied: ${beforeFilter} → ${groupFilteredRuns.length} runs`);
    } else {
      // No selected group - this shouldn't happen in normal operation
      historyLogger.warn('No currentGroupId found - returning empty array for security');
      groupFilteredRuns = [];
    }

    // Then filter by search query
    return searchQuery
      ? groupFilteredRuns.filter((run) => {
          // Convert search query and run name to lowercase for case-insensitive search
          const query = searchQuery.toLowerCase();
          const runName = run?.run_name?.toLowerCase() || '';
          return runName.includes(query);
        })
      : groupFilteredRuns;
  }, [runHistory, searchQuery, currentGroupId]);

  const sortedRuns = useMemo(() => {
    // Make sure filteredRuns is an array
    if (!Array.isArray(filteredRuns)) return [];
    
    return [...filteredRuns].sort((a, b) => {
      const multiplier = sortOrder === 'asc' ? 1 : -1;
      
      if (sortField === 'status') {
        return multiplier * ((a?.status || '').localeCompare(b?.status || ''));
      } else if (sortField === 'duration') {
        // Calculate durations properly
        const aDuration = calculateSortDuration(a);
        const bDuration = calculateSortDuration(b);
        return multiplier * (aDuration - bDuration);
      } else {
        // Default sort by created_at
        const aDate = a?.created_at ? new Date(a.created_at).getTime() : 0;
        const bDate = b?.created_at ? new Date(b.created_at).getTime() : 0;
        return multiplier * (aDate - bDate);
      }
    });
  }, [filteredRuns, sortField, sortOrder]);

  const totalRuns = sortedRuns.length;
  const totalPages = Math.ceil(totalRuns / jobsPerPage);

  const getCurrentPageJobs = useCallback(() => {
    const startIndex = (page - 1) * jobsPerPage;
    return sortedRuns.slice(startIndex, startIndex + jobsPerPage);
  }, [page, sortedRuns]);

  // Track if there are running jobs using a ref to avoid dependency issues
  const hasRunningJobsRef = useRef(false);
  
  // Update the ref whenever runHistory changes
  useEffect(() => {
    hasRunningJobsRef.current = runHistory.some(
      run => run.status === 'running' || run.status === 'queued' || run.status === 'pending'
    );
  }, [runHistory]);
  
  // Removed redundant interval polling: store's startPolling handles refresh.
  // Keeping a local interval here led to duplicate TimerFire activity and long tasks.
  // If a component needs a one-off refresh, call fetchRuns() directly or dispatch events.

  // Debounced loading state management
  useEffect(() => {
    let timeoutId: NodeJS.Timeout;
    
    if (isLoading && !runHistory.length) {
      // Show skeleton after a brief delay to prevent flashing for quick loads
      timeoutId = setTimeout(() => {
        setShowSkeleton(true);
      }, 200);
    } else {
      setShowSkeleton(false);
    }
    
    return () => {
      if (timeoutId) {
        clearTimeout(timeoutId);
      }
    };
  }, [isLoading, runHistory.length]);

  // Clear orphan runs and fetch fresh data when group changes
  useEffect(() => {
    if (isScoped) return;
    if (!currentGroupId) {
      historyLogger.info('No group selected yet, skipping fetch');
      return;
    }

    historyLogger.info(`Group context initialized/changed: ${currentGroupId}`);

    // Clear any cached runs without group_id from the store
    const currentState = useRunStatusStore.getState();
    const cleanedHistory = currentState.runHistory.filter(run => {
      // Only keep runs that have a group_id matching the selected one
      if (!run.group_id) {
        historyLogger.debug(`Removing orphan run from cache: ${run.run_name}`);
        return false;
      }
      if (run.group_id !== currentGroupId) {
        historyLogger.debug(`Removing run from different group: ${run.run_name} (${run.group_id})`);
        return false;
      }
      return true;
    });

    // Update the store if we removed any orphan runs
    if (cleanedHistory.length !== currentState.runHistory.length) {
      historyLogger.info(`Cleaned ${currentState.runHistory.length - cleanedHistory.length} orphan/invalid runs from cache`);
      useRunStatusStore.setState({
        ...currentState,
        runHistory: cleanedHistory,
        activeRuns: Object.fromEntries(
          Object.entries(currentState.activeRuns)
            .filter(([_, run]) => run.group_id === currentGroupId)
        )
      });
    }

    // Fetch fresh data
    fetchRuns();
  }, [currentGroupId, fetchRuns, isScoped]);

  return {
    runs: sortedRuns,
    searchQuery,
    loading: isLoading,
    showSkeleton,
    error,
    page,
    totalPages,
    totalRuns,
    jobsPerPage,
    sortField,
    sortOrder,
    fetchRuns,
    handlePageChange,
    handleSearchChange,
    handleDeleteAllRuns,
    handleDeleteRun,
    getCurrentPageJobs,
    handleSort,
    refresh: fetchInitialRunHistory,
    setError
  };
}; 