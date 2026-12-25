/**
 * Which canvas is running which job, and the canvas run indicators: set when
 * a run starts, settled when it completes or fails (by event, or from the run
 * history when an event is missed), and restored after a page load.
 */
import React, { useCallback, useEffect, useRef, useState } from 'react';
import { useShallow } from 'zustand/react/shallow';
import { useBuilderCanvasStore } from '../../../sessions/builderCanvasStore';
import { useRunStatusStore } from '../../../../store/runStatus';
import { useTaskExecutionStore } from '../../../../store/taskExecutionStore';
import { useFlowExecutionStore } from '../../../../store/flowExecutionStore';
import { finishedStatus, isFlowRun, runToRestore, type FinishedStatus, type RunSummary } from '../workflowDesignerModel';
import type { ActiveCanvasState } from './useCanvasState';

type SetId = React.Dispatch<React.SetStateAction<string | null>>;
type CanvasStatus = FinishedStatus | 'running';

// Get tabs directly from store to avoid dependency issues
const settleAllRunningCanvases = (status: FinishedStatus) => {
  const canvasState = useBuilderCanvasStore.getState();
  canvasState.canvases.forEach(tab => {
    if (tab.executionStatus === 'running') {
      canvasState.updateCanvasExecutionStatus(tab.id, status);
    }
  });
};

/** Debug helper on window: `clearStuckTabs()` marks every running canvas completed. */
const useClearStuckTabsHelper = () => {
  useEffect(() => {
    if (typeof window !== 'undefined') {
      (window as Window & { clearStuckTabs?: () => void }).clearStuckTabs = () => settleAllRunningCanvases('completed');
    }

    return () => {
      if (typeof window !== 'undefined') {
        delete (window as Window & { clearStuckTabs?: () => void }).clearStuckTabs;
      }
    };
  }, []); // Empty dependency array - only run once
};

const restoreRunIndicators = async (setRunningTabId: SetId, setExecutingJobId: SetId) => {
  // Get fresh data from stores
  const { canvases: currentTabs } = useBuilderCanvasStore.getState();
  const { fetchInitialRunHistory: fetchHistory } = useRunStatusStore.getState();
  const { loadTaskStates: loadStates } = useTaskExecutionStore.getState();
  const { loadCrewStates } = useFlowExecutionStore.getState();

  // First check the tabs for any running status
  const runningTab = currentTabs.find(tab => tab.executionStatus === 'running');
  if (runningTab) {
    setRunningTabId(runningTab.id);
  }

  // Fetch the latest run history to ensure we have the most recent data
  await fetchHistory();
  const restore = runToRestore(useRunStatusStore.getState().runHistory as RunSummary[]);
  if (!restore) return;

  if (restore.running) {
    setExecutingJobId(restore.run.job_id);
  }
  // Load task states (SSE handles real-time updates after this), and crew states for a flow
  loadStates(restore.run.job_id);
  if (isFlowRun(restore.run)) {
    loadCrewStates(restore.run.job_id);
  }
};

/** Check for jobs on mount and restore visual indicator states. */
const useRestoreRunIndicators = (setRunningTabId: SetId, setExecutingJobId: SetId) => {
  useEffect(() => {
    // Run the check after a short delay to ensure stores are initialized
    const timer = setTimeout(() => restoreRunIndicators(setRunningTabId, setExecutingJobId), 100);

    return () => {
      clearTimeout(timer);
    };
  }, [setRunningTabId, setExecutingJobId]); // Run only once on mount
};

interface JobListenerArgs {
  runningTabId: string | null;
  setRunningTabId: SetId;
  setExecutingJobId: SetId;
  getActiveCanvas: ActiveCanvasState['getActiveCanvas'];
  clearSafetyTimeout: () => void;
  clearTaskStates: () => void;
}

/** Job completion events clear the running tab and update its status. */
const useJobFinishedListeners = ({
  runningTabId, setRunningTabId, setExecutingJobId, getActiveCanvas, clearSafetyTimeout, clearTaskStates,
}: JobListenerArgs) => {
  useEffect(() => {
    // DON'T clear task states when a run finishes - keep them visible until next run starts
    // Task states will be cleared when a new job is created (in handleJobCreated)
    const settle = (status: FinishedStatus) => {
      // Get the active tab to ensure we clear the right one
      const activeTab = getActiveCanvas();
      if (runningTabId) {
        useBuilderCanvasStore.getState().updateCanvasExecutionStatus(runningTabId, status);
        setRunningTabId(null);
      } else if (activeTab?.executionStatus === 'running') {
        // Fallback: if no runningTabId but active tab is running, clear it
        useBuilderCanvasStore.getState().updateCanvasExecutionStatus(activeTab.id, status);
      } else {
        // Extra fallback: check all tabs for running status
        settleAllRunningCanvases(status);
      }
      clearSafetyTimeout();
      setExecutingJobId(null);
    };
    const handleJobCompleted = () => settle('completed');
    const handleJobFailed = () => settle('failed');

    window.addEventListener('jobCompleted', handleJobCompleted as EventListener);
    window.addEventListener('jobFailed', handleJobFailed as EventListener);
    return () => {
      window.removeEventListener('jobCompleted', handleJobCompleted as EventListener);
      window.removeEventListener('jobFailed', handleJobFailed as EventListener);
    };
  }, [runningTabId, getActiveCanvas, clearTaskStates, setRunningTabId, setExecutingJobId, clearSafetyTimeout]);
};

interface RunHistoryFallbackArgs {
  executingJobId: string | null;
  runningTabId: string | null;
  setRunningTabId: SetId;
  setExecutingJobId: SetId;
  updateCanvasExecutionStatus: (canvasId: string, status: CanvasStatus) => void;
}

/** Fallback: monitor job status directly from runHistory. */
const useRunHistoryFallback = ({
  executingJobId, runningTabId, setRunningTabId, setExecutingJobId, updateCanvasExecutionStatus,
}: RunHistoryFallbackArgs) => {
  // Use run status store for job monitoring (SSE-based, no polling needed)
  const runHistory = useRunStatusStore(state => state.runHistory);
  useEffect(() => {
    if (!executingJobId || runHistory.length === 0) return;
    const job = runHistory.find(run => run.job_id === executingJobId);
    const status = job ? finishedStatus(job.status) : null;
    if (!status) return;

    // Clear the running tab if it's still set
    if (runningTabId) {
      updateCanvasExecutionStatus(runningTabId, status);
      setRunningTabId(null);
    }
    // Also check all tabs for stuck running status
    settleAllRunningCanvases(status);
    // Clear the executing job ID. Skip dispatching the missed event - let the
    // runStatus store handle it to avoid duplicates.
    setExecutingJobId(null);
  }, [executingJobId, runHistory, runningTabId, updateCanvasExecutionStatus, setRunningTabId, setExecutingJobId]);
};

interface JobCreatedArgs {
  executingJobId: string | null;
  setExecutingJobId: SetId;
  loadTaskStates: (jobId: string) => void;
  clearTaskStates: () => void;
}

/** Job created events track the executing job. */
const useJobCreatedListener = ({ executingJobId, setExecutingJobId, loadTaskStates, clearTaskStates }: JobCreatedArgs) => {
  useEffect(() => {
    const handleJobCreated = (event: CustomEvent) => {
      const { jobId } = event.detail;

      // Only clear task states if this is a different job
      if (executingJobId !== jobId) {
        clearTaskStates();
      }

      setExecutingJobId(jobId);

      // Load task states once - SSE handles real-time updates after this
      loadTaskStates(jobId);
    };

    window.addEventListener('jobCreated', handleJobCreated as EventListener);
    return () => {
      window.removeEventListener('jobCreated', handleJobCreated as EventListener);
    };
  }, [loadTaskStates, clearTaskStates, executingJobId, setExecutingJobId]);
};

interface ForceClearArgs {
  runningTabId: string | null;
  setRunningTabId: SetId;
  setExecutingJobId: SetId;
  clearSafetyTimeout: () => void;
}

/** `forceClearExecution` events clear a stuck execution state. */
const useForceClearExecution = ({ runningTabId, setRunningTabId, setExecutingJobId, clearSafetyTimeout }: ForceClearArgs) => {
  useEffect(() => {
    const handleForceClearExecution = () => {
      // Clear any running tabs
      settleAllRunningCanvases('completed');

      if (runningTabId) {
        setRunningTabId(null);
      }
      setExecutingJobId(null);

      // Also clear safety timeout
      clearSafetyTimeout();
    };

    window.addEventListener('forceClearExecution', handleForceClearExecution);
    return () => {
      window.removeEventListener('forceClearExecution', handleForceClearExecution);
    };
  }, [runningTabId, setRunningTabId, setExecutingJobId, clearSafetyTimeout]);
};

export const useExecutionTracking = ({ getActiveCanvas, updateCanvasExecutionStatus }: ActiveCanvasState) => {
  const [runningTabId, setRunningTabId] = useState<string | null>(null);
  // Track the currently executing job ID
  const [executingJobId, setExecutingJobId] = useState<string | null>(null);
  const runningTabTimeoutRef = useRef<NodeJS.Timeout | null>(null);
  const { loadTaskStates, clearTaskStates } = useTaskExecutionStore(useShallow(state => ({ loadTaskStates: state.loadTaskStates, clearTaskStates: state.clearTaskStates })));

  // Clear the safety timeout
  const clearSafetyTimeout = useCallback(() => {
    if (runningTabTimeoutRef.current) {
      clearTimeout(runningTabTimeoutRef.current);
      runningTabTimeoutRef.current = null;
    }
  }, []);

  useClearStuckTabsHelper();
  useJobCreatedListener({ executingJobId, setExecutingJobId, loadTaskStates, clearTaskStates });
  useJobFinishedListeners({ runningTabId, setRunningTabId, setExecutingJobId, getActiveCanvas, clearSafetyTimeout, clearTaskStates });
  useRunHistoryFallback({ executingJobId, runningTabId, setRunningTabId, setExecutingJobId, updateCanvasExecutionStatus });
  useForceClearExecution({ runningTabId, setRunningTabId, setExecutingJobId, clearSafetyTimeout });
  useRestoreRunIndicators(setRunningTabId, setExecutingJobId);

  // Set current tab as running when executing from chat
  const markActiveCanvasRunning = () => {
    const activeTab = getActiveCanvas();
    if (!activeTab) return;
    setRunningTabId(activeTab.id);
    updateCanvasExecutionStatus(activeTab.id, 'running');

    // Clear any existing timeout
    if (runningTabTimeoutRef.current) {
      clearTimeout(runningTabTimeoutRef.current);
    }

    // Set a safety timeout to clear running state after 5 minutes
    const tabIdToTimeout = activeTab.id; // Capture the tab ID
    runningTabTimeoutRef.current = setTimeout(() => {
      setRunningTabId((currentRunningTabId) => (currentRunningTabId === tabIdToTimeout ? null : currentRunningTabId));
      updateCanvasExecutionStatus(tabIdToTimeout, 'completed');
    }, 5 * 60 * 1000); // 5 minutes
  };

  return { markActiveCanvasRunning };
};
