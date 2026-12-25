/**
 * The execution logs dialog: which job it shows, and loading that job's logs.
 */
import { useCallback, useEffect, useState } from 'react';
import { executionLogService } from '../../../../api/execution/ExecutionLogs';
import type { LogEntry, LogMessage } from '../../../../api/execution/ExecutionLogs';

// A historical log as the dialog lists it: without its job ids, and with its
// content as the output when it has none.
const toLogEntry = (log: LogMessage): LogEntry => {
  const rest: LogMessage = { ...log };
  delete rest.job_id;
  delete rest.execution_id;
  return {
    ...rest,
    output: rest.output || rest.content,
    id: rest.id || Date.now()
  };
};

const showNoExecutionError = () => {
  // Dispatch event for chat panel to show error
  const errorEvent = new CustomEvent('executionError', {
    detail: {
      message: 'No execution found. Please run a crew first or select an execution from the history.',
      type: 'logs'
    }
  });
  window.dispatchEvent(errorEvent);
};

export const useExecutionLogs = () => {
  const [showExecutionLogsDialog, setShowExecutionLogsDialog] = useState(false);
  const [selectedJobLogs, setSelectedJobLogs] = useState<LogEntry[]>([]);
  const [selectedExecutionJobId, setSelectedExecutionJobId] = useState<string | null>(null);
  const [isConnectingLogs, setIsConnectingLogs] = useState(false);
  const [connectionError, setConnectionError] = useState<string | null>(null);
  const [lastViewedJobId, setLastViewedJobId] = useState<string | null>(null);

  // Listen for job view events from execution history
  useEffect(() => {
    const handleJobViewed = (event: CustomEvent) => {
      const { jobId } = event.detail;
      setLastViewedJobId(jobId);
    };

    window.addEventListener('jobViewed', handleJobViewed as EventListener);

    return () => {
      window.removeEventListener('jobViewed', handleJobViewed as EventListener);
    };
  }, []);

  // Handle showing execution logs
  const handleShowExecutionLogs = useCallback(async (jobId?: string) => {
    try {
      // If no jobId provided, try to get the last viewed job
      const jobToShow = jobId || lastViewedJobId;
      if (!jobToShow) {
        showNoExecutionError();
        return;
      }

      setIsConnectingLogs(true);
      setConnectionError(null);
      setSelectedExecutionJobId(jobToShow);
      setShowExecutionLogsDialog(true);
      setLastViewedJobId(jobToShow); // Track this as the last viewed job

      // Fetch historical logs via REST
      const historicalLogs = await executionLogService.getHistoricalLogs(jobToShow);
      setSelectedJobLogs(historicalLogs.map(toLogEntry));

      setIsConnectingLogs(false);
    } catch {
      setConnectionError('Failed to load execution logs');
      setIsConnectingLogs(false);
    }
  }, [lastViewedJobId]);

  const logsDialog = {
    open: showExecutionLogsDialog,
    onClose: () => {
      setShowExecutionLogsDialog(false);
    },
    logs: selectedJobLogs,
    jobId: selectedExecutionJobId || '',
    isConnecting: isConnectingLogs,
    connectionError,
  };

  return { logsDialog, handleShowExecutionLogs };
};

export type ExecutionLogsDialog = ReturnType<typeof useExecutionLogs>['logsDialog'];
