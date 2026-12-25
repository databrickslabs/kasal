/** State and handlers for the dialogs the run history panel opens. */
import { useRef, useState } from 'react';
import { toast } from 'react-hot-toast';
import type { Run } from '../../../../api/execution/ExecutionHistoryService';
import { ScheduleService } from '../../../../api/execution/ScheduleService';
import { executionLogService } from '../../../../api/execution/ExecutionLogs';
import type { LogEntry } from '../../../../api/execution/ExecutionLogs';
import { browserTimeZone, refusalDetail } from '../../../workflow/scheduling/timeZone';
import { useTaskExecutionStore } from '../../../../store/taskExecutionStore';
import { DEFAULT_CRON_EXPRESSION, defaultScheduleName, toLogEntries } from './runHistoryUtils';

type FetchRuns = () => Promise<unknown>;

/** The trace timeline dialog for one run. */
export const useTraceDialog = (runs: Run[], fetchRuns: FetchRuns) => {
  const [selectedRunId, setSelectedRunId] = useState<string | null>(null);
  const [selectedRunForTrace, setSelectedRunForTrace] = useState<Run | null>(null);
  const [showTraceOpen, setShowTraceOpen] = useState<boolean>(false);

  const handleShowTrace = (runId: string) => {
    console.log(`[RunHistory] Showing trace for run ID: ${runId}`);
    setSelectedRunId(runId);
    // Find the run data
    const run = runs.find(r => r.id === runId);
    setSelectedRunForTrace(run || null);
    setShowTraceOpen(true);
  };

  const handleCloseTrace = () => {
    console.log('[RunHistory] Closing trace dialog');
    setShowTraceOpen(false);
    setSelectedRunId(null);
    setSelectedRunForTrace(null);
    fetchRuns().catch(err => console.error('Error refreshing after closing trace:', err));
  };

  return { selectedRunId, selectedRunForTrace, showTraceOpen, handleShowTrace, handleCloseTrace };
};

export type TraceDialogState = ReturnType<typeof useTraceDialog>;

/** The logs dialog for one job: historical logs over REST plus its task states. */
export const useLogsDialog = (fetchRuns: FetchRuns) => {
  const [showLogsDialog, setShowLogsDialog] = useState(false);
  const [selectedJobLogs, setSelectedJobLogs] = useState<LogEntry[]>([]);
  const [selectedJobId, setSelectedJobId] = useState<string | null>(null);
  const [isConnecting, setIsConnecting] = useState(false);
  const [connectionError, setConnectionError] = useState<string | null>(null);

  const handleShowLogs = async (jobId: string) => {
    try {
      // Dispatch event to track this job as viewed
      window.dispatchEvent(new CustomEvent('jobViewed', { detail: { jobId } }));

      setIsConnecting(true);
      setConnectionError(null);
      setSelectedJobId(jobId);
      setShowLogsDialog(true);

      // Fetch historical logs via REST
      const historicalLogs = await executionLogService.getHistoricalLogs(jobId);
      setSelectedJobLogs(toLogEntries(historicalLogs));

      // Load task states for this execution
      const { loadTaskStates } = useTaskExecutionStore.getState();
      await loadTaskStates(jobId);

      setIsConnecting(false);
    } catch (error) {
      console.error('Error fetching job logs:', error);
      setConnectionError('Failed to fetch logs');
      setIsConnecting(false);
    }
  };

  const handleCloseLogs = () => {
    if (selectedJobId) {
      setSelectedJobId(null);
    }
    // Clear task states when closing dialog
    const { clearTaskStates } = useTaskExecutionStore.getState();
    clearTaskStates();
    setShowLogsDialog(false);
    setSelectedJobLogs([]);
    fetchRuns().catch(err => console.error('Error refreshing after closing logs:', err));
  };

  return {
    showLogsDialog, selectedJobLogs, selectedJobId, isConnecting, connectionError,
    handleShowLogs, handleCloseLogs,
  };
};

export type LogsDialogState = ReturnType<typeof useLogsDialog>;

/** The schedule dialog: schedules a run (server-side) from the run itself. */
export const useScheduleDialog = () => {
  const [scheduleDialogOpen, setScheduleDialogOpen] = useState(false);
  const [selectedRunForSchedule, setSelectedRunForSchedule] = useState<Run | null>(null);
  const [scheduleName, setScheduleName] = useState('');
  const [cronExpression, setCronExpression] = useState(DEFAULT_CRON_EXPRESSION);
  const scheduleNameInputRef = useRef<HTMLInputElement>(null);

  const handleScheduleJob = async () => {
    if (!selectedRunForSchedule || !scheduleName || !cronExpression) {
      toast.error('Please fill in all required fields');
      return;
    }

    // The server builds the schedule from the run: a run of a saved crew or
    // flow schedules that crew or flow (with its real credentials), anything
    // else its stored copy — never the masked configuration this list shows.
    try {
      await ScheduleService.createScheduleFromExecution({
        name: scheduleName,
        cron_expression: cronExpression,
        execution_id: selectedRunForSchedule.id,
        is_active: true,
        timezone: browserTimeZone(),
      });
      setScheduleDialogOpen(false);
      setSelectedRunForSchedule(null);
      setScheduleName('');
      setCronExpression(DEFAULT_CRON_EXPRESSION);
      toast.success('Schedule created successfully');
    } catch (error) {
      console.error('Error scheduling job:', error);
      toast.error(refusalDetail(error, 'Failed to schedule job'), { duration: 10000 });
    }
  };

  const handleOpenScheduleDialog = (run: Run) => {
    // Reset state before opening
    setCronExpression(DEFAULT_CRON_EXPRESSION);
    setSelectedRunForSchedule(run);
    setScheduleName(defaultScheduleName(run));
    setScheduleDialogOpen(true);
    setTimeout(() => {
      if (scheduleNameInputRef.current) {
        scheduleNameInputRef.current.focus();
      }
    }, 150);
  };

  const closeScheduleDialog = () => {
    setScheduleDialogOpen(false);
    setScheduleName('');
    setCronExpression(DEFAULT_CRON_EXPRESSION);
    setSelectedRunForSchedule(null);
  };

  return {
    scheduleDialogOpen, scheduleName, setScheduleName, cronExpression, setCronExpression,
    scheduleNameInputRef, handleScheduleJob, handleOpenScheduleDialog, closeScheduleDialog,
  };
};

export type ScheduleDialogState = ReturnType<typeof useScheduleDialog>;

interface DeleteActions {
  handleDeleteAllRuns: () => Promise<unknown>;
  handleDeleteRun: (runId: string) => Promise<unknown>;
  t: (key: string) => string;
}

/** The "delete all runs" and "delete this run" confirmations. */
export const useDeleteDialogs = ({ handleDeleteAllRuns, handleDeleteRun, t }: DeleteActions) => {
  const [deleteDialogOpen, setDeleteDialogOpen] = useState(false);
  const [deleteLoading, setDeleteLoading] = useState(false);
  const [deleteRunDialogOpen, setDeleteRunDialogOpen] = useState(false);
  const [runToDelete, setRunToDelete] = useState<Run | null>(null);

  const handleDeleteAllRunsClick = async () => {
    try {
      setDeleteLoading(true);
      await handleDeleteAllRuns();
      setDeleteDialogOpen(false);
    } finally {
      setDeleteLoading(false);
    }
  };

  const handleDeleteRunConfirm = async () => {
    if (!runToDelete) return;
    try {
      setDeleteLoading(true);
      await handleDeleteRun(runToDelete.id);
      setDeleteRunDialogOpen(false);
      setRunToDelete(null);
    } catch (err) {
      console.error('Error deleting run:', err);
      toast.error(t('runHistory.deleteRunError'));
    } finally {
      setDeleteLoading(false);
    }
  };

  const openDeleteRunDialog = (run: Run) => {
    setRunToDelete(run);
    setDeleteRunDialogOpen(true);
  };

  return {
    deleteDialogOpen, setDeleteDialogOpen, deleteLoading, deleteRunDialogOpen, setDeleteRunDialogOpen,
    handleDeleteAllRunsClick, handleDeleteRunConfirm, openDeleteRunDialog,
  };
};

export type DeleteDialogsState = ReturnType<typeof useDeleteDialogs>;
