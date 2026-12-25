import React from 'react';
import type { Run } from '../../../../api/execution/ExecutionHistoryService';
import type { ResultValue } from '../../../../types/execution/result';
import {
  LazyShowResult, LazyShowTraceTimeline, LazyShowLogs, LazyRecipeEffectivenessDialog, MountWhenOpened, LazyDialogBoundary,
} from '../lazyRunDialogs';
import RunDialogs from '../RunDialogs';
import type {
  DeleteDialogsState, LogsDialogState, ScheduleDialogState, TraceDialogState,
} from './useRunHistoryDialogs';

const TraceDialog: React.FC<{ trace: TraceDialogState; onViewResult: (run: Run) => void; onShowLogs: (jobId: string) => void }> = ({
  trace, onViewResult, onShowLogs,
}) => {
  if (!trace.selectedRunId) return null;
  return (
    <LazyDialogBoundary open={trace.showTraceOpen} onClose={trace.handleCloseTrace}>
      <LazyShowTraceTimeline
        open={trace.showTraceOpen}
        onClose={trace.handleCloseTrace}
        runId={trace.selectedRunId}
        run={trace.selectedRunForTrace || undefined}
        onViewResult={onViewResult}
        onShowLogs={onShowLogs}
      />
    </LazyDialogBoundary>
  );
};

const LogsDialog: React.FC<{ logs: LogsDialogState }> = ({ logs }) => {
  if (!(logs.showLogsDialog && logs.selectedJobId)) return null;
  return (
    <LazyDialogBoundary open={logs.showLogsDialog} onClose={logs.handleCloseLogs}>
      <LazyShowLogs
        open={logs.showLogsDialog}
        onClose={logs.handleCloseLogs}
        logs={logs.selectedJobLogs}
        jobId={logs.selectedJobId}
        isConnecting={logs.isConnecting}
        connectionError={logs.connectionError}
      />
    </LazyDialogBoundary>
  );
};

const ConfirmAndScheduleDialogs: React.FC<{ deletion: DeleteDialogsState; schedule: ScheduleDialogState }> = ({
  deletion, schedule,
}) => (
  <RunDialogs
    deleteDialogOpen={deletion.deleteDialogOpen}
    deleteLoading={deletion.deleteLoading}
    scheduleDialogOpen={schedule.scheduleDialogOpen}
    scheduleName={schedule.scheduleName}
    cronExpression={schedule.cronExpression}
    scheduleNameInputRef={schedule.scheduleNameInputRef}
    deleteRunDialogOpen={deletion.deleteRunDialogOpen}
    onCloseDeleteDialog={() => deletion.setDeleteDialogOpen(false)}
    onCloseScheduleDialog={schedule.closeScheduleDialog}
    onCloseDeleteRunDialog={() => deletion.setDeleteRunDialogOpen(false)}
    onDeleteAllRuns={deletion.handleDeleteAllRunsClick}
    onDeleteRun={deletion.handleDeleteRunConfirm}
    onScheduleJob={schedule.handleScheduleJob}
    onScheduleNameChange={(e) => schedule.setScheduleName(e.target.value)}
    onCronExpressionChange={(e) => schedule.setCronExpression(e.target.value)}
  />
);

export interface RunResultDialogState {
  isOpen: boolean;
  selectedRun: Run | null | undefined;
  closeRunResult: () => void;
  result: Record<string, ResultValue>;
}

export interface RunHistoryDialogsProps {
  trace: TraceDialogState;
  logs: LogsDialogState;
  schedule: ScheduleDialogState;
  deletion: DeleteDialogsState;
  runResult: RunResultDialogState;
  onViewResult: (run: Run) => void;
  recipesDialogOpen: boolean;
  onCloseRecipes: () => void;
}

/** Every dialog the run history panel opens: trace, logs, confirmations, schedule, result, recipes. */
const RunHistoryDialogs: React.FC<RunHistoryDialogsProps> = ({
  trace, logs, schedule, deletion, runResult, onViewResult, recipesDialogOpen, onCloseRecipes,
}) => {
  const resultOpen = runResult.isOpen && !!runResult.selectedRun;
  return (
    <>
      <TraceDialog trace={trace} onViewResult={onViewResult} onShowLogs={logs.handleShowLogs} />

      <LogsDialog logs={logs} />

      <ConfirmAndScheduleDialogs deletion={deletion} schedule={schedule} />

      <MountWhenOpened open={resultOpen} onClose={runResult.closeRunResult}>
        <LazyShowResult
          open={resultOpen}
          onClose={runResult.closeRunResult}
          result={runResult.result}
          run={runResult.selectedRun || undefined}
        />
      </MountWhenOpened>

      <MountWhenOpened open={recipesDialogOpen} onClose={onCloseRecipes}>
        <LazyRecipeEffectivenessDialog
          open={recipesDialogOpen}
          onClose={onCloseRecipes}
        />
      </MountWhenOpened>
    </>
  );
};

export default RunHistoryDialogs;
