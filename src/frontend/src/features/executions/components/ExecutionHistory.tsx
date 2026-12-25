import React, { useState, forwardRef } from 'react';
import { Card, CardContent, Alert, Button } from '@mui/material';
import { useThemeStore } from '../../../store/theme';
import type { RunFilter } from './runActivityOverviewUtils';
import ExecutionHistorySkeleton from './ExecutionHistorySkeleton';
import { ResultValue } from '../../../types/execution/result';
import { useTranslation } from 'react-i18next';
import { useRunResult } from '../../../hooks/global/useExecutionResult';
import { useRunHistory } from '../../../hooks/global/useExecutionHistory';
import { usePermissions } from '../../../hooks/usePermissions';
import { usePermissionStore } from '../../../store/permissions';
import { useGroupStore } from '../../../store/groups';
import { isPersonalWorkspaceId, usePersonalGroupId } from '../../../store/user';
import RunHistoryHeader from './runHistory/RunHistoryHeader';
import RunHistoryList from './runHistory/RunHistoryList';
import RunHistoryDialogs from './runHistory/RunHistoryDialogs';
import { paginateRuns } from './runHistory/runHistoryUtils';
import { useRunHistorySync } from './runHistory/useRunHistorySync';
import {
  useDeleteDialogs, useLogsDialog, useScheduleDialog, useTraceDialog,
} from './runHistory/useRunHistoryDialogs';

export interface RunHistoryRef {
  refreshRuns: () => Promise<void>;
}

interface RunHistoryProps {
  jobIds?: string[];
  title?: string;
  embedded?: boolean;
  onClose?: () => void;
  executionHistoryHeight?: number;
  onExecutionCountChange?: (count: number) => void;
}

/**
 * Wiping the whole history (runs, traces, logs, recipes) is an admin action,
 * and every user may clear their own personal workspace.
 */
const useCanDeleteAllRuns = (): boolean => {
  const { userRole } = usePermissions();
  const isSystemAdmin = usePermissionStore(state => state.isSystemAdmin);
  const currentGroupId = useGroupStore(state => state.currentGroupId);
  const personalGroupId = usePersonalGroupId();
  return userRole === 'admin' || isSystemAdmin
    || isPersonalWorkspaceId(currentGroupId, personalGroupId);
};

const cardSx = {
  boxShadow: 'none', height: '100%', borderRadius: 0, backgroundImage: 'none',
  bgcolor: 'transparent', color: 'text.primary',
};
const cardContentSx = { p: 0, height: '100%', '&:last-child': { pb: 0 }, display: 'flex', flexDirection: 'column' };

const RunHistory = forwardRef<RunHistoryRef, RunHistoryProps>(({ onClose, onExecutionCountChange, jobIds, title = 'Activity', embedded = false }, ref) => {
  const { t } = useTranslation();
  const { showRunResult, selectedRun, isOpen, closeRunResult } = useRunResult();
  const canDeleteAllRuns = useCanDeleteAllRuns();
  const dark = useThemeStore(state => state.isDarkMode);
  const [expandedRunId, setExpandedRunId] = useState<string | null>(null);
  const history = useRunHistory(jobIds);
  const { runs, searchQuery, sortField, sortOrder, fetchRuns } = history;
  const trace = useTraceDialog(runs, fetchRuns);
  const logs = useLogsDialog(fetchRuns);
  const schedule = useScheduleDialog();
  const deletion = useDeleteDialogs({ handleDeleteAllRuns: history.handleDeleteAllRuns, handleDeleteRun: history.handleDeleteRun, t });
  const [recipesDialogOpen, setRecipesDialogOpen] = useState(false);
  const [localPage, setLocalPage] = useState(1);
  const [statusFilter, setStatusFilter] = useState<RunFilter>('all');
  const page = paginateRuns(runs, statusFilter, localPage);

  // Memoize the result for ShowResult to prevent unnecessary re-renders
  const memoizedResult = React.useMemo(() => {
    return (selectedRun?.result as Record<string, ResultValue>) || {};
  }, [selectedRun?.result]);

  useRunHistorySync({
    runs, searchQuery, fetchRuns, showTraceOpen: trace.showTraceOpen, showLogsDialog: logs.showLogsDialog,
    onExecutionCountChange, setLocalPage,
  });

  // Expose refreshRuns method to parent components via ref
  React.useImperativeHandle(ref, () => ({
    refreshRuns: async () => {
      await fetchRuns();
    }
  }));

  if (history.showSkeleton) {
    return <ExecutionHistorySkeleton />;
  }

  const toggleExpanded = (runId: string) => setExpandedRunId(expandedRunId === runId ? null : runId);
  const refresh = () => { void fetchRuns(); };

  return (
    <Card component="section" aria-label={title} sx={cardSx}>
      <CardContent sx={cardContentSx}>
        {history.error && <Alert severity="warning">{history.error}<Button color="inherit" onClick={refresh}>Retry</Button></Alert>}
        <RunHistoryHeader
          title={title} onClose={onClose} embedded={embedded} scoped={Boolean(jobIds)} runs={runs}
          statusFilter={statusFilter} onStatusFilterChange={value => { setStatusFilter(value); setLocalPage(1); }}
          dark={dark} searchQuery={searchQuery} onSearchChange={history.handleSearchChange}
          options={{
            sortField, sortOrder, onSort: history.handleSort, onOpenRecipes: () => setRecipesDialogOpen(true),
            offerDeleteAll: jobIds === undefined && canDeleteAllRuns, hasRuns: Boolean(runs.length),
            deleteAllLabel: t('runHistory.deleteAllRuns'), onDeleteAll: () => deletion.setDeleteDialogOpen(true),
          }}
        />
        <RunHistoryList
          page={page} searchQuery={searchQuery} statusFilter={statusFilter} sortField={sortField} sortOrder={sortOrder}
          onPageChange={setLocalPage} expandedRunId={expandedRunId} onToggleExpanded={toggleExpanded}
          showSubmitter={jobIds === undefined}
          handlers={{
            onViewResult: showRunResult, onShowTrace: trace.handleShowTrace, onShowLogs: logs.handleShowLogs,
            onSchedule: schedule.handleOpenScheduleDialog, onDelete: deletion.openDeleteRunDialog, onRefresh: refresh,
          }}
        />
        <RunHistoryDialogs
          trace={trace} logs={logs} schedule={schedule} deletion={deletion}
          runResult={{ isOpen, selectedRun, closeRunResult, result: memoizedResult }}
          onViewResult={showRunResult}
          recipesDialogOpen={recipesDialogOpen} onCloseRecipes={() => setRecipesDialogOpen(false)}
        />
      </CardContent>
    </Card>
  );
});

RunHistory.displayName = 'History';

export default RunHistory;
