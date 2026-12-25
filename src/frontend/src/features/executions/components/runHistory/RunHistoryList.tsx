import React from 'react';
import { Box, Pagination, Typography } from '@mui/material';
import { History } from 'lucide-react';
import type { Run } from '../../../../api/execution/ExecutionHistoryService';
import RunActivityRow from '../RunActivityRow';
import RunActions from '../ExecutionActions';
import type { RunFilter } from './../runActivityOverviewUtils';
import { runCountLabel, sortSummary, type RunPage } from './runHistoryUtils';

/** What a run row's action menu can do. */
export interface RunRowHandlers {
  onViewResult: (run: Run) => void;
  onShowTrace: (runId: string) => void;
  onShowLogs: (jobId: string) => void;
  onSchedule: (run: Run) => void;
  onDelete: (run: Run) => void;
  onRefresh: () => void;
}

const EmptyRuns: React.FC<{ filtered: boolean }> = ({ filtered }) => (
  <Box sx={{ px: 2.5, py: 6, textAlign: 'center' }}>
    <Box sx={{ display: 'inline-flex', p: 2, borderRadius: 4, bgcolor: 'action.hover', mb: 2 }}><History size={28} strokeWidth={1.3} /></Box>
    <Typography sx={{ fontSize: 14, fontWeight: 500, mb: 1 }}>{filtered ? 'No matching runs' : 'Your work, all in one place'}</Typography>
    <Typography sx={{ fontSize: 13, color: 'text.secondary', lineHeight: 1.6 }}>{filtered ? 'Try another status or search for a different run name.' : 'Run your agents or flow to follow progress and return to the results here.'}</Typography>
  </Box>
);

interface RunRowsProps {
  runs: Run[];
  expandedRunId: string | null;
  onToggleExpanded: (runId: string) => void;
  showSubmitter: boolean;
  handlers: RunRowHandlers;
}

const RunRows: React.FC<RunRowsProps> = ({ runs, expandedRunId, onToggleExpanded, showSubmitter, handlers }) => (
  <Box component="ul" aria-label="Job runs" sx={{ listStyle: 'none', p: 0, m: 0 }}>
    {runs.map(run => <RunActivityRow key={run.id} run={run}
      expanded={expandedRunId === run.id} showSubmitter={showSubmitter}
      onToggle={() => onToggleExpanded(run.id)}
      onStatusChange={handlers.onRefresh}
      actions={<RunActions compact run={run} onShowDetails={() => onToggleExpanded(run.id)}
        onViewResult={handlers.onViewResult} onShowTrace={handlers.onShowTrace} onShowLogs={handlers.onShowLogs}
        onSchedule={handlers.onSchedule} onDelete={handlers.onDelete} onStatusChange={handlers.onRefresh} />} />)}
  </Box>
);

export interface RunHistoryListProps extends Omit<RunRowsProps, 'runs'> {
  page: RunPage;
  searchQuery: string;
  statusFilter: RunFilter;
  sortField: string;
  sortOrder: string;
  onPageChange: (page: number) => void;
}

/** Count and sort line, the run rows (or an empty state), and the page switcher. */
const RunHistoryList: React.FC<RunHistoryListProps> = ({
  page, searchQuery, statusFilter, sortField, sortOrder, onPageChange, ...rows
}) => (
  <>
    <Box sx={{ px: { xs: 2, sm: 3 }, pb: 1, display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
      <Typography sx={{ fontSize: 11, fontWeight: 500, color: 'text.secondary' }}>{runCountLabel(page.filteredRuns.length, searchQuery)}</Typography>
      <Typography sx={{ fontSize: 11, color: 'text.secondary' }}>{sortSummary(sortField, sortOrder)}</Typography>
    </Box>
    <Box sx={{ flex: '1 1 auto', minHeight: 0, overflowY: 'auto', px: { xs: 1, sm: 2 }, pb: 2 }}>
      {page.displayedRuns.length === 0
        ? <EmptyRuns filtered={Boolean(searchQuery) || statusFilter !== 'all'} />
        : <RunRows runs={page.displayedRuns} {...rows} />}
    </Box>
    {page.totalLocalPages > 1 && <Box sx={{ display: 'flex', justifyContent: 'center', px: 1, py: 1, flexShrink: 0 }}>
      <Pagination count={page.totalLocalPages} page={page.visiblePage} onChange={(_, value) => onPageChange(value)} color="standard" size="small" />
    </Box>}
  </>
);

export default RunHistoryList;
