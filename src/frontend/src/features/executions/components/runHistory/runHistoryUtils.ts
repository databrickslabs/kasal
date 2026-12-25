import { omitKeys } from '../../../../utils/omitKeys';
/** Pure helpers behind the run history (Activity) panel. */
import type { Run } from '../../../../api/execution/ExecutionHistoryService';
import type { LogMessage, LogEntry } from '../../../../api/execution/ExecutionLogs';
import { RunFilter } from './../runActivityOverviewUtils';
import { matchesRunFilter } from '../runActivityOverviewUtils';

export const RUNS_PER_PAGE = 20;
export const DEFAULT_CRON_EXPRESSION = '0 0 * * *';

export interface RunPage {
  filteredRuns: Run[];
  totalLocalPages: number;
  visiblePage: number;
  displayedRuns: Run[];
}

/** The runs that pass the status filter, and the slice of them on the current page. */
export const paginateRuns = (runs: Run[], statusFilter: RunFilter, localPage: number): RunPage => {
  const filteredRuns = runs.filter(run => matchesRunFilter(run, statusFilter));
  const totalLocalPages = Math.ceil(filteredRuns.length / RUNS_PER_PAGE);
  const visiblePage = Math.min(localPage, Math.max(1, totalLocalPages));
  const startIndex = (visiblePage - 1) * RUNS_PER_PAGE;
  const endIndex = startIndex + RUNS_PER_PAGE;
  return { filteredRuns, totalLocalPages, visiblePage, displayedRuns: filteredRuns.slice(startIndex, endIndex) };
};

/** A new schedule's default name: the run name without surrounding quotes, plus " Schedule". */
export const defaultScheduleName = (run: Run): string => `${
  run.run_name?.startsWith('"') && run.run_name?.endsWith('"')
    ? run.run_name.slice(1, -1)
    : run.run_name
} Schedule`;

/** Historical log messages as the log dialog's entries. */
export const toLogEntries = (historicalLogs: LogMessage[]): LogEntry[] =>
  historicalLogs.map((log: LogMessage) => {
    const rest = omitKeys(log, ['job_id', 'execution_id']);
    return {
      ...rest,
      output: rest.output || rest.content,
      id: rest.id || Date.now()
    };
  });

/** The arrow shown next to a sort menu item: only for the active field. */
export const sortArrow = (sortField: string, field: string, sortOrder: string): string => {
  if (sortField !== field) return '';
  return sortOrder === 'desc' ? '↓' : '↑';
};

/** The current sort, in words. */
export const sortSummary = (sortField: string, sortOrder: string): string => {
  if (sortField === 'status') return 'By status';
  return sortOrder === 'desc' ? 'Newest first' : 'Oldest first';
};

/** "3 runs loaded" / "1 run matching your search". */
export const runCountLabel = (count: number, searchQuery: string): string =>
  `${count} ${count === 1 ? 'run' : 'runs'}${searchQuery ? ' matching your search' : ' loaded'}`;
