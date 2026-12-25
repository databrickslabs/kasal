import type { LogEntry, LogMessage } from '../../../../api/execution/ExecutionLogs';
import { processLogs } from './logCleaning';
import { consolidateLogs } from './logConsolidation';

// Oldest first
export const sortByTimestamp = (logs: LogEntry[]): LogEntry[] =>
  [...logs].sort((a, b) => new Date(a.timestamp).getTime() - new Date(b.timestamp).getTime());

// Remove logs that are empty, only whitespace, or just newlines
export const filterEmptyLogs = (logs: LogEntry[]): LogEntry[] =>
  logs.filter(log => {
    const logContent = log.output || log.content;
    if (!logContent) return false;
    const trimmedOutput = logContent.trim();
    return trimmedOutput.length > 0;
  });

// Drop the job identifiers a fetched page carries; the display list does not use them
const withoutJobIds = (log: LogMessage): LogMessage => {
  const rest: LogMessage = { ...log };
  delete rest.job_id;
  delete rest.execution_id;
  return rest;
};

// Convert a page of fetched logs into display entries (oldest first, non-empty)
export const toDisplayLogs = (fetched: LogMessage[]): LogEntry[] =>
  filterEmptyLogs(
    fetched
      .map(withoutJobIds)
      .map(rest => ({
        ...rest,
        output: rest.output || rest.content
      }))
      .sort((a, b) => new Date(a.timestamp).getTime() - new Date(b.timestamp).getTime())
  );

// Clean and consolidate logs into the list that is rendered
export const buildDisplayLogs = (logs: LogEntry[]): LogEntry[] =>
  consolidateLogs(processLogs(logs));
