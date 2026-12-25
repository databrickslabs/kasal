import type { LogEntry } from '../../../../api/execution/ExecutionLogs';

// Timestamp-only lines (e.g. "10:00:00 AM") often appear between real content
const TIMESTAMP_ONLY_PATTERN = /^\d{2}:\d{2}:\d{2}\s+[AP]M$/;

const isHttpRequestLog = (log: LogEntry): boolean =>
  log.logType === 'API' && (log.content || '').includes('HTTP Request:');

// Collect the run of consecutive HTTP request logs starting at `start`.
// Timestamp-only logs inside the run are skipped.
const collectHttpRequestRun = (logs: LogEntry[], start: number): { content: string, nextIndex: number } => {
  let content = logs[start].content || '';
  let nextIndex = start + 1;

  while (nextIndex < logs.length) {
    const nextLog = logs[nextIndex];
    const nextContent = nextLog.content || '';

    if (TIMESTAMP_ONLY_PATTERN.test(nextContent)) {
      nextIndex++;
      continue;
    }

    // Stop at the first entry that is not a similar API log
    if (!isHttpRequestLog(nextLog)) break;

    content += '\n' + nextContent;
    nextIndex++;
  }

  return { content, nextIndex };
};

// Consolidate similar consecutive API logs
export const consolidateLogs = (logs: LogEntry[]): LogEntry[] => {
  if (logs.length <= 1) return logs;

  const consolidated: LogEntry[] = [];
  let index = 0;

  while (index < logs.length) {
    const currentLog = logs[index];

    // Skip timestamp-only logs
    if (TIMESTAMP_ONLY_PATTERN.test(currentLog.content || '')) {
      index++;
      continue;
    }

    // Non-HTTP logs are kept as they are
    if (!isHttpRequestLog(currentLog)) {
      consolidated.push(currentLog);
      index++;
      continue;
    }

    // Merge this HTTP request with the similar ones that follow it
    const { content, nextIndex } = collectHttpRequestRun(logs, index);
    consolidated.push({
      ...currentLog,
      content,
      output: content
    });
    index = nextIndex;
  }

  return consolidated;
};

// Determine if a type badge should be shown for this log entry
export const shouldShowTypeBadge = (logType: string, prevLogType: string | null): boolean => {
  // Don't show badge for regular INFO logs
  if (logType === 'INFO') return false;

  // Show badge if this is the first log or if the log type has changed
  return prevLogType === null || logType !== prevLogType;
};
