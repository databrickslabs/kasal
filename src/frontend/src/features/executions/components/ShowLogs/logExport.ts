import type { LogEntry } from '../../../../api/execution/ExecutionLogs';
import { stripAnsiEscapes } from './ansiEscapes';

// Download the displayed logs as a plain-text file named after the job and time
export const downloadLogsAsText = (processedLogs: LogEntry[], jobId: string): void => {
  // Convert logs to plain text format
  const logText = processedLogs.map(log => {
    const timestamp = log.timestamp ? new Date(log.timestamp).toISOString() : '';
    const content = stripAnsiEscapes(log.output || log.content || '');
    const logType = log.logType || 'INFO';
    return `[${timestamp}] [${logType}] ${content}`;
  }).join('\n');

  // Create blob and download link
  const blob = new Blob([logText], { type: 'text/plain;charset=utf-8' });
  const url = URL.createObjectURL(blob);
  const link = document.createElement('a');
  link.href = url;

  // Generate filename with job ID and timestamp
  const now = new Date();
  const dateStr = now.toISOString().replace(/[:.]/g, '-').slice(0, 19);
  link.download = `execution-logs-${jobId}-${dateStr}.txt`;

  // Trigger download
  document.body.appendChild(link);
  link.click();
  document.body.removeChild(link);
  URL.revokeObjectURL(url);
};
