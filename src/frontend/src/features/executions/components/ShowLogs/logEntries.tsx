import React from 'react';
import { Box, Chip } from '@mui/material';
import type { LogEntry } from '../../../../api/execution/ExecutionLogs';
import { getLogTypeColor } from './logCleaning';
import { shouldShowTypeBadge } from './logConsolidation';
import { formatLogContent } from './formatLogContent';

// Text colour for the entry body, by log type
const logTextColor = (logType: string): string => {
  switch (logType) {
    case 'INFO': return '#e0e0e0';
    case 'ERROR': return '#ff8a80';
    case 'DAX-GEN': return '#ce93d8'; // Light purple for DAX Generation
    case 'STDOUT': return '#b9f6ca';
    case 'API': return '#c5cae9';
    case 'EVENT': return '#e1bee7';
    default: return '#e1f5fe';
  }
};

const renderLogEntry = (log: LogEntry, index: number, logType: string, showBadge: boolean): React.ReactNode => (
  <Box
    key={`${log.timestamp}-${index}`}
    sx={{
      mb: 0.5,
      py: 0.25,
      px: 0.5,
      borderRadius: '4px',
      backgroundColor: logType === 'ERROR' ? 'rgba(255,82,82,0.1)' : 'transparent',
      borderLeft: `3px solid ${getLogTypeColor(logType)}`,
      '&:hover': { bgcolor: 'rgba(255,255,255,0.05)' }
    }}
  >
    {showBadge && (
      <Chip
        label={logType}
        size="small"
        sx={{
          height: '16px',
          fontSize: '0.7rem',
          backgroundColor: getLogTypeColor(logType),
          color: '#000',
          '& .MuiChip-label': { px: 0.75 },
          mb: 0.25
        }}
      />
    )}

    <Box
      sx={{
        color: logTextColor(logType),
        fontFamily: 'monospace',
        fontSize: '0.85rem',
        mt: showBadge ? 0.25 : 0,
        lineHeight: '1.2'
      }}
    >
      {formatLogContent(log.output || log.content || '')}
    </Box>
  </Box>
);

// Render logs with badges only when the log type changes
export const renderLogEntries = (processedLogs: LogEntry[]): React.ReactNode => {
  let previousLogType: string | null = null;

  return processedLogs.map((log, index) => {
    const logType = log.logType || 'INFO';

    // Determine if we should show badge for this log
    const showBadge = shouldShowTypeBadge(logType, previousLogType);

    // Update the previous log type for the next entry
    previousLogType = logType;

    return renderLogEntry(log, index, logType, showBadge);
  });
};
