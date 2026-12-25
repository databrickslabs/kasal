/** The label rows above a builder chat message's content. */
import React from 'react';
import { Chip, IconButton, Stack, Tooltip, Typography } from '@mui/material';
import OpenInNewIcon from '@mui/icons-material/OpenInNew';
import type { ChatMessage } from '../../types/index';
import { formatIntentLabel, intentColor, intentIcon, isRunOutput } from './messageAppearance';

/** The intent chip (and router confidence) of an assistant reply. */
export const IntentHeader: React.FC<{ intent: string; confidence?: number }> = ({ intent, confidence }) => {
  const Icon = intentIcon(intent);
  return (
    <Stack direction="row" spacing={1} alignItems="center">
      <Chip
        icon={<Icon />}
        label={formatIntentLabel(intent)}
        size="small"
        color={intentColor(intent)}
        variant="outlined"
      />
      {confidence !== undefined && (
        <Typography variant="caption" color="text.secondary">
          {Math.round(confidence * 100)}% confidence
        </Typography>
      )}
    </Stack>
  );
};

/** "Execution/Trace Output" with the event's source, context and log link. */
export const RunOutputHeader: React.FC<{ message: ChatMessage; onOpenLogs?: (jobId: string) => void }> = ({
  message,
  onOpenLogs,
}) => (
  <Stack direction="row" spacing={1} alignItems="center">
    <Typography variant="caption" color="text.secondary">
      {message.type === 'execution' ? 'Execution' : 'Trace'} Output
    </Typography>
    {message.eventSource && <Chip label={message.eventSource} size="small" variant="outlined" color="primary" />}
    {message.eventContext && <Chip label={message.eventContext} size="small" variant="outlined" color="secondary" />}
    {message.jobId && onOpenLogs && (
      <Tooltip title="View execution logs">
        <IconButton size="small" onClick={() => message.jobId && onOpenLogs(message.jobId)} sx={{ ml: 1 }}>
          <OpenInNewIcon fontSize="small" />
        </IconButton>
      </Tooltip>
    )}
  </Stack>
);

/**
 * The rows above a message's content: the intent chip of an assistant reply
 * (outside the assistant panel), and the output label of run messages.
 */
export const MessageHeader: React.FC<{
  message: ChatMessage;
  panel: boolean;
  onOpenLogs?: (jobId: string) => void;
}> = ({ message, panel, onOpenLogs }) => (
  <>
    {!panel && message.intent && message.type === 'assistant' && (
      <IntentHeader intent={message.intent} confidence={message.confidence} />
    )}
    {isRunOutput(message.type) && <RunOutputHeader message={message} onOpenLogs={onOpenLogs} />}
  </>
);
