import React, { useState } from 'react';
import { Box, Button, Typography } from '@mui/material';
import type { ChatMessage } from '../types';
import { loadFullMessageContent } from '../utils/fullMessageContent';

const formatChars = (chars?: number): string => {
  if (!chars) return '';
  if (chars >= 1_000_000) return ` (${(chars / 1_000_000).toFixed(1)} M characters)`;
  if (chars >= 1_000) return ` (${Math.round(chars / 1_000)} K characters)`;
  return ` (${chars} characters)`;
};

/** Under a builder message loaded as a preview: says so and loads the rest. */
export const TruncatedContentNotice: React.FC<{ message: ChatMessage }> = ({ message }) => {
  const [loading, setLoading] = useState(false);
  const [failed, setFailed] = useState(false);
  if (!message.contentTruncated) return null;
  const showFull = async () => {
    setLoading(true);
    setFailed(false);
    try {
      await loadFullMessageContent(message);
    } catch {
      setFailed(true);
    } finally {
      setLoading(false);
    }
  };
  return (
    <Box data-testid="truncated-content-notice" sx={{ display: 'flex', alignItems: 'center', gap: 1, flexWrap: 'wrap' }}>
      <Typography variant="caption" color="text.secondary">
        {failed ? 'Could not load the full result.' : `Showing the start of this result${formatChars(message.contentLength)}.`}
      </Typography>
      <Button size="small" variant="text" onClick={() => void showFull()} disabled={loading}>
        {loading ? 'Loading…' : failed ? 'Retry' : 'Show full result'}
      </Button>
    </Box>
  );
};

export default TruncatedContentNotice;
