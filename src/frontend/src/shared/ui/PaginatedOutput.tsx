import React from 'react';
import { Box, Typography } from '@mui/material';
import ReactMarkdown from 'react-markdown';
import remarkGfm from 'remark-gfm';
import { safeImageComponents } from '../a2ui/lib/markdown';
import PlanningOutputFormatter from './PlanningOutputFormatter';
import { DEFAULT_PAGE_SIZE } from './paginatedOutput/paginatedOutputUtils';
import { usePaginatedOutput } from './paginatedOutput/usePaginatedOutput';
import type { PaginatedOutputState } from './paginatedOutput/usePaginatedOutput';
import {
  BottomPager,
  LargeContentAlert,
  OutputBody,
  OutputHeader,
  SwitchToPaginatedButton,
  TopPager,
} from './paginatedOutput/PaginatedOutputParts';

interface PaginatedOutputProps {
  /** The content to display - can be string or object (will be JSON stringified) */
  content: string | Record<string, unknown> | undefined;
  /** Number of characters per page (default: 10000) */
  pageSize?: number;
  /** Enable markdown rendering (default: true) */
  enableMarkdown?: boolean;
  /** Show copy buttons (default: true) */
  showCopyButton?: boolean;
  /** Maximum height of content area (default: '60vh') */
  maxHeight?: string;
  /** Custom styling for the paper container */
  paperSx?: Record<string, unknown>;
  /** Event type - used to control special formatting (e.g., planning output) */
  eventType?: string;
}

/** The content itself: planning formatter, markdown, or preformatted text. */
const OutputText: React.FC<{ state: PaginatedOutputState; enableMarkdown: boolean }> = ({
  state,
  enableMarkdown,
}) => {
  if (state.isPlanningContent) {
    return <PlanningOutputFormatter content={state.formattedContent} />;
  }
  if (enableMarkdown) {
    return (
      <ReactMarkdown remarkPlugins={[remarkGfm]} components={safeImageComponents}>
        {state.displayContent}
      </ReactMarkdown>
    );
  }
  return (
    <Typography
      component="pre"
      sx={{
        whiteSpace: 'pre-wrap',
        wordBreak: 'break-word',
        fontFamily: 'monospace',
        fontSize: '0.875rem',
        margin: 0,
      }}
    >
      {state.displayContent}
    </Typography>
  );
};

/**
 * PaginatedOutput Component
 *
 * Displays large content with pagination to prevent browser crashes.
 * Supports markdown rendering, copy functionality, and "show all" option.
 * Planning output gets its own formatter and no pagination controls.
 */
const PaginatedOutput: React.FC<PaginatedOutputProps> = ({
  content,
  pageSize = DEFAULT_PAGE_SIZE,
  enableMarkdown = true,
  showCopyButton = true,
  maxHeight = '60vh',
  paperSx = {},
  eventType,
}) => {
  const state = usePaginatedOutput(content, pageSize, eventType);
  const showLargeWarning = state.showAll && state.isLargeContent && !state.isPlanningContent;

  return (
    <Box sx={{ display: 'flex', flexDirection: 'column', gap: 1 }}>
      <OutputHeader state={state} showCopyButton={showCopyButton} />
      {showLargeWarning && <LargeContentAlert state={state} />}
      {state.showPager && <TopPager state={state} />}
      <OutputBody state={state} enableMarkdown={enableMarkdown} maxHeight={maxHeight} paperSx={paperSx}>
        <OutputText state={state} enableMarkdown={enableMarkdown} />
      </OutputBody>
      {state.showPager && <BottomPager state={state} />}
      {state.showingAllPages && <SwitchToPaginatedButton onClick={state.handleShowPaginated} />}
    </Box>
  );
};

export default PaginatedOutput;
