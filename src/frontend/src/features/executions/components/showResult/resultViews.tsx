import React from 'react';
import { Paper, Theme } from '@mui/material';
import type { SxProps } from '@mui/material';
import type { ResultValue } from '../../../../types/execution/result';
import { hasChatDiagram } from '../chatDiagram';
import { ChatStyleResult } from '../ChatStyleResult';
import { renderWithLinks } from './ResultLinks';
import { SandboxedHTMLRenderer } from './SandboxedHTMLRenderer';
import { formatValue, isHTML, isMarkdown } from './resultText';
import type { ResultRenderContext } from './resultRenderContext';

function resultPaperSx(theme: Theme): SxProps<Theme> {
  return {
    bgcolor: theme.palette.mode === 'light' ? 'grey.50' : 'grey.900',
    p: 2.5,
    borderRadius: 1.5,
    border: '1px solid',
    borderColor: theme.palette.mode === 'light' ? 'grey.200' : 'grey.800',
    transition: 'all 0.2s ease-in-out',
    '&:hover': {
      bgcolor: theme.palette.mode === 'light' ? 'grey.100' : 'grey.800',
      borderColor: theme.palette.mode === 'light' ? 'grey.300' : 'grey.700',
    }
  };
}

/** The bordered card every result value sits in. */
export function renderResultPaper(theme: Theme, children: React.ReactNode): React.ReactNode {
  return (
    <Paper elevation={0} sx={resultPaperSx(theme)}>
      {children}
    </Paper>
  );
}

/** Monospace fallback for plain text (with links) and non-string values (as JSON). */
export function renderPreValue(value: unknown, theme: Theme): React.ReactNode {
  return (
    <pre style={{
      margin: 0,
      whiteSpace: 'pre-wrap',
      wordWrap: 'break-word',
      fontFamily: '"Roboto Mono", monospace',
      fontSize: '0.9rem',
      lineHeight: 1.6,
      color: theme.palette.mode === 'light' ? 'rgba(0, 0, 0, 0.87)' : 'rgba(255, 255, 255, 0.87)'
    }}>
      {typeof value === 'string'
        ? renderWithLinks(value)
        : formatValue(value)
      }
    </pre>
  );
}

/**
 * Picks how a single value is shown: a chat-style diagram or deck, the sandboxed
 * HTML preview, rendered markdown, or plain text. Plain text is the fallback.
 */
export function renderValueBody(value: unknown, ctx: ResultRenderContext): React.ReactNode {
  if (typeof value === 'string' && ctx.viewMode !== 'code' && hasChatDiagram(value)) {
    return <ChatStyleResult text={value} dark={ctx.isDarkMode} />;
  }
  if (typeof value === 'string' && isHTML(value) && ctx.viewMode === 'html') {
    return <SandboxedHTMLRenderer html={value} isFullscreen={ctx.isFullscreen} />;
  }
  if (typeof value === 'string' && isMarkdown(value) && !isHTML(value)) {
    return ctx.renderMarkdown(value, 'styled');
  }
  return renderPreValue(value, ctx.theme);
}

export function renderSingleValue(value: ResultValue, ctx: ResultRenderContext): React.ReactNode {
  return renderResultPaper(ctx.theme, renderValueBody(value, ctx));
}
