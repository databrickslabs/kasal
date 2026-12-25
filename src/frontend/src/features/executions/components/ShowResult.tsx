import { omitKeys } from '../../../utils/omitKeys';
import React, { useMemo, memo, useRef } from 'react';
import { Dialog, Box, useTheme } from '@mui/material';
import type { Theme } from '@mui/material';
import { useNavigate } from 'react-router-dom';
import OpenInNewIcon from '@mui/icons-material/OpenInNew';
import ReactMarkdown from 'react-markdown';
import remarkGfm from 'remark-gfm';
import rehypeRaw from 'rehype-raw';
import rehypeSanitize from 'rehype-sanitize';
import { sanitizeUrl } from '../../workflow/assistant/components/messageRendererUtils';
import { bodyChars } from '../../../shared/ui/oversizedBodyUtils';
import { toSurface } from '../../chat/utils/surfaceAdapter';
// PreviewPanel + the shared A2UI renderer are styled by the chat-mode CSS, scoped
// under the `.kasal-chat-root` class (Tailwind `important: '.kasal-chat-root'`).
// Import the stylesheet so it's present wherever this dialog loads, and render the
// pane inside a `.kasal-chat-root` wrapper below so its utilities + theme vars
// resolve (a class, so it coexists with the chat workspace's own root — no id clash).
import '../../chat/chat.css';
import { useThemeStore } from '../../../store/theme';
import { ShowResultProps } from '../../../types/common';
import { MarkdownVariant, ResultRenderContext } from './showResult/resultRenderContext';
import { markdownBodySx } from './showResult/markdownStyles';
import { hasHtmlValue, unwrapResult } from './showResult/resultText';
import { ShowResultTitleBar } from './showResult/ShowResultTitleBar';
import { ShowResultActions } from './showResult/ShowResultActions';
import { ShowResultBody } from './showResult/ShowResultBody';
import { useCicdBundles } from './showResult/useCicdBundles';
import { useUcmvAutoSave } from './showResult/useUcmvAutoSave';
import { useDatabricksVolumeLookup } from './showResult/useDatabricksVolumeLookup';
import { useResultView } from './showResult/useResultView';
import { useCopyResult } from './showResult/useCopyResult';

/**
 * Markdown for result values. react-markdown is imported only in this file, the
 * allowlisted home for it (eslint.config.js); the result renderers reach it via
 * ctx.renderMarkdown.
 */
function renderMarkdown(text: string, variant: MarkdownVariant, theme: Theme): React.ReactNode {
  if (variant === 'bare') {
    return (
      <ReactMarkdown
        className="markdown-body"
        remarkPlugins={[remarkGfm]}
        rehypePlugins={[rehypeRaw, rehypeSanitize]}
        disallowedElements={['img', 'script', 'iframe']}
        urlTransform={sanitizeUrl}
      >
        {text}
      </ReactMarkdown>
    );
  }
  return (
    <Box sx={markdownBodySx(theme)}>
      <ReactMarkdown
        className="markdown-body"
        remarkPlugins={[remarkGfm]}
        rehypePlugins={[rehypeRaw, rehypeSanitize]}
        disallowedElements={['img', 'script', 'iframe']}
        urlTransform={sanitizeUrl}
        components={{
          a: (anchorProps) => {
            const { children, href } = anchorProps;
            const props = omitKeys(anchorProps, ['node', 'children', 'href']);
            const safeHref = sanitizeUrl(href);
            if (!safeHref) return <span>{children}</span>;
            return (
              <a
                href={safeHref}
                target="_blank"
                rel="noopener noreferrer"
                style={{
                  display: 'inline-flex',
                  alignItems: 'center',
                  gap: '4px',
                  color: theme.palette.primary.main,
                  textDecoration: 'none',
                }}
                onMouseEnter={(e) => {
                  e.currentTarget.style.textDecoration = 'underline';
                }}
                onMouseLeave={(e) => {
                  e.currentTarget.style.textDecoration = 'none';
                }}
                {...props}
              >
                {children}
                <OpenInNewIcon sx={{ fontSize: 16 }} />
              </a>
            );
          },
        }}
      >
        {text}
      </ReactMarkdown>
    </Box>
  );
}

const ShowResult = memo<ShowResultProps>(({ open, onClose, result, run }) => {
  const theme = useTheme();
  useNavigate();
  // Drives the chat-mode scope's data-theme so the embedded pane matches Kasal's
  // light/dark (chat.css keys its vars off #kasal-chat-root[data-theme]).
  const isDarkMode = useThemeStore((s) => s.isDarkMode);
  const dialogRef = useRef<HTMLDivElement>(null);
  const { cicdArtifacts, isCicdDownloading, downloadCicdArtifact } = useCicdBundles(result);
  const { onSaveUcmv, autoSavedUcmvJobRef } = useUcmvAutoSave(run?.job_id);
  const { volumeInfo, checkVolume } = useDatabricksVolumeLookup(run);

  // Memoize the formatted result to prevent unnecessary re-processing
  const memoizedResult = useMemo(() => unwrapResult(result), [result]);

  // A2UI document detection: when the result IS or CONTAINS a parseable A2UI
  // surface anywhere in its tree, the dialog renders it as the designed UI and
  // toggles to raw JSON. We walk the ORIGINAL `result` (not memoizedResult,
  // whose single-key/top-level unwrap strips the string layer where the parser's
  // prose/fence robustness lives) so a wrapped/nested document renders too.
  const uiSurface = useMemo(() => toSurface(result), [result]);
  // Megabyte results wait behind "Show" instead of rendering on open.
  const resultChars = useMemo(() => bodyChars(result), [result]);
  const { viewMode, setViewMode, isFullscreen, toggleFullscreen, hasOpenedRef } = useResultView({
    open, result, uiSurface, checkVolume,
  });
  const { copied, copy } = useCopyResult(memoizedResult);
  const hasHtmlContent = hasHtmlValue(memoizedResult);
  const htmlView = viewMode === 'html' && hasHtmlContent;

  const renderCtx: ResultRenderContext = {
    theme,
    viewMode,
    isDarkMode,
    isFullscreen,
    jobId: run?.job_id,
    onSaveUcmv,
    autoSavedUcmvJobRef,
    renderMarkdown: (text, variant) => renderMarkdown(text, variant, theme),
  };

  return (
    <Dialog
      ref={dialogRef}
      open={open}
      onClose={onClose}
      keepMounted={hasOpenedRef.current} // Keep the dialog mounted after first open
      fullScreen={isFullscreen}
      maxWidth={htmlView ? "xl" : "lg"}
      fullWidth
      sx={{
        zIndex: (theme) => theme.zIndex.modal + 100, // Higher z-index to appear above other dialogs
      }}
      PaperProps={{
        sx: {
          maxHeight: isFullscreen ? '100vh' : '95vh',
          borderRadius: isFullscreen ? 0 : 2,
          width: htmlView ? (isFullscreen ? '100vw' : '95vw') : undefined,
          margin: isFullscreen ? 0 : undefined,
        }
      }}
    >
      <ShowResultTitleBar
        hasUiView={!!uiSurface}
        hasHtmlView={!uiSurface && hasHtmlContent}
        viewMode={viewMode}
        onViewModeChange={setViewMode}
        isFullscreen={isFullscreen}
        onToggleFullscreen={toggleFullscreen}
        copied={copied}
        onCopy={copy}
      />
      <ShowResultBody
        run={run}
        onClose={onClose}
        uiSurface={uiSurface}
        viewMode={viewMode}
        htmlView={htmlView}
        resultChars={resultChars}
        memoizedResult={memoizedResult}
        ctx={renderCtx}
      />
      <ShowResultActions
        result={result}
        volumeInfo={volumeInfo}
        cicdArtifacts={cicdArtifacts}
        isCicdDownloading={isCicdDownloading}
        onDownloadCicd={downloadCicdArtifact}
        onClose={onClose}
      />
      {/* Snackbar removed - clipboard notifications disabled */}
    </Dialog>
  );
}, (prevProps, nextProps) => {
  // Custom comparison to prevent re-renders
  // Only re-render if these specific props change
  return (
    prevProps.open === nextProps.open &&
    prevProps.onClose === nextProps.onClose &&
    JSON.stringify(prevProps.result) === JSON.stringify(nextProps.result) &&
    prevProps.run?.job_id === nextProps.run?.job_id
  );
});

ShowResult.displayName = 'ShowResult';

export default ShowResult;
