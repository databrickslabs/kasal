import React, { memo, useEffect, useRef } from 'react';
import { Box, useTheme } from '@mui/material';
import { getHtmlKey } from './resultText';
import { SANDBOX_CSP_META, SANDBOX_INIT_SCRIPT } from './sandboxedHtmlScripts';

// Clean up the HTML string - remove markdown code block syntax if present
function cleanupHtml(htmlContent: string): string {
  let cleanedHtml = htmlContent;

  // Remove ```html or ```HTML from the beginning and ``` from the end
  if (cleanedHtml.match(/^```(html|HTML)\s*\n/)) {
    cleanedHtml = cleanedHtml.replace(/^```(html|HTML)\s*\n/, '');
    cleanedHtml = cleanedHtml.replace(/\n```\s*$/, '');
  }

  return cleanedHtml;
}

interface SandboxedHTMLRendererProps {
  html: string;
  isFullscreen?: boolean;
}

function SandboxedHTMLRendererBase({ html, isFullscreen = false }: SandboxedHTMLRendererProps) {
  const theme = useTheme();
  const iframeRef = useRef<HTMLIFrameElement>(null);
  const isInitializedRef = useRef<boolean>(false);
  const contentKeyRef = useRef<string>('');
  const lastWrittenContentRef = useRef<string>('');

  const cleanedHtml = cleanupHtml(html);
  const currentKey = getHtmlKey(cleanedHtml);

  // Check if this is actually new content
  const isNewContent = contentKeyRef.current !== currentKey;
  if (isNewContent) {
    contentKeyRef.current = currentKey;
    isInitializedRef.current = false;
  }

  // Initialize iframe when content changes
  useEffect(() => {
    if (!iframeRef.current) return;

    const iframe = iframeRef.current;

    // Only write if we have new content
    if (!isNewContent && isInitializedRef.current) {
      return;
    }

    // Double-check we haven't already written this exact content
    if (lastWrittenContentRef.current === cleanedHtml && isInitializedRef.current) {
      return;
    }

    isInitializedRef.current = true;
    lastWrittenContentRef.current = cleanedHtml;

    // SECURITY: the CSP meta tag and init script go at the very beginning of the
    // document so both run before any library scripts.
    const headInjection = SANDBOX_CSP_META + SANDBOX_INIT_SCRIPT;
    let processedHtml = cleanedHtml;
    if (processedHtml.includes('<head>')) {
      processedHtml = processedHtml.replace('<head>', '<head>' + headInjection);
    } else if (processedHtml.includes('<html>')) {
      processedHtml = processedHtml.replace('<html>', '<html><head>' + headInjection + '</head>');
    } else {
      // If no head or html tag, prepend both
      processedHtml = headInjection + processedHtml;
    }

    // Use srcdoc for better security and compatibility
    // This avoids the need for allow-same-origin while still allowing scripts
    // srcdoc content is treated as having a unique origin
    iframe.srcdoc = processedHtml;
  }, [isNewContent, cleanedHtml]); // Re-run when content actually changes

  // Ensure focus enters the iframe so users can interact with rendered HTML via keyboard
  useEffect(() => {
    const iframe = iframeRef.current;
    if (!iframe) return;

    const focusIframe = () => {
      try {
        // Focus the iframe element and its window if possible
        iframe.focus();
        iframe.contentWindow?.focus();
      } catch {
        // Ignore focus errors in strict sandbox contexts
      }
    };

    // Attempt to focus shortly after setting srcdoc
    const t = window.setTimeout(focusIframe, 0);

    // Also focus when iframe reports load
    iframe.addEventListener('load', focusIframe);

    return () => {
      window.clearTimeout(t);
      iframe.removeEventListener('load', focusIframe);
    };
  }, [isNewContent, cleanedHtml]);

  return (
    <Box
      sx={{
        width: '100%',
        height: isFullscreen ? 'calc(100vh - 80px)' : 'calc(80vh - 100px)', // Account for dialog header/footer
        minHeight: '400px',
        maxHeight: isFullscreen ? 'calc(100vh - 80px)' : 'calc(95vh - 120px)',
        border: `1px solid ${theme.palette.divider}`,
        borderRadius: 1,
        overflow: 'hidden',
        display: 'flex',
        flexDirection: 'column',
      }}
    >
      <iframe
        ref={iframeRef}
        tabIndex={-1}
        onLoad={() => {
          try {
            iframeRef.current?.focus();
            iframeRef.current?.contentWindow?.focus();
          } catch {
            // Ignore focus errors in strict sandbox contexts
          }
        }}
        sandbox="allow-scripts allow-modals allow-presentation allow-pointer-lock"
        allow="accelerometer; camera; encrypted-media; fullscreen; gyroscope; magnetometer; microphone; midi; payment; usb; xr-spatial-tracking"
        style={{
          width: '100%',
          height: '100%',
          border: 'none',
          backgroundColor: theme.palette.background.paper,
        }}
        title="Sandboxed HTML/JS Content"
      />
    </Box>
  );
}

// Sandboxed iframe for HTML+JS rendering. Only re-render when the HTML actually changes.
export const SandboxedHTMLRenderer = memo(
  SandboxedHTMLRendererBase,
  (prevProps, nextProps) => {
    // Clean both HTML strings for comparison
    const cleanPrev = prevProps.html.replace(/^```(html|HTML)\s*\n/, '').replace(/\n```\s*$/, '').trim();
    const cleanNext = nextProps.html.replace(/^```(html|HTML)\s*\n/, '').replace(/\n```\s*$/, '').trim();

    // Return true if props are equal (skip re-render), false if different (re-render)
    return cleanPrev === cleanNext && prevProps.isFullscreen === nextProps.isFullscreen;
  }
);

export default SandboxedHTMLRenderer;
