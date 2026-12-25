import React from 'react';
import {
  DialogTitle,
  Box,
  IconButton,
  Tooltip,
  ToggleButton,
  ToggleButtonGroup,
} from '@mui/material';
import CodeIcon from '@mui/icons-material/Code';
import WebIcon from '@mui/icons-material/Web';
import FullscreenIcon from '@mui/icons-material/Fullscreen';
import FullscreenExitIcon from '@mui/icons-material/FullscreenExit';
import ViewQuiltIcon from '@mui/icons-material/ViewQuilt';
import ContentCopyIcon from '@mui/icons-material/ContentCopy';
import CheckIcon from '@mui/icons-material/Check';
import type { ShowResultViewMode } from './resultRenderContext';

interface ShowResultTitleBarProps {
  /** The result is an A2UI document: offer Rendered / Raw JSON. */
  hasUiView: boolean;
  /** The result has HTML content: offer Code / HTML. */
  hasHtmlView: boolean;
  viewMode: ShowResultViewMode;
  onViewModeChange: (mode: ShowResultViewMode) => void;
  isFullscreen: boolean;
  onToggleFullscreen: () => void;
  copied: boolean;
  onCopy: () => void;
}

function ViewModeToggle({ hasUiView, hasHtmlView, viewMode, onViewModeChange }: Pick<ShowResultTitleBarProps, 'hasUiView' | 'hasHtmlView' | 'viewMode' | 'onViewModeChange'>) {
  if (hasUiView) {
    return (
      <ToggleButtonGroup
        value={viewMode}
        exclusive
        onChange={(_, newMode) => newMode && onViewModeChange(newMode)}
        size="small"
        sx={{ height: 32 }}
      >
        <ToggleButton value="ui" aria-label="rendered view">
          <ViewQuiltIcon sx={{ mr: 0.5, fontSize: 18 }} />
          Rendered
        </ToggleButton>
        <ToggleButton value="code" aria-label="raw json view">
          <CodeIcon sx={{ mr: 0.5, fontSize: 18 }} />
          Raw JSON
        </ToggleButton>
      </ToggleButtonGroup>
    );
  }
  if (!hasHtmlView) return <Box />;
  return (
    <ToggleButtonGroup
      value={viewMode}
      exclusive
      onChange={(_, newMode) => newMode && onViewModeChange(newMode)}
      size="small"
      sx={{ height: 32 }}
    >
      <ToggleButton value="code" aria-label="code view">
        <CodeIcon sx={{ mr: 0.5, fontSize: 18 }} />
        Code
      </ToggleButton>
      <ToggleButton value="html" aria-label="html view">
        <WebIcon sx={{ mr: 0.5, fontSize: 18 }} />
        HTML
      </ToggleButton>
    </ToggleButtonGroup>
  );
}

/** Dialog header: view-mode toggle on the left, fullscreen and copy on the right. */
export function ShowResultTitleBar(props: ShowResultTitleBarProps) {
  const { isFullscreen, onToggleFullscreen, copied, onCopy } = props;
  return (
    <DialogTitle sx={{ px: 3, py: 1, pb: 0 }}>
      <Box sx={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', mb: 1 }}>
        {/* Left side: View Mode Toggle (A2UI rendered ↔ raw JSON when the
            result is an A2UI document; Code ↔ HTML when HTML is present) */}
        <ViewModeToggle
          hasUiView={props.hasUiView}
          hasHtmlView={props.hasHtmlView}
          viewMode={props.viewMode}
          onViewModeChange={props.onViewModeChange}
        />

        <Box sx={{ display: 'flex', gap: 1 }}>
          <Tooltip title={isFullscreen ? "Exit fullscreen" : "Fullscreen"}>
            <IconButton
              onClick={onToggleFullscreen}
              aria-label={isFullscreen ? 'Exit fullscreen' : 'Fullscreen'}
              size="small"
              sx={{
                color: 'text.secondary',
                transition: 'all 0.2s',
                '&:hover': {
                  color: 'primary.main',
                  backgroundColor: 'action.hover',
                }
              }}
            >
              {isFullscreen ? <FullscreenExitIcon /> : <FullscreenIcon />}
            </IconButton>
          </Tooltip>

          <Tooltip title={copied ? "Copied!" : "Copy to clipboard"}>
            <IconButton
              onClick={onCopy}
              size="small"
              sx={{
                color: copied ? 'success.main' : 'text.secondary',
                transition: 'all 0.2s',
                '&:hover': {
                  color: 'primary.main',
                  backgroundColor: 'action.hover',
                }
              }}
            >
              {copied ? <CheckIcon /> : <ContentCopyIcon />}
            </IconButton>
          </Tooltip>
        </Box>
      </Box>
    </DialogTitle>
  );
}
