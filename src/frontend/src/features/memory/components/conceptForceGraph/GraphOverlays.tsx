/**
 * MUI overlays drawn over the concept graph canvas — frame, empty state, hover
 * tooltip, legend and zoom/fullscreen controls — so the graph blends with the
 * rest of the Memory Browser.
 */
import React from 'react';
import { Box, IconButton, Tooltip, Typography } from '@mui/material';
import { alpha, useTheme } from '@mui/material/styles';
import AddIcon from '@mui/icons-material/Add';
import RemoveIcon from '@mui/icons-material/Remove';
import CenterFocusStrongIcon from '@mui/icons-material/CenterFocusStrong';
import FullscreenIcon from '@mui/icons-material/Fullscreen';
import FullscreenExitIcon from '@mui/icons-material/FullscreenExit';
import type { ConceptGraphNode, GraphLabels } from './graphTypes';

export const GraphFrame: React.FC<{ fullscreen: boolean; height: number; children: React.ReactNode }> = ({
  fullscreen, height, children,
}) => (
  <Box
    sx={{
      border: 0,
      borderRadius: fullscreen ? 0 : 2,
      position: fullscreen ? 'fixed' : 'relative',
      ...(fullscreen
        ? { top: 0, left: 0, right: 0, bottom: 0, width: '100vw', height: '100vh', zIndex: 2000 }
        : { height }),
      overflow: 'hidden',
      bgcolor: 'background.paper',
    }}
  >
    {children}
  </Box>
);

/** Empty-state overlay (the canvas container stays mounted underneath). */
export const GraphEmptyOverlay: React.FC<{ message: string }> = ({ message }) => (
  <Box
    sx={{
      position: 'absolute',
      inset: 0,
      display: 'flex',
      alignItems: 'center',
      justifyContent: 'center',
      color: 'text.secondary',
      pointerEvents: 'none',
      px: 2,
      textAlign: 'center',
    }}
  >
    <Typography variant="body2">
      {message}
    </Typography>
  </Box>
);

export const GraphTooltip: React.FC<{ node: ConceptGraphNode; connectedCount: number; labels: GraphLabels }> = ({
  node, connectedCount, labels,
}) => {
  const theme = useTheme();
  const dark = theme.palette.mode === 'dark';
  return (
    <Box
      sx={{
        position: 'absolute',
        top: 12,
        right: 12,
        px: 1.5,
        py: 1,
        minWidth: 160,
        maxWidth: 240,
        borderRadius: 1.5,
        bgcolor: alpha(theme.palette.background.paper, 0.96),
        color: 'text.primary',
        boxShadow: `0 4px 20px ${alpha(theme.palette.common.black, dark ? 0.22 : 0.08)}`,
        pointerEvents: 'none',
        backdropFilter: 'blur(6px)',
        border: 0,
      }}
    >
      <Typography variant="subtitle2" sx={{ fontWeight: 600, mb: 0.25, color: 'text.primary' }}>
        {node.label}
      </Typography>
      <Typography variant="caption" sx={{ display: 'block', color: 'text.secondary' }}>
        {labels.tip(node)}
      </Typography>
      {connectedCount > 0 && (
        <Typography variant="caption" sx={{ display: 'block', color: 'text.secondary', mt: 0.25 }}>
          {connectedCount} {labels.connected}
        </Typography>
      )}
    </Box>
  );
};

export const GraphLegend: React.FC<{ items: string[] }> = ({ items }) => {
  const theme = useTheme();
  return (
    <Box
      sx={{
        position: 'absolute',
        bottom: 8,
        left: 8,
        display: 'flex',
        gap: 1.25,
        alignItems: 'center',
        px: 1.25,
        py: 0.5,
        borderRadius: 1,
        bgcolor: alpha(theme.palette.background.paper, 0.92),
        fontSize: 11,
        color: 'text.secondary',
        backdropFilter: 'blur(3px)',
        border: 0,
        flexWrap: 'wrap', maxWidth: 'calc(100% - 16px)',
      }}
    >
      {items.map((item, i) => (
        <React.Fragment key={item}>
          {i > 0 && <span style={{ opacity: 0.35 }}>·</span>}
          <span>{item}</span>
        </React.Fragment>
      ))}
    </Box>
  );
};

interface GraphControlsProps {
  isFullscreen: boolean;
  onZoomIn: () => void;
  onZoomOut: () => void;
  onFit: () => void;
  onFullscreenChange: React.Dispatch<React.SetStateAction<boolean>>;
}

export const GraphControls: React.FC<GraphControlsProps> = ({
  isFullscreen, onZoomIn, onZoomOut, onFit, onFullscreenChange,
}) => {
  const theme = useTheme();
  return (
    <Box
      sx={{
        position: 'absolute',
        top: 12,
        left: 12,
        display: 'flex',
        flexDirection: 'column',
        gap: 0.5,
        p: 0.5,
        borderRadius: 1.5,
        bgcolor: alpha(theme.palette.background.paper, 0.95),
        boxShadow: `0 1px 6px ${alpha(theme.palette.common.black, 0.07)}`,
        backdropFilter: 'blur(4px)',
        border: 0,
      }}
    >
      <Tooltip title="Zoom in" placement="right">
        <IconButton size="small" onClick={onZoomIn}>
          <AddIcon fontSize="small" />
        </IconButton>
      </Tooltip>
      <Tooltip title="Zoom out" placement="right">
        <IconButton size="small" onClick={onZoomOut}>
          <RemoveIcon fontSize="small" />
        </IconButton>
      </Tooltip>
      <Tooltip title="Fit to view" placement="right">
        <IconButton size="small" onClick={onFit}>
          <CenterFocusStrongIcon fontSize="small" />
        </IconButton>
      </Tooltip>
      <Tooltip title={isFullscreen ? 'Exit fullscreen (Esc)' : 'Fullscreen'} placement="right">
        <IconButton size="small" onClick={() => onFullscreenChange((v) => !v)}>
          {isFullscreen ? <FullscreenExitIcon fontSize="small" /> : <FullscreenIcon fontSize="small" />}
        </IconButton>
      </Tooltip>
    </Box>
  );
};
