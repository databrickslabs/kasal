import React from 'react';
import { Box, Typography, CircularProgress } from '@mui/material';
import { Theme } from '@mui/material/styles';
import ErrorIcon from '@mui/icons-material/Error';
import { kasalNodePalette } from '../../../../../theme/kasalSurfaces';

const CHIP_SX = {
  fontSize: '0.7rem',
  cursor: 'pointer',
  padding: '4px 8px',
  backgroundColor: (theme: Theme) => kasalNodePalette(theme.palette.mode === 'dark', 'task').chip,
  borderRadius: '7px',
  transition: 'all 0.2s ease',
  '&:hover': {
    backgroundColor: (theme: Theme) => `${theme.palette.primary.main}15`,
    color: (theme: Theme) => theme.palette.primary.main,
  }
};

// The MCP chip stands out once any server is attached.
const mcpChipSx = (hasServers: boolean) => ({
  ...CHIP_SX,
  color: hasServers ? 'primary.main' : 'text.secondary',
  fontWeight: hasServers ? 500 : 400,
});

interface TaskNodeFooterProps {
  toolCount: number;
  mcpServerCount: number;
  humanInput?: boolean;
  onToolsClick: (event: React.MouseEvent) => void;
  onMcpClick: (event: React.MouseEvent) => void;
}

/** Tool and MCP chips (each opens the quick picker) and the human-input flag. */
export const TaskNodeFooter: React.FC<TaskNodeFooterProps> = ({ toolCount, mcpServerCount, humanInput, onToolsClick, onMcpClick }) => (
  <Box sx={{ mt: 'auto', pt: 1, display: 'flex', alignItems: 'center', justifyContent: 'space-between', width: '100%' }}>
    <Box sx={{ display: 'flex', alignItems: 'center', gap: 0.5 }}>
      <Box onClick={onToolsClick} sx={{ ...CHIP_SX, color: 'text.secondary' }}>
        Tools: {toolCount}
      </Box>
      <Box onClick={onMcpClick} sx={mcpChipSx(mcpServerCount > 0)}>
        MCP: {mcpServerCount}
      </Box>
    </Box>
    {humanInput && (
      <Typography variant="caption" sx={{ color: 'orange', fontSize: '0.7rem' }}>
        Human Input
      </Typography>
    )}
  </Box>
);

/** Shimmer over the card while the task is still being generated. */
export const TaskNodeLoadingOverlay: React.FC = () => (
  <Box
    sx={{
      position: 'absolute',
      inset: 0,
      borderRadius: '8px',
      background: (theme: { palette: { mode: string } }) => theme.palette.mode === 'light'
        ? 'linear-gradient(90deg, rgba(255,255,255,0.35) 25%, rgba(255,255,255,0.6) 37%, rgba(255,255,255,0.35) 63%)'
        : 'linear-gradient(90deg, rgba(255,255,255,0.08) 25%, rgba(255,255,255,0.16) 37%, rgba(255,255,255,0.08) 63%)',
      backgroundSize: '400% 100%',
      animation: 'shimmer 1.6s linear infinite',
      '@keyframes shimmer': {
        '0%': { backgroundPosition: '-200% 0' },
        '100%': { backgroundPosition: '200% 0' },
      },
      display: 'flex',
      alignItems: 'center',
      justifyContent: 'center',
      zIndex: 5,
    }}
  >
    <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
      <CircularProgress size={16} sx={{ color: 'primary.main' }} />
      <Typography variant="caption" color="textSecondary">Creating…</Typography>
    </Box>
  </Box>
);

/** Covers the card when generating the task failed. */
export const TaskNodeErrorOverlay: React.FC<{ message?: string }> = ({ message }) => (
  <Box
    sx={{
      position: 'absolute',
      inset: 0,
      borderRadius: '8px',
      border: '2px solid',
      borderColor: 'error.main',
      background: (theme: Theme) => theme.palette.mode === 'light'
        ? 'rgba(211, 47, 47, 0.05)'
        : 'rgba(211, 47, 47, 0.1)',
      display: 'flex',
      flexDirection: 'column',
      alignItems: 'center',
      justifyContent: 'center',
      gap: 0.5,
      zIndex: 5,
    }}
  >
    <ErrorIcon sx={{ color: 'error.main', fontSize: '1.2rem' }} />
    <Typography variant="caption" sx={{ color: 'error.main', textAlign: 'center', px: 1, fontSize: '0.65rem' }}>
      {message || 'Generation failed'}
    </Typography>
  </Box>
);
