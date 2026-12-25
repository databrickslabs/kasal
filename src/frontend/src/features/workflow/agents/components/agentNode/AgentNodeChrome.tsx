import React from 'react';
import { Box, Typography, IconButton, Tooltip, CircularProgress } from '@mui/material';
import { Theme } from '@mui/material/styles';
import DeleteIcon from '@mui/icons-material/Delete';
import EditIcon from '@mui/icons-material/Edit';
import ErrorIcon from '@mui/icons-material/Error';

const ACTION_BUTTON_SX = {
  opacity: 0.8,
  padding: '4px',
  '&:hover': {
    opacity: 1,
    backgroundColor: 'transparent',
  },
};

const NodeActionButton: React.FC<{ title: string; onClick: () => void; children: React.ReactNode }> = ({ title, onClick, children }) => (
  <Tooltip title={title} disableInteractive placement="top">
    <IconButton size="small" onClick={onClick} sx={ACTION_BUTTON_SX}>
      {children}
    </IconButton>
  </Tooltip>
);

/** Edit and delete buttons, shown while the node is hovered or focused. */
export const AgentNodeActionButtons: React.FC<{ onEdit: () => void; onDelete: () => void }> = ({ onEdit, onDelete }) => (
  <Box className="action-buttons">
    <NodeActionButton title="Edit Agent" onClick={onEdit}>
      <EditIcon sx={{ fontSize: '1rem', color: '#77838D' }} />
    </NodeActionButton>
    <NodeActionButton title="Delete Agent" onClick={onDelete}>
      <DeleteIcon sx={{ fontSize: '1rem', color: '#77838D' }} />
    </NodeActionButton>
  </Box>
);

/** Covers the card while the agent is still being generated. */
export const AgentNodeLoadingOverlay: React.FC = () => (
  <Box
    sx={{
      position: 'absolute',
      inset: 0,
      borderRadius: '12px',
      background: (theme: { palette: { mode: string } }) => theme.palette.mode === 'light'
        ? 'linear-gradient(180deg, rgba(255,255,255,0.6), rgba(255,255,255,0.4))'
        : 'linear-gradient(180deg, rgba(0,0,0,0.3), rgba(0,0,0,0.2))',
      display: 'flex',
      alignItems: 'center',
      justifyContent: 'center',
      zIndex: 5,
    }}
  >
    <Box sx={{
      display: 'flex', alignItems: 'center', gap: 1,
      animation: 'bounce 1.2s ease-in-out infinite',
      '@keyframes bounce': {
        '0%': { transform: 'translateY(0)' },
        '50%': { transform: 'translateY(-3px)' },
        '100%': { transform: 'translateY(0)' },
      },
    }}>
      <CircularProgress size={16} sx={{ color: 'primary.main' }} />
      <Typography variant="caption" color="textSecondary">Creating…</Typography>
    </Box>
  </Box>
);

/** Covers the card when generating the agent failed. */
export const AgentNodeErrorOverlay: React.FC<{ message?: string }> = ({ message }) => (
  <Box
    sx={{
      position: 'absolute',
      inset: 0,
      borderRadius: '12px',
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
    <Typography variant="caption" sx={{ color: 'error.main', textAlign: 'center', px: 1, fontSize: '0.7rem' }}>
      {message || 'Generation failed'}
    </Typography>
  </Box>
);
