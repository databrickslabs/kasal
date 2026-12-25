import { alpha, Theme } from '@mui/material/styles';
import { kasalNodeSurface } from '../../../../../theme/kasalSurfaces';
import type { AgentNodeData } from './agentNodeModel';

const isDark = (theme: Theme) => theme.palette.mode === 'dark';

const stateLabel = (content: string, fontSize: string) => ({
  content,
  position: 'absolute',
  top: '-10px',
  left: '50%',
  transform: 'translateX(-50%)',
  padding: '2px 6px',
  borderRadius: '4px',
  fontSize,
  fontWeight: 'bold',
  zIndex: 10
});

const baseAgentNodeStyles = (data: AgentNodeData) => ({
  width: 200,
  // minHeight (not a fixed height) so the node grows when the agent
  // name wraps to a second line instead of clipping it under the badge.
  minHeight: 172,
  display: 'flex',
  flexDirection: 'column',
  alignItems: 'center',
  justifyContent: 'space-between',
  gap: 0.1,
  position: 'relative',
  background: (theme: Theme) => kasalNodeSurface(isDark(theme), 'agent').background,
  borderRadius: '16px',
  boxShadow: (theme: Theme) => kasalNodeSurface(isDark(theme), 'agent').boxShadow,
  border: (theme: Theme) => data.error
    ? `2px solid ${theme.palette.error.main}`
    : '1px solid transparent',
  transition: 'box-shadow 180ms ease, background 180ms ease',
  padding: '16px 8px',
  animation: data.loading ? 'agentPulse 2s ease-in-out infinite' : 'none',
  '@keyframes agentPulse': {
    '0%': { boxShadow: '0 0 0 0 rgba(119, 131, 141, 0.3)' },
    '50%': { boxShadow: '0 0 0 6px rgba(119, 131, 141, 0)' },
    '100%': { boxShadow: '0 0 0 0 rgba(119, 131, 141, 0)' },
  },
  '&:hover': {
    boxShadow: (theme: Theme) => isDark(theme) ? '0 8px 24px rgba(0,0,0,.32)' : '0 8px 22px rgba(27,31,35,.13)',
  },
  '& .action-buttons': {
    display: 'none',
    position: 'absolute',
    top: 12,
    right: 8,
    gap: '2px'
  },
  '&:hover .action-buttons, &:focus-within .action-buttons': {
    display: 'flex'
  }
});

const activeAgentNodeStyles = {
  background: (theme: Theme) => theme.palette.mode === 'light'
    ? alpha(theme.palette.primary.main, 0.15)
    : theme.palette.background.paper,
  border: (theme: Theme) => `3px solid ${theme.palette.primary.main}`,
  transform: 'scale(1.05)',
  boxShadow: (theme: Theme) => `0 0 12px ${theme.palette.primary.main}70`,
  '&::before': {
    ...stateLabel('"ACTIVE"', '11px'),
    backgroundColor: (theme: Theme) => theme.palette.primary.main,
    color: (theme: Theme) => theme.palette.primary.contrastText,
  }
};

const completedAgentNodeStyles = {
  background: (theme: Theme) => theme.palette.mode === 'light'
    ? alpha(theme.palette.success.main, 0.1)
    : theme.palette.background.paper,
  border: (theme: Theme) => `2px solid ${theme.palette.success.main}`,
  boxShadow: (theme: Theme) => `0 0 8px ${theme.palette.success.main}70`,
  '&::before': {
    ...stateLabel('"COMPLETED"', '10px'),
    backgroundColor: (theme: Theme) => theme.palette.success.main,
    color: '#ffffff',
  }
};

/** The agent card's surface: base look, plus the ACTIVE or COMPLETED state while a run is going. */
export const getAgentNodeStyles = (data: AgentNodeData) => {
  const baseStyles = baseAgentNodeStyles(data);
  if (data.isActive) return { ...baseStyles, ...activeAgentNodeStyles };
  if (data.isCompleted) return { ...baseStyles, ...completedAgentNodeStyles };
  return baseStyles;
};
