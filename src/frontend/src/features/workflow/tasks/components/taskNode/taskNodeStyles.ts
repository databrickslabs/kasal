import { Theme } from '@mui/material/styles';
import { kasalNodeSurface } from '../../../../../theme/kasalSurfaces';

type StatusPaletteKey = 'warning' | 'info' | 'success' | 'error';

// Card border per execution status. A late timeout ("warning") finished with
// its outputs saved, so it is orange rather than red.
const BORDER_STATUS_PALETTE = new Map<string, StatusPaletteKey>([
  ['planning', 'warning'],
  ['running', 'info'],
  ['completed', 'success'],
  ['failed', 'error'],
  ['warning', 'warning'],
]);

// Label colour per execution status, matching CrewNode's status-based text color.
const LABEL_STATUS_PALETTE = new Map<string, StatusPaletteKey>([
  ['planning', 'warning'],
  ['running', 'info'],
  ['completed', 'success'],
  ['failed', 'error'],
]);

export interface TaskNodeLook {
  /** The task's execution status, when it is part of a run. */
  status: string | undefined;
  error?: boolean;
  loading?: boolean;
  isSelected: boolean;
}

const isDark = (theme: Theme) => theme.palette.mode === 'dark';

const borderColorFor = (theme: Theme, look: TaskNodeLook): string => {
  if (look.error) return theme.palette.error.main;
  const key = look.status ? BORDER_STATUS_PALETTE.get(look.status) : undefined;
  if (key) return theme.palette[key].main;
  return look.isSelected ? theme.palette.primary.main : 'transparent';
};

const animationFor = (look: TaskNodeLook): string => {
  if (look.loading) return 'pulse 2s infinite';
  if (look.status === 'planning') return 'planningGlow 2.5s ease-in-out infinite';
  return look.status === 'running' ? 'pulse 2s infinite' : 'none';
};

/** The task card's surface; the border and animation follow the execution status. */
export const getTaskNodeStyles = (look: TaskNodeLook) => ({
  width: 270,
  minWidth: 260,
  minHeight: 150,
  display: 'flex',
  flexDirection: 'column',
  position: 'relative',
  padding: 2,
  cursor: 'pointer',
  background: (theme: Theme) => kasalNodeSurface(isDark(theme), 'task').background,
  borderRadius: '16px',
  transition: 'box-shadow 180ms ease, background 180ms ease',
  border: '1px solid',
  borderColor: (theme: Theme) => borderColorFor(theme, look),
  boxShadow: (theme: Theme) => look.isSelected
    ? `0 0 0 2px ${theme.palette.primary.main}`
    : kasalNodeSurface(isDark(theme), 'task').boxShadow,
  animation: animationFor(look),
  '@keyframes planningGlow': {
    '0%': { boxShadow: '0 0 0 0 rgba(255, 167, 38, 0.3)' },
    '50%': { boxShadow: '0 0 0 6px rgba(255, 167, 38, 0)' },
    '100%': { boxShadow: '0 0 0 0 rgba(255, 167, 38, 0)' }
  },
  '@keyframes pulse': {
    '0%': { boxShadow: '0 0 0 0 rgba(119, 131, 141, 0.4)' },
    '70%': { boxShadow: '0 0 0 10px rgba(119, 131, 141, 0)' },
    '100%': { boxShadow: '0 0 0 0 rgba(119, 131, 141, 0)' }
  },
  '&:hover': {
    boxShadow: (theme: Theme) => isDark(theme) ? '0 8px 24px rgba(0,0,0,.32)' : '0 8px 22px rgba(27,31,35,.13)',
    '& .action-buttons': {
      display: 'flex'
    }
  },
  '& .action-buttons': {
    display: 'none',
    position: 'absolute',
    top: 4,
    right: 4,
    zIndex: 10,
    pointerEvents: 'all'
  }
});

/** The task name's colour for its execution status. */
export const labelColorFor = (theme: Theme, status: string | undefined): string => {
  const key = status ? LABEL_STATUS_PALETTE.get(status) : undefined;
  return key ? theme.palette[key].main : theme.palette.text.primary;
};
