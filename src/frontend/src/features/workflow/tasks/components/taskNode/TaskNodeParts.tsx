import React from 'react';
import { Box, Typography, Tooltip, CircularProgress } from '@mui/material';
import IconButton from '@mui/material/IconButton';
import { Theme } from '@mui/material/styles';
import { ListChecks } from 'lucide-react';
import DeleteIcon from '@mui/icons-material/Delete';
import EditIcon from '@mui/icons-material/Edit';
import CheckCircleIcon from '@mui/icons-material/CheckCircle';
import ErrorIcon from '@mui/icons-material/Error';
import WarningAmberIcon from '@mui/icons-material/WarningAmber';
import AttachFileIcon from '@mui/icons-material/AttachFile';
import AutoAwesomeIcon from '@mui/icons-material/AutoAwesome';
import { kasalNodePalette } from '../../../../../theme/kasalSurfaces';
import { labelColorFor } from './taskNodeStyles';
import type { ActionTooltips } from './hooks/useTaskNodeActions';

const taskPalette = (theme: Theme) => kasalNodePalette(theme.palette.mode === 'dark', 'task');

/** Shown when the task has the knowledge search tool. */
export const KnowledgeSearchIndicator: React.FC = () => (
  <Box sx={{ position: 'absolute', top: 4, left: 4, color: 'primary.main', display: 'flex', zIndex: 5 }}>
    <Tooltip title="Task has knowledge search capability" disableInteractive placement="top">
      <AttachFileIcon fontSize="small" />
    </Tooltip>
  </Box>
);

const PlanningIcon: React.FC = () => (
  <AutoAwesomeIcon
    sx={{
      fontSize: 16,
      color: 'warning.main',
      animation: 'planningPulse 1.5s ease-in-out infinite',
      '@keyframes planningPulse': {
        '0%, 100%': { opacity: 0.4, transform: 'scale(0.85)' },
        '50%': { opacity: 1, transform: 'scale(1.1)' },
      },
    }}
  />
);

const StatusIcon: React.FC<{ status: string }> = ({ status }) => {
  switch (status) {
    case 'planning':
      return <PlanningIcon />;
    case 'running':
      return <CircularProgress size={14} sx={{ color: 'info.main' }} />;
    case 'completed':
      return <CheckCircleIcon sx={{ fontSize: 16, color: 'success.main' }} />;
    case 'failed':
      return <ErrorIcon sx={{ fontSize: 16, color: 'error.main' }} />;
    case 'warning':
      // Late timeout: finished, outputs saved — orange, not red.
      return <WarningAmberIcon sx={{ fontSize: 16, color: 'warning.main' }} />;
    default:
      return null;
  }
};

/** The execution status in the card's top-right corner. */
export const TaskStatusBadge: React.FC<{ status: string }> = ({ status }) => (
  <Box sx={{ position: 'absolute', top: 8, right: 8, display: 'flex', alignItems: 'center', justifyContent: 'center' }}>
    <StatusIcon status={status} />
  </Box>
);

const ACTION_BUTTON_SX = {
  backgroundColor: 'background.paper',
  '&:hover': { backgroundColor: 'action.hover' },
  zIndex: 20
};

interface ActionButtonsProps {
  tooltips: ActionTooltips;
  onEdit: () => void;
  onDelete: () => void;
}

/** Edit and delete buttons, shown while the card is hovered. */
export const TaskNodeActionButtons: React.FC<ActionButtonsProps> = ({ tooltips, onEdit, onDelete }) => {
  const { editTooltipOpen, setEditTooltipOpen, deleteTooltipOpen, setDeleteTooltipOpen } = tooltips;
  return (
    <div className="action-buttons">
      <Tooltip title="Edit Task" open={editTooltipOpen} onOpen={() => setEditTooltipOpen(true)} onClose={() => setEditTooltipOpen(false)}>
        <IconButton
          size="small"
          onClick={onEdit}
          onMouseEnter={() => setEditTooltipOpen(true)}
          onMouseLeave={() => setEditTooltipOpen(false)}
          sx={{ mr: 0.5, ...ACTION_BUTTON_SX }}
        >
          <EditIcon fontSize="small" />
        </IconButton>
      </Tooltip>
      <Tooltip title="Delete Task" open={deleteTooltipOpen} onOpen={() => setDeleteTooltipOpen(true)} onClose={() => setDeleteTooltipOpen(false)}>
        <IconButton
          size="small"
          onClick={onDelete}
          onMouseEnter={() => setDeleteTooltipOpen(true)}
          onMouseLeave={() => setDeleteTooltipOpen(false)}
          sx={ACTION_BUTTON_SX}
        >
          <DeleteIcon fontSize="small" />
        </IconButton>
      </Tooltip>
    </div>
  );
};

/** The task badge, the name (two lines, full text in a tooltip) and the description. */
export const TaskNodeHeading: React.FC<{ icon?: string; label: string; description?: string; status?: string }> = ({
  icon, label, description, status,
}) => (
  <>
    <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, mb: 1.25 }}>
      <Box component="span" sx={{ width: 30, height: 30, flexShrink: 0, borderRadius: '10px', display: 'flex', alignItems: 'center', justifyContent: 'center', bgcolor: (theme: Theme) => taskPalette(theme).badge, color: (theme: Theme) => taskPalette(theme).accent }}>
        {icon || <ListChecks size={18} strokeWidth={1.6} />}
      </Box>
      <Typography sx={{ fontSize: 11, fontWeight: 600, color: (theme: Theme) => taskPalette(theme).accent }}>Task</Typography>
    </Box>
    <Box sx={{ display: 'flex', alignItems: 'center', mb: 0.75, width: '100%', overflow: 'hidden' }}>
      <Tooltip title={label} placement="top" arrow>
        <Typography variant="body2" sx={{
          fontWeight: 650,
          color: (theme: Theme) => labelColorFor(theme, status),
          fontSize: '0.9rem',
          overflow: 'hidden',
          textOverflow: 'ellipsis',
          display: '-webkit-box', WebkitLineClamp: 2, WebkitBoxOrient: 'vertical', lineHeight: 1.4, wordBreak: 'break-word',
          flex: 1,
        }}>
          {label}
        </Typography>
      </Tooltip>
    </Box>
    <Typography
      variant="body2"
      color="textSecondary"
      sx={{
        fontSize: '0.8rem', lineHeight: 1.6,
        overflow: 'hidden',
        textOverflow: 'ellipsis',
        display: '-webkit-box',
        WebkitLineClamp: 2,
        WebkitBoxOrient: 'vertical'
      }}
    >
      {description}
    </Typography>
  </>
);
