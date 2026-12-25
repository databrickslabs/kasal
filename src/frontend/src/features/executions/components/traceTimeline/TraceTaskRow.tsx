import { Box, Chip, Collapse, IconButton, Tooltip, Typography } from '@mui/material';
import ExpandMoreIcon from '@mui/icons-material/ExpandMore';
import ExpandLessIcon from '@mui/icons-material/ExpandLess';
import { TraceEventRow } from './TraceEventRow';
import type { TraceRowActions, TraceTask } from './traceTimelineTypes';

export interface TraceTaskRowProps {
  task: TraceTask;
  expanded: boolean;
  onToggle: () => void;
  globalStart?: Date;
  actions: TraceRowActions;
}

export function TraceTaskRow({ task, expanded, onToggle, globalStart, actions }: TraceTaskRowProps) {
  const { formatDuration, formatTimeDelta, truncateTaskName, handleTaskDescriptionClick, handleEventClick } = actions;

  return (
    <Box sx={{ mb: 2 }}>
      <Box
        sx={{
          display: 'flex',
          alignItems: 'center',
          gap: 1,
          p: 1,
          bgcolor: 'grey.50',
          borderRadius: 1,
          cursor: 'pointer',
          '&:hover': { bgcolor: 'grey.100' }
        }}
        onClick={onToggle}
      >
        <IconButton size="small">
          {expanded ? <ExpandLessIcon /> : <ExpandMoreIcon />}
        </IconButton>
        <Tooltip
          title="Click to view full description"
          arrow
          placement="top"
        >
          <Typography
            variant="body2"
            fontWeight="medium"
            onClick={(e) => handleTaskDescriptionClick(task, e)}
            sx={{
              maxWidth: '500px',
              overflow: 'hidden',
              textOverflow: 'ellipsis',
              whiteSpace: 'nowrap',
              cursor: 'pointer',
              '&:hover': {
                color: 'primary.main',
                textDecoration: 'underline'
              }
            }}
          >
            {truncateTaskName(task.taskName)}
          </Typography>
        </Tooltip>
        <Chip
          size="small"
          label={formatDuration(task.duration)}
          variant="outlined"
        />
        {/* Global timing shown once here — event rows below
            are offset from this task's own start. */}
        {globalStart && !task.unassigned && (
          <Typography variant="caption" color="text.secondary">
            starts {formatTimeDelta(globalStart, task.startTime)}
          </Typography>
        )}
      </Box>

      <Collapse in={expanded}>
        <Box sx={{ pl: 4, mt: 1 }}>
          {task.events.map((event, eventIdx) => (
            <TraceEventRow
              key={eventIdx}
              event={event}
              handleEventClick={handleEventClick}
              formatDuration={formatDuration}
            />
          ))}
        </Box>
      </Collapse>
    </Box>
  );
}
