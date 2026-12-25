import { Box, Typography } from '@mui/material';
import ChevronRightIcon from '@mui/icons-material/ChevronRight';
import { isEventClickable } from '../../trace/lib/traceEventProcessors';
import { getEventIcon as getEventIconConfig } from '../../trace/components/eventIcons';
import type { TraceEvent } from '../../../../types/execution/trace';
import { DURATION_COLUMN_SX, MIN_ROW_DURATION_MS, OPEN_ICON_SX } from './traceTimelineLayout';
import type { TraceRowActions } from './traceTimelineTypes';

const getEventIcon = (type: string): JSX.Element => {
  const iconProps = { fontSize: 'small' as const, sx: { fontSize: 16 } };
  const config = getEventIconConfig(type);
  if (config.Component) {
    const IconComponent = config.Component;
    return <IconComponent {...iconProps} color={config.color} />;
  }
  return <span style={{ fontSize: 16 }}>•</span>;
};

export interface TraceEventRowProps {
  event: TraceEvent;
  handleEventClick: TraceRowActions['handleEventClick'];
  formatDuration: TraceRowActions['formatDuration'];
}

export function TraceEventRow({ event, handleEventClick, formatDuration }: TraceEventRowProps) {
  const hasOutput = !!event.output;
  const isClickable = isEventClickable(event.type, hasOutput);

  return (
    <Box
      sx={{
        display: 'flex',
        alignItems: 'center',
        gap: 1,
        py: 0.5,
        borderLeft: '2px solid',
        borderColor: 'grey.300',
        pl: 2,
        ml: 1,
        position: 'relative',
        cursor: isClickable ? 'pointer' : 'default',
        '&:hover': {
          bgcolor: isClickable ? 'action.hover' : 'transparent',
          '& .row-open-icon': { opacity: 0.6 }
        }
      }}
      onClick={() => isClickable && handleEventClick(event)}
    >
      <Box sx={{ minWidth: 20, display: 'flex', alignItems: 'center' }}>
        {getEventIcon(event.type)}
      </Box>
      <Typography
        variant="body2"
        sx={{
          flex: 1,
          color: isClickable ? 'primary.main' : 'text.primary',
          textDecoration: isClickable ? 'underline dotted' : 'none',
          textUnderlineOffset: '3px'
        }}
      >
        {event.description}
      </Typography>
      <Typography variant="caption" sx={DURATION_COLUMN_SX}>
        {event.duration != null && event.duration >= MIN_ROW_DURATION_MS
          ? formatDuration(event.duration)
          : ''}
      </Typography>
      {/* Always rendered, hidden when the row does
          not open: dropping it from the tree let
          non-clickable rows reclaim its width, so
          their durations sat ~16px right of the
          clickable ones and the column looked
          ragged. visibility keeps the box. */}
      <ChevronRightIcon
        className="row-open-icon"
        sx={
          isClickable
            ? OPEN_ICON_SX
            : { ...OPEN_ICON_SX, visibility: 'hidden' }
        }
      />
    </Box>
  );
}
