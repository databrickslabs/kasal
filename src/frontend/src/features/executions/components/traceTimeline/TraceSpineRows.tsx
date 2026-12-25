import { Box, Tooltip, Typography } from '@mui/material';
import HistoryIcon from '@mui/icons-material/History';
import SaveIcon from '@mui/icons-material/Save';
import PlayCircleIcon from '@mui/icons-material/PlayCircle';
import CheckCircleIcon from '@mui/icons-material/CheckCircle';
import type { SpineItem } from './traceTimelineTypes';

// Non-agent rows of the crew spine: a restored crew, checkpoint bookkeeping,
// and crew start/end banners. Each is one row; the timeline outline maps them.

export interface TraceSpineRowProps {
  item: SpineItem;
  itemIdx: number;
  // Indent for crew-level rows (see CREW_ROW_INDENT).
  indent: number;
}

function RestoredCrewRow({ item, itemIdx, indent }: { item: Extract<SpineItem, { kind: 'crew-restored' }>; itemIdx: number; indent: number }) {
  // A crew a resume RESTORED rather than ran. Sits on the spine at
  // crew level so the flow reads end to end, but is visibly not an
  // execution: no duration, no agents, and its own icon/colour.
  // Showing it as a normal crew would claim work that never
  // happened; omitting it made a resumed run look like a partial.
  return (
    <Box
      sx={{
        ml: indent,
        mt: itemIdx > 0 ? 2 : 0,
        mb: 1,
        display: 'flex',
        alignItems: 'center',
        gap: 1,
      }}
    >
      <HistoryIcon color="info" fontSize="small" />
      <Typography variant="body2" color="text.secondary">
        RESTORED FROM CHECKPOINT
      </Typography>
      {item.crewName && (
        <Typography variant="body2" fontWeight="bold">{item.crewName}</Typography>
      )}
      <Tooltip title="This crew was not re-run. Its output was reused from the checkpoint of the run this was resumed from.">
        <Typography variant="caption" color="text.secondary">
          (not re-run)
        </Typography>
      </Tooltip>
    </Box>
  );
}

function CheckpointSavedRow({ item, itemIdx, indent }: { item: Extract<SpineItem, { kind: 'checkpoint-saved' }>; itemIdx: number; indent: number }) {
  // The WRITE half of checkpointing. Deliberately muted — it is
  // bookkeeping the run depends on, not work the user asked for —
  // but present, because "no checkpoint was written" and "one was
  // written and ignored" are the two cases you most need to tell
  // apart when a resume does not pick up where it left off.
  return (
    <Box
      sx={{
        ml: indent,
        mt: itemIdx > 0 ? 1 : 0,
        mb: 1,
        display: 'flex',
        alignItems: 'center',
        gap: 1,
      }}
    >
      <SaveIcon
        color={item.failed ? 'error' : 'action'}
        fontSize="small"
      />
      <Typography variant="body2" color="text.secondary">
        {item.failed ? 'CHECKPOINT FAILED' : 'CHECKPOINT SAVED'}
      </Typography>
      {item.unit && (
        <Typography variant="body2" fontWeight="bold">{item.unit}</Typography>
      )}
      <Tooltip title={item.failed
        ? 'This checkpoint could not be written. The run continues, but it cannot be resumed from this point.'
        : 'State written so this run can be resumed from here.'}>
        <Typography variant="caption" color="text.secondary">
          {item.failed ? '(not resumable)' : '(resume point)'}
        </Typography>
      </Tooltip>
    </Box>
  );
}

function CrewBoundaryRow({ item, itemIdx, indent }: { item: Extract<SpineItem, { kind: 'crew-start' | 'crew-end' }>; itemIdx: number; indent: number }) {
  // A crew is a CHILD of the flow, so it sits one level in from the
  // FLOW STARTED / FLOW COMPLETED rows. Start and end are rendered
  // by the same branch so they cannot drift apart in level or style
  // — only the icon and label differ.
  const isStart = item.kind === 'crew-start';
  return (
    <Box
      sx={{
        ml: indent,
        mt: isStart && itemIdx > 0 ? 2 : 0,
        mb: 1,
        display: 'flex',
        alignItems: 'center',
        gap: 1,
      }}
    >
      {isStart
        ? <PlayCircleIcon color="primary" fontSize="small" />
        : <CheckCircleIcon color="success" fontSize="small" />}
      <Typography variant="body2" color="text.secondary">
        {item.trace.event_type.replace(/_/g, ' ').toUpperCase()}
      </Typography>
      {isStart && item.crewName && (
        <Typography variant="body2" fontWeight="bold">{item.crewName}</Typography>
      )}
      <Typography variant="caption" color="text.secondary">
        {new Date(item.trace.created_at).toLocaleTimeString()}
      </Typography>
    </Box>
  );
}

export function TraceSpineRow({ item, itemIdx, indent }: TraceSpineRowProps) {
  if (item.kind === 'crew-restored') {
    return <RestoredCrewRow item={item} itemIdx={itemIdx} indent={indent} />;
  }
  if (item.kind === 'checkpoint-saved') {
    return <CheckpointSavedRow item={item} itemIdx={itemIdx} indent={indent} />;
  }
  return <CrewBoundaryRow item={item} itemIdx={itemIdx} indent={indent} />;
}
