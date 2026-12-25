import { Box, Chip, Typography } from '@mui/material';
import PlayCircleIcon from '@mui/icons-material/PlayCircle';
import CheckCircleIcon from '@mui/icons-material/CheckCircle';
import type { ProcessedTraces, TimelineItem } from '../../../../types/execution/trace';
import { CREW_ROW_INDENT } from './traceTimelineLayout';
import type { TraceRowActions } from './traceTimelineTypes';
import { TraceSpineRow } from './TraceSpineRows';
import { TraceAgentCard } from './TraceAgentCard';

export interface TraceTimelineViewProps {
  processedTraces: ProcessedTraces;
  timelineItems: TimelineItem[];
  expandedAgents: Set<number>;
  expandedTasks: Set<string>;
  toggleAgent: (index: number) => void;
  toggleTask: (taskKey: string) => void;
  actions: TraceRowActions;
}

// The timeline view: global start events, then the crew spine (crews, their
// agent cards and checkpoint rows in render order), then global end events.
export function TraceTimelineView({
  processedTraces,
  timelineItems,
  expandedAgents,
  expandedTasks,
  toggleAgent,
  toggleTask,
  actions,
}: TraceTimelineViewProps) {
  // Depth is RELATIVE to what is actually above a row. A flow run nests crews
  // under FLOW STARTED; a plain crew run has no flow row, so its crew header is
  // itself the root and must not be indented under nothing.
  const crewIndent = processedTraces.globalEvents.start.length > 0 ? CREW_ROW_INDENT : 0;
  const nestedAgentIndent = crewIndent + CREW_ROW_INDENT;

  return (
    <>
      {/* Global Start Events */}
      {processedTraces.globalEvents.start.map((event, idx) => (
        <Box key={idx} sx={{ mb: 2, display: 'flex', alignItems: 'center', gap: 1 }}>
          <PlayCircleIcon color="primary" />
          <Typography variant="body2" color="text.secondary">
            {event.event_type.replace(/_/g, ' ').toUpperCase()}
          </Typography>
          <Typography variant="caption" color="text.secondary">
            {new Date(event.created_at).toLocaleTimeString()}
          </Typography>
        </Box>
      ))}

      {/* Crew spine: FLOW STARTED > (CREW STARTED > agents > CREW COMPLETED) x N.
          One ordered stream rather than a nested tree — depth is carried by
          `nested`, which indents a crew's agents under its banner. */}
      {timelineItems.map((item, itemIdx) => {
        if (item.kind === 'agent') {
          const agent = processedTraces.agents[item.agentIdx];
          if (!agent) return null;
          return (
            <TraceAgentCard
              key={item.agentIdx}
              agent={agent}
              agentIdx={item.agentIdx}
              nestedIndent={item.nested ? nestedAgentIndent : null}
              expandedAgents={expandedAgents}
              expandedTasks={expandedTasks}
              toggleAgent={toggleAgent}
              toggleTask={toggleTask}
              globalStart={processedTraces.globalStart}
              actions={actions}
            />
          );
        }
        return (
          <TraceSpineRow
            key={`${item.kind}-${itemIdx}`}
            item={item}
            itemIdx={itemIdx}
            indent={crewIndent}
          />
        );
      })}

      {/* Global End Events */}
      {processedTraces.globalEvents.end.map((event, idx) => (
        <Box key={idx} sx={{ mt: 2 }}>
          <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
            <CheckCircleIcon color="success" />
            <Typography variant="body2" color="text.secondary">
              {event.event_type.replace(/_/g, ' ').toUpperCase()}
            </Typography>
            <Typography variant="caption" color="text.secondary">
              {new Date(event.created_at).toLocaleTimeString()}
            </Typography>
            {processedTraces.totalDuration && (
              <Chip
                size="small"
                label={`Total: ${actions.formatDuration(processedTraces.totalDuration)}`}
                color="primary"
              />
            )}
          </Box>
        </Box>
      ))}
    </>
  );
}
