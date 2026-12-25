import React, { memo, useMemo, useState } from 'react';
import {
  Box,
  Typography,
  CircularProgress,
  Button,
  ToggleButton,
  ToggleButtonGroup,
} from '@mui/material';
import SummarizeIcon from '@mui/icons-material/Summarize';
import AccessTimeIcon from '@mui/icons-material/AccessTime';
import TimelineIcon from '@mui/icons-material/Timeline';
import TuneIcon from '@mui/icons-material/Tune';
import { TaskDescriptionDialog } from './TaskDescriptionDialog';
import { ProcessedTraces, RunConfig, SelectedTraceEvent, TimelineItem } from '../../../types/execution/trace';
import { buildRunSummaryItems, computeRunSummaryStats } from './traceTimeline/traceRunSummary';
import type { TraceRowActions } from './traceTimeline/traceTimelineTypes';
import { TraceSummaryView } from './traceTimeline/TraceSummaryView';
import { TraceTimelineView } from './traceTimeline/TraceTimelineView';
import { TraceRunConfigDialog } from './traceTimeline/TraceRunConfigDialog';
import { TraceEventDetailsDialog } from './traceTimeline/TraceEventDetailsDialog';


export interface TraceTimelineContentProps {
  processedTraces: ProcessedTraces | null;
  runConfig?: RunConfig;
  loading: boolean;
  error: string | null;
  viewMode: 'summary' | 'timeline';
  setViewMode: (mode: 'summary' | 'timeline') => void;
  expandedAgents: Set<number>;
  expandedTasks: Set<string>;
  toggleAgent: (index: number) => void;
  toggleTask: (taskKey: string) => void;
  selectedEvent: SelectedTraceEvent | null;
  setSelectedEvent: (event: SelectedTraceEvent | null) => void;
  handleEventClick: (event: SelectedTraceEvent) => void;
  selectedTaskDescription: {
    taskName: string;
    taskId?: string;
    fullDescription?: string;
    isLoading: boolean;
  } | null;
  setSelectedTaskDescription: (desc: {
    taskName: string;
    taskId?: string;
    fullDescription?: string;
    isLoading: boolean;
  } | null) => void;
  handleTaskDescriptionClick: (task: {
    taskName: string;
    taskId?: string;
    configTaskId?: string;
    fullDescription?: string;
  }, e?: React.MouseEvent) => void;
  formatDuration: (ms: number) => string;
  formatTimeDelta: (start: Date, timestamp: Date) => string;
  truncateTaskName: (name: string, maxLength?: number) => string;
}

// The trace timeline: a view-mode toggle with the Run Config entry point, the
// run summary strip, and the summary or timeline body. The row-level pieces
// live in ./traceTimeline/.
const TraceTimelineContent = memo<TraceTimelineContentProps>(({
  processedTraces,
  runConfig: runConfigProp,
  loading,
  error,
  viewMode,
  setViewMode,
  expandedAgents,
  expandedTasks,
  toggleAgent,
  toggleTask,
  selectedEvent,
  setSelectedEvent,
  handleEventClick,
  selectedTaskDescription,
  setSelectedTaskDescription,
  handleTaskDescriptionClick,
  formatDuration,
  formatTimeDelta,
  truncateTaskName,
}) => {
  const [runConfigOpen, setRunConfigOpen] = useState(false);

  // Use runConfig from prop or from processedTraces
  const runConfig = runConfigProp ?? processedTraces?.runConfig;

  // Render order for the timeline. `processTraces` always supplies this, but the
  // component also accepts a hand-built ProcessedTraces (tests, and any caller
  // that only fills in `agents`) — fall back to the pre-spine flat agent list
  // rather than rendering an empty timeline.
  const timelineItems: TimelineItem[] = useMemo(() => {
    if (!processedTraces) return [];
    if (processedTraces.timelineItems) return processedTraces.timelineItems;
    return processedTraces.agents.map((_, agentIdx) => ({
      kind: 'agent' as const, agentIdx, nested: false,
    }));
  }, [processedTraces]);

  const summaryStats = useMemo(() => computeRunSummaryStats(processedTraces), [processedTraces]);

  const summaryItems = useMemo(
    () => buildRunSummaryItems(summaryStats, formatDuration),
    [summaryStats, formatDuration]
  );

  const rowActions: TraceRowActions = {
    formatDuration,
    formatTimeDelta,
    truncateTaskName,
    handleTaskDescriptionClick,
    handleEventClick,
  };

  return (
    <Box sx={{ contain: 'content' }}>
      {/* View mode toggle + Run Config button */}
      <Box sx={{ px: 2, pt: 2, pb: 1, display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
        <ToggleButtonGroup
          value={viewMode}
          exclusive
          onChange={(_, newMode) => newMode && setViewMode(newMode)}
          size="small"
        >
          <ToggleButton value="summary">
            <SummarizeIcon fontSize="small" sx={{ mr: 0.5 }} />
            Summary
          </ToggleButton>
          <ToggleButton value="timeline">
            <TimelineIcon fontSize="small" sx={{ mr: 0.5 }} />
            Timeline
          </ToggleButton>
        </ToggleButtonGroup>
        {runConfig && (
          <Button
            variant="outlined"
            size="small"
            startIcon={<TuneIcon />}
            onClick={() => setRunConfigOpen(true)}
            sx={{ textTransform: 'none', fontWeight: 500 }}
          >
            Run Config
          </Button>
        )}
      </Box>

      {/* Compact run summary strip */}
      {summaryItems.length > 0 && (
        <Box
          sx={{
            mx: 2,
            mt: 0.5,
            px: 1.5,
            py: 0.75,
            bgcolor: 'action.hover',
            borderRadius: 1,
            display: 'flex',
            alignItems: 'center',
            gap: 0.75,
          }}
        >
          <AccessTimeIcon sx={{ fontSize: 14, color: 'text.secondary' }} />
          <Typography variant="caption" color="text.secondary" sx={{ lineHeight: 1.4 }}>
            {summaryItems.join(' · ')}
          </Typography>
        </Box>
      )}

      {/* Content area */}
      <Box sx={{ p: 0 }}>
        {loading ? (
          <Box display="flex" justifyContent="center" alignItems="center" minHeight="400px">
            <CircularProgress />
          </Box>
        ) : error ? (
          <Box sx={{ p: 3, textAlign: 'center' }}>
            <Typography color="error">{error}</Typography>
          </Box>
        ) : processedTraces && processedTraces.agents.length > 0 ? (
          <Box sx={{ p: 2 }}>
            {viewMode === 'summary' && (
              <TraceSummaryView processedTraces={processedTraces} actions={rowActions} />
            )}
            {viewMode === 'timeline' && (
              <TraceTimelineView
                processedTraces={processedTraces}
                timelineItems={timelineItems}
                expandedAgents={expandedAgents}
                expandedTasks={expandedTasks}
                toggleAgent={toggleAgent}
                toggleTask={toggleTask}
                actions={rowActions}
              />
            )}
          </Box>
        ) : (
          <Box sx={{ p: 3, textAlign: 'center' }}>
            <Typography>No trace data available</Typography>
          </Box>
        )}
      </Box>

      <TraceRunConfigDialog
        open={runConfigOpen}
        onClose={() => setRunConfigOpen(false)}
        runConfig={runConfig}
      />

      <TaskDescriptionDialog
        value={selectedTaskDescription}
        onClose={() => setSelectedTaskDescription(null)}
      />

      <TraceEventDetailsDialog
        selectedEvent={selectedEvent}
        setSelectedEvent={setSelectedEvent}
        formatDuration={formatDuration}
      />
    </Box>
  );
});

TraceTimelineContent.displayName = 'TraceTimelineContent';

export default TraceTimelineContent;
