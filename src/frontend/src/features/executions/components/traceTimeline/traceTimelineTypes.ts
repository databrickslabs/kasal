import type { MouseEvent as ReactMouseEvent } from 'react';
import type {
  GroupedTrace,
  SelectedTraceEvent,
  TimelineItem,
} from '../../../../types/execution/trace';

export type TraceTask = GroupedTrace['tasks'][number];

// The timeline items that are not agent cards: the crew spine and checkpoint
// bookkeeping rows.
export type SpineItem = Exclude<TimelineItem, { kind: 'agent' }>;

// Row-level callbacks and formatters threaded through the timeline rows. The
// shapes mirror the TraceTimelineContent props they come from.
export interface TraceRowActions {
  formatDuration: (ms: number) => string;
  formatTimeDelta: (start: Date, timestamp: Date) => string;
  truncateTaskName: (name: string, maxLength?: number) => string;
  handleTaskDescriptionClick: (
    task: {
      taskName: string;
      taskId?: string;
      configTaskId?: string;
      fullDescription?: string;
    },
    e?: ReactMouseEvent
  ) => void;
  handleEventClick: (event: SelectedTraceEvent) => void;
}
