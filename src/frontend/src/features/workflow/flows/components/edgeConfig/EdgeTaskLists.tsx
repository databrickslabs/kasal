import React from 'react';
import { Alert, Box, FormLabel, Typography } from '@mui/material';
import type { AggregatedSourceTasks, EdgeTask } from './edgeConfigTypes';
import type { EdgeEndpoints } from './edgeConfigModel';

const LIST_BOX_SX = {
  maxHeight: '180px',
  overflowY: 'auto',
  border: '1px solid',
  borderColor: 'divider',
  borderRadius: 1,
  p: 1.5
} as const;

const TaskBullets: React.FC<{ tasks: EdgeTask[] }> = ({ tasks }) => (
  <>
    {tasks.map((task) => (
      <Typography key={task.id} variant="body2" sx={{ fontSize: '0.8rem', lineHeight: 1.6 }}>
        • {task.name}
      </Typography>
    ))}
  </>
);

interface TaskListPanelProps {
  title: string;
  caption: React.ReactNode;
  empty: boolean;
  children: React.ReactNode;
}

const TaskListPanel: React.FC<TaskListPanelProps> = ({ title, caption, empty, children }) => (
  <Box>
    <FormLabel component="legend" sx={{ fontSize: '0.875rem', fontWeight: 600, mb: 0.5 }}>
      {title}
    </FormLabel>
    <Typography variant="caption" color="text.secondary" sx={{ mb: 1, display: 'block', fontSize: '0.75rem' }}>
      {caption}
    </Typography>
    {empty ? (
      <Alert severity="warning" sx={{ fontSize: '0.75rem', py: 0.5 }}>
        No tasks available
      </Alert>
    ) : (
      <Box sx={LIST_BOX_SX}>{children}</Box>
    )}
  </Box>
);

// Multiple source crews — group the read-only list by crew name
const GroupedSourceTasks: React.FC<{ groups: AggregatedSourceTasks[] }> = ({ groups }) => (
  <>
    {groups.map((group) => (
      <Box key={group.crewName} sx={{ mb: 1.5 }}>
        <Typography
          variant="caption"
          sx={{ color: 'text.primary', fontWeight: 600, fontSize: '0.7rem', display: 'block', mb: 0.5 }}
        >
          {group.crewName}
        </Typography>
        <TaskBullets tasks={group.tasks} />
      </Box>
    ))}
  </>
);

const sourceCaption = (aggregatedSourceTasks: AggregatedSourceTasks[], endpoints: EdgeEndpoints): string =>
  aggregatedSourceTasks.length > 1
    ? `From ${aggregatedSourceTasks.map(g => g.crewName).join(', ')}`
    : `From ${endpoints.sourceNode?.data?.crewName || aggregatedSourceTasks[0]?.crewName || 'source crew'}`;

interface EdgeTaskListsProps {
  aggregatedSourceTasks: AggregatedSourceTasks[];
  endpoints: EdgeEndpoints;
}

/** Read-only lists of the tasks this connection listens to and runs. */
const EdgeTaskLists: React.FC<EdgeTaskListsProps> = ({ aggregatedSourceTasks, endpoints }) => (
  <Box sx={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 220px), 1fr))', gap: 2 }}>
    <TaskListPanel
      title="Source Tasks (Listen To)"
      caption={sourceCaption(aggregatedSourceTasks, endpoints)}
      empty={endpoints.allSourceTasks.length === 0}
    >
      {aggregatedSourceTasks.length > 1
        ? <GroupedSourceTasks groups={aggregatedSourceTasks} />
        : <TaskBullets tasks={endpoints.allSourceTasks} />}
    </TaskListPanel>
    <TaskListPanel
      title="Target Tasks (Execute)"
      caption={<>From {endpoints.targetNode?.data?.crewName || 'target crew'}</>}
      empty={endpoints.targetTasks.length === 0}
    >
      <TaskBullets tasks={endpoints.targetTasks} />
    </TaskListPanel>
  </Box>
);

export default EdgeTaskLists;
