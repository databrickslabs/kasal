import { Box, Chip, Collapse, IconButton, Paper, Typography } from '@mui/material';
import ExpandMoreIcon from '@mui/icons-material/ExpandMore';
import ExpandLessIcon from '@mui/icons-material/ExpandLess';
import AccessTimeIcon from '@mui/icons-material/AccessTime';
import { TraceTaskRow } from './TraceTaskRow';
import type { GroupedTrace } from '../../../../types/execution/trace';
import type { TraceRowActions } from './traceTimelineTypes';

export interface TraceAgentCardProps {
  agent: GroupedTrace;
  agentIdx: number;
  // Indent for an agent nested under a crew banner; null when not nested.
  nestedIndent: number | null;
  expandedAgents: Set<number>;
  expandedTasks: Set<string>;
  toggleAgent: (index: number) => void;
  toggleTask: (taskKey: string) => void;
  globalStart?: Date;
  actions: TraceRowActions;
}

export function TraceAgentCard({
  agent,
  agentIdx,
  nestedIndent,
  expandedAgents,
  expandedTasks,
  toggleAgent,
  toggleTask,
  globalStart,
  actions,
}: TraceAgentCardProps) {
  const { formatDuration } = actions;
  const agentExpanded = expandedAgents.has(agentIdx);

  return (
    <Paper sx={{ mb: 2, overflow: 'hidden', ...(nestedIndent !== null ? { ml: nestedIndent } : {}) }}>
      <Box
        sx={{
          p: 2,
          bgcolor: 'grey.100',
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',
          cursor: 'pointer',
          '&:hover': { bgcolor: 'grey.200' }
        }}
        onClick={() => toggleAgent(agentIdx)}
      >
        <Box sx={{ display: 'flex', alignItems: 'center', gap: 2 }}>
          <IconButton size="small">
            {agentExpanded ? <ExpandLessIcon /> : <ExpandMoreIcon />}
          </IconButton>
          <Typography variant="subtitle1" fontWeight="bold">
            {agent.agent}
          </Typography>
          <Chip
            size="small"
            label={formatDuration(agent.duration)}
            icon={<AccessTimeIcon />}
          />
        </Box>
        {/* A task-less light/chat run has a single "unassigned"
            bucket — don't frame it as a crew task. */}
        {!(agent.tasks.length === 1 && agent.tasks[0].unassigned) && (
          <Typography variant="body2" color="text.secondary">
            {agent.tasks.length} task{agent.tasks.length !== 1 ? 's' : ''}
          </Typography>
        )}
      </Box>

      <Collapse in={agentExpanded}>
        <Box sx={{ pl: 6, pr: 2, py: 1 }}>
          {agent.tasks.map((task, taskIdx) => {
            const taskKey = `${agentIdx}-${taskIdx}`;
            return (
              <TraceTaskRow
                key={taskIdx}
                task={task}
                expanded={expandedTasks.has(taskKey)}
                onToggle={() => toggleTask(taskKey)}
                globalStart={globalStart}
                actions={actions}
              />
            );
          })}
        </Box>
      </Collapse>
    </Paper>
  );
}
