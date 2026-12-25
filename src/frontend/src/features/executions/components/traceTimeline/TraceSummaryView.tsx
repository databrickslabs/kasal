import { Box, Chip, Divider, Paper, Stack, Tooltip, Typography } from '@mui/material';
import AssignmentIcon from '@mui/icons-material/Assignment';
import PersonIcon from '@mui/icons-material/Person';
import AccessTimeIcon from '@mui/icons-material/AccessTime';
import PaginatedOutput from '../../../../shared/ui/PaginatedOutput';
import type { ProcessedTraces } from '../../../../types/execution/trace';
import type { TraceRowActions } from './traceTimelineTypes';

export interface TraceSummaryViewProps {
  processedTraces: ProcessedTraces;
  actions: Pick<TraceRowActions, 'formatDuration' | 'handleTaskDescriptionClick'>;
}

// The summary view: one card per agent, with each task's title, duration and
// captured output.
export function TraceSummaryView({ processedTraces, actions }: TraceSummaryViewProps) {
  const { formatDuration, handleTaskDescriptionClick } = actions;

  return (
    <Stack spacing={2}>
      {processedTraces.totalDuration && (
        <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, mb: 1 }}>
          <AccessTimeIcon fontSize="small" color="action" />
          <Typography variant="body2" color="text.secondary">
            Total Duration: {formatDuration(processedTraces.totalDuration)}
          </Typography>
        </Box>
      )}
      {processedTraces.agents.map((agent, agentIdx) => (
        <Paper key={agentIdx} variant="outlined" sx={{ overflow: 'hidden' }}>
          <Box
            sx={{
              p: 2,
              bgcolor: 'primary.50',
              borderBottom: '1px solid',
              borderColor: 'divider',
              display: 'flex',
              alignItems: 'center',
              justifyContent: 'space-between',
            }}
          >
            <Box sx={{ display: 'flex', alignItems: 'center', gap: 1.5 }}>
              <PersonIcon color="primary" />
              <Typography variant="subtitle1" fontWeight="bold">
                {agent.agent}
              </Typography>
              {/* A task-less light/chat run has a single "unassigned"
                  bucket — don't frame it as a crew task. */}
              {!(agent.tasks.length === 1 && agent.tasks[0].unassigned) && (
                <Chip
                  size="small"
                  label={`${agent.tasks.length} task${agent.tasks.length !== 1 ? 's' : ''}`}
                  variant="outlined"
                />
              )}
            </Box>
            <Chip
              size="small"
              icon={<AccessTimeIcon />}
              label={formatDuration(agent.duration)}
              color="default"
            />
          </Box>
          <Stack spacing={0} divider={<Divider />}>
            {agent.tasks.map((task, taskIdx) => {
              const completionEvent = task.events.find(
                (e) => e.type === 'task_complete' || e.type === 'task_completed'
              );
              const taskOutput = completionEvent?.output
                || [...task.events].reverse().find((e) => e.output)?.output;
              return (
                <Box key={taskIdx} sx={{ p: 2 }}>
                  <Box sx={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', mb: 1 }}>
                    <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, minWidth: 0, flex: 1 }}>
                      <AssignmentIcon fontSize="small" color="action" />
                      <Tooltip title="Click to view full description" arrow placement="top">
                        <Typography
                          variant="subtitle2"
                          fontWeight="medium"
                          onClick={(e) => handleTaskDescriptionClick(task, e)}
                          sx={{
                            wordBreak: 'break-word',
                            // Descriptions run long — clamp the card
                            // title to two lines and keep the whole
                            // text one click away in the dialog.
                            display: '-webkit-box',
                            WebkitLineClamp: 2,
                            WebkitBoxOrient: 'vertical',
                            overflow: 'hidden',
                            cursor: 'pointer',
                            '&:hover': { color: 'primary.main', textDecoration: 'underline' },
                          }}
                        >
                          {task.taskName}
                        </Typography>
                      </Tooltip>
                    </Box>
                    <Chip
                      size="small"
                      label={formatDuration(task.duration)}
                      sx={{ ml: 1, flexShrink: 0 }}
                    />
                  </Box>
                  {taskOutput ? (
                    <Box sx={{ mt: 1 }}>
                      <PaginatedOutput
                        content={taskOutput}
                        pageSize={10000}
                        enableMarkdown={true}
                        showCopyButton={true}
                        maxHeight="300px"
                        eventType="task_complete"
                      />
                    </Box>
                  ) : (
                    <Typography variant="body2" color="text.secondary" sx={{ fontStyle: 'italic', mt: 0.5 }}>
                      No output captured
                    </Typography>
                  )}
                </Box>
              );
            })}
          </Stack>
        </Paper>
      ))}
    </Stack>
  );
}
