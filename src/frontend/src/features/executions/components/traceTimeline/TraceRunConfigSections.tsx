import { Box, Card, CardContent, Chip, Paper, Stack, Typography } from '@mui/material';
import PersonIcon from '@mui/icons-material/Person';
import AssignmentIcon from '@mui/icons-material/Assignment';
import BuildIcon from '@mui/icons-material/Build';
import TargetIcon from '@mui/icons-material/TrackChanges';
import CheckCircleIcon from '@mui/icons-material/CheckCircle';
import type { RunConfigAgent, RunConfigTask } from '../../../../types/execution/trace';

// The agent and task sections of the Run Configuration dialog. The caller
// decides whether each section renders at all.

export function RunConfigAgentsSection({ agents }: { agents: RunConfigAgent[] }) {
  return (
    <Box sx={{ mb: 3 }}>
      <Typography variant="subtitle1" fontWeight="bold" sx={{ mb: 1, display: 'flex', alignItems: 'center', gap: 0.5 }}>
        <PersonIcon fontSize="small" color="primary" />
        Agents ({agents.length})
      </Typography>
      <Stack spacing={1.5}>
        {agents.map((agent, idx) => (
          <Card key={agent.id || idx} variant="outlined" sx={{ borderRadius: 2 }}>
            <CardContent sx={{ py: 1.5, '&:last-child': { pb: 1.5 } }}>
              <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, mb: 1 }}>
                <Chip label={agent.role} size="small" color="secondary" icon={<PersonIcon />} />
                {agent.delegation_enabled && (
                  <Chip label="Delegation" size="small" variant="outlined" color="info" />
                )}
                {agent.max_iter && (
                  <Chip label={`Max Iter: ${agent.max_iter}`} size="small" variant="outlined" />
                )}
                {agent.max_rpm && (
                  <Chip label={`Max RPM: ${agent.max_rpm}`} size="small" variant="outlined" />
                )}
              </Box>
              {agent.goal && (
                <Box sx={{ mb: 1 }}>
                  <Typography variant="caption" color="text.secondary" sx={{ display: 'flex', alignItems: 'center', gap: 0.5 }}>
                    <TargetIcon fontSize="inherit" /> Goal
                  </Typography>
                  <Typography variant="body2" sx={{ whiteSpace: 'pre-wrap' }}>
                    {agent.goal}
                  </Typography>
                </Box>
              )}
              {agent.backstory && (
                <Box sx={{ mb: 1 }}>
                  <Typography variant="caption" color="text.secondary">Backstory</Typography>
                  <Paper sx={{ p: 1, bgcolor: 'action.hover', borderRadius: 1 }}>
                    <Typography variant="body2" sx={{ whiteSpace: 'pre-wrap', fontSize: '0.8rem' }}>
                      {agent.backstory}
                    </Typography>
                  </Paper>
                </Box>
              )}
              {agent.tools_names && agent.tools_names.length > 0 && (
                <Box>
                  <Typography variant="caption" color="text.secondary" sx={{ display: 'flex', alignItems: 'center', gap: 0.5 }}>
                    <BuildIcon fontSize="inherit" /> Tools
                  </Typography>
                  <Box sx={{ display: 'flex', flexWrap: 'wrap', gap: 0.5, mt: 0.5 }}>
                    {agent.tools_names.map((tool, tIdx) => (
                      <Chip key={tIdx} label={tool} size="small" color="info" variant="outlined" icon={<BuildIcon />} />
                    ))}
                  </Box>
                </Box>
              )}
            </CardContent>
          </Card>
        ))}
      </Stack>
    </Box>
  );
}

export function RunConfigTasksSection({ tasks }: { tasks: RunConfigTask[] }) {
  return (
    <Box sx={{ mb: 3 }}>
      <Typography variant="subtitle1" fontWeight="bold" sx={{ mb: 1, display: 'flex', alignItems: 'center', gap: 0.5 }}>
        <AssignmentIcon fontSize="small" color="primary" />
        Tasks ({tasks.length})
      </Typography>
      <Stack spacing={1.5}>
        {tasks.map((task, idx) => (
          <Card key={task.id || idx} variant="outlined" sx={{ borderRadius: 2 }}>
            <CardContent sx={{ py: 1.5, '&:last-child': { pb: 1.5 } }}>
              <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, mb: 1, flexWrap: 'wrap' }}>
                <Chip label={`Task ${idx + 1}`} size="small" color="primary" icon={<AssignmentIcon />} />
                <Chip label={task.agent_role} size="small" color="secondary" variant="outlined" icon={<PersonIcon />} />
                {task.async_execution && (
                  <Chip label="Async" size="small" variant="outlined" color="warning" />
                )}
                {task.human_input && (
                  <Chip label="Human Input" size="small" variant="outlined" color="info" />
                )}
              </Box>
              <Box sx={{ mb: 1 }}>
                <Typography variant="caption" color="text.secondary" sx={{ display: 'flex', alignItems: 'center', gap: 0.5 }}>
                  <AssignmentIcon fontSize="inherit" /> Description
                </Typography>
                <Paper sx={{ p: 1, bgcolor: 'action.hover', borderRadius: 1 }}>
                  <Typography variant="body2" sx={{ whiteSpace: 'pre-wrap', fontSize: '0.8rem' }}>
                    {task.description}
                  </Typography>
                </Paper>
              </Box>
              {task.expected_output && (
                <Box sx={{ mb: 1 }}>
                  <Typography variant="caption" color="text.secondary" sx={{ display: 'flex', alignItems: 'center', gap: 0.5 }}>
                    <CheckCircleIcon fontSize="inherit" /> Expected Output
                  </Typography>
                  <Paper sx={{ p: 1, bgcolor: 'success.main', color: 'success.contrastText', borderRadius: 1, opacity: 0.9 }}>
                    <Typography variant="body2" sx={{ whiteSpace: 'pre-wrap', fontSize: '0.8rem' }}>
                      {task.expected_output}
                    </Typography>
                  </Paper>
                </Box>
              )}
              {task.tools_names && task.tools_names.length > 0 && (
                <Box>
                  <Typography variant="caption" color="text.secondary" sx={{ display: 'flex', alignItems: 'center', gap: 0.5 }}>
                    <BuildIcon fontSize="inherit" /> Tools
                  </Typography>
                  <Box sx={{ display: 'flex', flexWrap: 'wrap', gap: 0.5, mt: 0.5 }}>
                    {task.tools_names.map((tool, tIdx) => (
                      <Chip key={tIdx} label={tool} size="small" color="info" variant="outlined" icon={<BuildIcon />} />
                    ))}
                  </Box>
                </Box>
              )}
              {task.context && task.context.length > 0 && (
                <Box sx={{ mt: 0.5 }}>
                  <Typography variant="caption" color="text.secondary">Context Tasks</Typography>
                  <Box sx={{ display: 'flex', flexWrap: 'wrap', gap: 0.5, mt: 0.5 }}>
                    {task.context.map((ctxId, cIdx) => (
                      <Chip key={cIdx} label={ctxId} size="small" variant="outlined" />
                    ))}
                  </Box>
                </Box>
              )}
            </CardContent>
          </Card>
        ))}
      </Stack>
    </Box>
  );
}
