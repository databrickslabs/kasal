import { Alert, Box, Button, CircularProgress, Divider, IconButton, List, ListItemButton, ListItemIcon, ListItemText, Tooltip } from '@mui/material';
import AssignmentIcon from '@mui/icons-material/Assignment';
import DeleteIcon from '@mui/icons-material/Delete';
import TabPanel from './CatalogTabPanel';
import type { CatalogController } from './hooks/useCatalogController';

/** The Tasks tab: select tasks to place on the canvas, or delete them. */
export default function CatalogTasksPanel({ vm, showOnlyTab }: { vm: CatalogController; showOnlyTab?: number }) {
  return (
    <TabPanel value={vm.tabValue} index={2}>
      {showOnlyTab === undefined && (
        <Alert severity="info" sx={{ mb: 2 }}>
          Loading tasks will add them to the current tab
        </Alert>
      )}
      <Box sx={{ mb: 2, display: 'flex', gap: 1, flexWrap: 'wrap' }}>
        <Button
          variant="outlined"
          onClick={vm.handleSelectAllTasks}
        >
          {vm.selectedTasks.length === vm.tasks.length ? 'Deselect All' : 'Select All'}
        </Button>
        <Button
          variant="contained"
          onClick={vm.handlePlaceTasks}
          disabled={vm.selectedTasks.length === 0}
        >
          Place Tasks ({vm.selectedTasks.length})
        </Button>
        <Button
          variant="outlined"
          color="error"
          onClick={vm.handleDeleteAllTasks}
          disabled={vm.tasks.length === 0 || vm.loading}
          startIcon={<DeleteIcon />}
        >
          Delete All
        </Button>

      </Box>
      <Divider sx={{ my: 2 }} />
      {vm.loading ? (
        <Box sx={{ display: 'flex', justifyContent: 'center', p: 4 }}>
          <CircularProgress />
        </Box>
      ) : vm.tasks.length === 0 ? (
        <Alert severity="info">
          No tasks found. Create tasks to use in your crews.
        </Alert>
      ) : (
        <List sx={{ maxHeight: '50vh', overflow: 'auto' }}>
          {vm.tasks
            .filter(task => {
              if (vm.searchQuery) {
                return task.name.toLowerCase().includes(vm.searchQuery.toLowerCase()) ||
                       task.description.toLowerCase().includes(vm.searchQuery.toLowerCase());
              }
              return true;
            })
            .map((task) => (
              <ListItemButton
                key={task.id}
                onClick={() => vm.handleTaskToggle(task)}
                selected={vm.selectedTasks.some(t => t.id === task.id)}
              >
                <ListItemIcon>
                  <AssignmentIcon />
                </ListItemIcon>
                <ListItemText
                  primary={task.name}
                  secondary={task.description}
                />
                <Tooltip title="Delete Task">
                  <IconButton
                    onClick={(e) => vm.handleDeleteTask(e, task.id)}
                    disabled={vm.loading}
                  >
                    <DeleteIcon />
                  </IconButton>
                </Tooltip>
              </ListItemButton>
            ))}
        </List>
      )}
    </TabPanel>
  );
}
