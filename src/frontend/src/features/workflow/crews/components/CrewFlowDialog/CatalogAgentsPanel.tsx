import { Alert, Box, Button, CircularProgress, Divider, IconButton, List, ListItemButton, ListItemIcon, ListItemText, Tooltip } from '@mui/material';
import DeleteIcon from '@mui/icons-material/Delete';
import GroupIcon from '@mui/icons-material/Group';
import TabPanel from './CatalogTabPanel';
import type { CatalogController } from './hooks/useCatalogController';

/** The Agents tab: select agents to place on the canvas, or delete them. */
export default function CatalogAgentsPanel({ vm, showOnlyTab }: { vm: CatalogController; showOnlyTab?: number }) {
  return (
    <TabPanel value={vm.tabValue} index={1}>
      {showOnlyTab === undefined && (
        <Alert severity="info" sx={{ mb: 2 }}>
          Loading agents will add them to the current tab
        </Alert>
      )}
      <Box sx={{ mb: 2, display: 'flex', gap: 1, flexWrap: 'wrap' }}>
        <Button
          variant="outlined"
          onClick={vm.handleSelectAllAgents}
        >
          {vm.selectedAgents.length === vm.agents.length ? 'Deselect All' : 'Select All'}
        </Button>
        <Button
          variant="contained"
          onClick={vm.handlePlaceAgents}
          disabled={vm.selectedAgents.length === 0}
        >
          Place Agents ({vm.selectedAgents.length})
        </Button>
        <Button
          variant="outlined"
          color="error"
          onClick={vm.handleDeleteAllAgents}
          disabled={vm.agents.length === 0 || vm.loading}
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
      ) : vm.agents.length === 0 ? (
        <Alert severity="info">
          No agents found. Create agents to use in your crews.
        </Alert>
      ) : (
        <List sx={{ maxHeight: '50vh', overflow: 'auto' }}>
          {vm.agents
            .filter(agent => {
              if (vm.searchQuery) {
                return agent.name.toLowerCase().includes(vm.searchQuery.toLowerCase()) ||
                       agent.role.toLowerCase().includes(vm.searchQuery.toLowerCase());
              }
              return true;
            })
            .map((agent) => (
              <ListItemButton
                key={agent.id}
                onClick={() => vm.handleAgentToggle(agent)}
                selected={vm.selectedAgents.some(a => a.id === agent.id)}
              >
                <ListItemIcon>
                  <GroupIcon />
                </ListItemIcon>
                <ListItemText
                  primary={agent.name}
                  secondary={`${agent.role} - LLM: ${agent.llm}`}
                />
                <Tooltip title="Delete Agent">
                  <IconButton
                    onClick={(e) => vm.handleDeleteAgent(e, agent.id || '')}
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
