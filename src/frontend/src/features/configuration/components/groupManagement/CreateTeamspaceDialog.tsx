import React from 'react';
import { Alert, Avatar, Box, Button, Checkbox, Dialog, DialogActions, DialogContent, DialogTitle, FormControl, FormControlLabel, Grid, InputLabel, MenuItem, Select, TextField, Typography } from '@mui/material';
import { Add as AddIcon, Group as GroupIcon, Workspaces as WorkspacesIcon } from '@mui/icons-material';
import type { TeamspaceAdminProps } from './teamspaceScreenTypes';

/** Source picker (system admins) and the copy options shown when duplicating. */
function DuplicateSourceFields({ state, actions, isSystemAdmin }: TeamspaceAdminProps) {
  const { groups, duplicateSourceId, includeMembers, setIncludeMembers, loading } = state;
  const { chooseDuplicateSource, isPersonalGroup } = actions;
  return (
    <>
      {isSystemAdmin && groups.length > 0 && (
        <Grid item xs={12}>
          <FormControl fullWidth>
            <InputLabel id="teamspace-source-label">Start from</InputLabel>
            <Select labelId="teamspace-source-label" label="Start from" value={duplicateSourceId}
              disabled={loading} onChange={(event) => chooseDuplicateSource(event.target.value)}>
              <MenuItem value="">Empty teamspace</MenuItem>
              {groups.filter(group => !isPersonalGroup(group)).map(group => (
                <MenuItem key={group.id} value={group.id}>Duplicate {group.name}</MenuItem>
              ))}
            </Select>
          </FormControl>
        </Grid>
      )}
      {duplicateSourceId && (
        <Grid item xs={12}>
          <Typography variant="body2" sx={{ mb: 1 }}>
            Copies tools, connections, saved credentials, models, prompts, skills, UI and memory settings.
            Connections continue to use the same external resources. Saved agents, workflows, schedules,
            conversations and past runs are not copied.
          </Typography>
          <FormControlLabel control={<Checkbox checked={includeMembers} disabled={loading}
            onChange={(_event, checked) => setIncludeMembers(checked)} />}
            label="Copy members and their roles and permissions" />
        </Grid>
      )}
    </>
  );
}

/** Name and description fields of the create/duplicate form. */
function TeamspaceNameFields({ state }: Pick<TeamspaceAdminProps, 'state'>) {
  const { duplicateSourceId, newGroup, setNewGroup, loading } = state;
  return (
    <>
      <Grid item xs={12}>
        <TextField
          fullWidth
          label="Teamspace Name"
          disabled={loading}
          inputProps={{ maxLength: duplicateSourceId ? 80 : 255 }}
          value={newGroup.name}
          onChange={(e) => setNewGroup({ ...newGroup, name: e.target.value })}
          placeholder="e.g., Product Team, Marketing, Engineering"
          required
          InputProps={{
            startAdornment: <GroupIcon sx={{ mr: 1, color: 'text.secondary' }} />
          }}
        />
      </Grid>
      <Grid item xs={12}>
        <TextField
          fullWidth
          label="Description (Optional)"
          disabled={loading}
          inputProps={{ maxLength: duplicateSourceId ? 500 : 1000 }}
          value={newGroup.description}
          onChange={(e) => setNewGroup({ ...newGroup, description: e.target.value })}
          multiline
          rows={3}
          placeholder="Describe the purpose of this teamspace..."
          helperText="Help others understand this teamspace's purpose"
        />
      </Grid>
    </>
  );
}

/** Create or duplicate a teamspace. */
export function CreateTeamspaceDialog({ state, actions, isSystemAdmin }: TeamspaceAdminProps) {
  const { createDialogOpen, setCreateDialogOpen, duplicateSourceId, newGroup, loading } = state;
  const { handleCreateGroup } = actions;
  return (
    <Dialog
      open={createDialogOpen}
      onClose={loading ? undefined : () => setCreateDialogOpen(false)}
      maxWidth="md"
      fullWidth
      PaperProps={{
        sx: { borderRadius: 2 }
      }}
    >
      <DialogTitle>
        <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
          <Avatar sx={{ bgcolor: 'primary.main' }}>
            <WorkspacesIcon />
          </Avatar>
          <Box>
            <Typography variant="h6">{duplicateSourceId ? 'Duplicate Teamspace' : 'Create New Teamspace'}</Typography>
            <Typography variant="body2" color="text.secondary">
              Set up a collaborative teamspace for your team
            </Typography>
          </Box>
        </Box>
      </DialogTitle>
      <DialogContent>
        <Alert severity="info" sx={{ mb: 3, mt: 1 }}>
          Teamspaces provide secure, isolated environments for teams. Members can belong to multiple teamspaces.
        </Alert>

        <Grid container spacing={3}>
          <DuplicateSourceFields state={state} actions={actions} isSystemAdmin={isSystemAdmin} />
          <TeamspaceNameFields state={state} />
        </Grid>
      </DialogContent>
      <DialogActions sx={{ p: 2.5, gap: 1 }}>
        <Button
          onClick={() => setCreateDialogOpen(false)}
          variant="outlined"
          disabled={loading}
        >
          Cancel
        </Button>
        <Button
          onClick={handleCreateGroup}
          variant="contained"
          disabled={loading || !newGroup.name.trim()}
          startIcon={loading ? undefined : <AddIcon />}
        >
          {loading ? 'Creating...' : duplicateSourceId ? 'Duplicate Teamspace' : 'Create Teamspace'}
        </Button>
      </DialogActions>
    </Dialog>
  );
}
