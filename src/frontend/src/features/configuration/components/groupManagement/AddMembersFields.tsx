import React from 'react';
import { Alert, Autocomplete, DialogContent, FormControl, Grid, InputLabel, MenuItem, Paper, Select, TextField, Typography, Box } from '@mui/material';
import { AdminPanelSettings as AdminIcon, Edit as EditIcon, Person as PersonIcon } from '@mui/icons-material';
import type { TeamspaceAdminProps } from './teamspaceScreenTypes';
import { getRoleDescription } from './groupManagementModel';
import { getRoleIcon } from './groupRoleIcon';

/** Email chips with suggestions from the user list; free text is allowed. */
export function MemberEmailField({ state }: Pick<TeamspaceAdminProps, 'state'>) {
  const {
    loadingUsers, availableUsers, groupUsers, selectedUserEmails, setSelectedUserEmails,
    memberEmailInput, setMemberEmailInput, invalidMemberEmail,
  } = state;
  return (
    <Autocomplete
      multiple
      freeSolo
      filterSelectedOptions
      loading={loadingUsers}
      options={availableUsers
        .filter(user => !groupUsers.some(member => member.email === user.email))
        .map(user => user.email)}
      value={selectedUserEmails}
      inputValue={memberEmailInput}
      onInputChange={(_, value) => setMemberEmailInput(value)}
      onChange={(_, values) => setSelectedUserEmails(Array.from(new Set(values.map(email => email.trim()))))}
      renderInput={params => (
        <TextField
          {...params}
          label="Email addresses"
          placeholder="Select a user or type an email"
          error={invalidMemberEmail}
          helperText={invalidMemberEmail
            ? 'Enter a valid email address.'
            : 'Press Enter to add another address. Members still need access to the Databricks app.'}
        />
      )}
    />
  );
}

/** Role select with a description per role. */
export function MemberRoleField({ state }: Pick<TeamspaceAdminProps, 'state'>) {
  const { newUserAssignment, setNewUserAssignment } = state;
  return (
    <FormControl fullWidth required>
      <InputLabel>Role & Permissions</InputLabel>
      <Select
        value={newUserAssignment.role}
        label="Role & Permissions"
        onChange={(e) => setNewUserAssignment({ ...newUserAssignment, role: e.target.value as 'admin' | 'editor' | 'operator' })}
        startAdornment={getRoleIcon(newUserAssignment.role)}
      >
        <MenuItem value="operator">
          <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, width: '100%' }}>
            <PersonIcon fontSize="small" />
            <Box>
              <Typography variant="body2" fontWeight="medium">Operator</Typography>
              <Typography variant="caption" color="text.secondary">Execute workflows and monitor execution</Typography>
            </Box>
          </Box>
        </MenuItem>
        <MenuItem value="editor">
          <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, width: '100%' }}>
            <EditIcon fontSize="small" />
            <Box>
              <Typography variant="body2" fontWeight="medium">Editor</Typography>
              <Typography variant="caption" color="text.secondary">Build and modify AI agent workflows</Typography>
            </Box>
          </Box>
        </MenuItem>
        <MenuItem value="admin">
          <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, width: '100%' }}>
            <AdminIcon fontSize="small" />
            <Box>
              <Typography variant="body2" fontWeight="medium">Admin</Typography>
              <Typography variant="caption" color="text.secondary">Full system control and configuration</Typography>
            </Box>
          </Box>
        </MenuItem>
      </Select>
    </FormControl>
  );
}

/** Body of the add-members dialog: intro, email and role fields, role summary. */
export function AddMembersFields({ state }: Pick<TeamspaceAdminProps, 'state'>) {
  const { newUserAssignment } = state;
  return (
    <DialogContent>
      <Alert severity="info" sx={{ mb: 3, mt: 1 }}>
        Team members will gain access to this teamspace&apos;s data and workflows based on their role.
      </Alert>

      <Typography variant="body2" color="text.secondary" sx={{ mb: 3 }}>
        Add members by email, even before they first open Kasal. They will see
        this teamspace when they sign in with that address.
      </Typography>

      <Grid container spacing={3}>
        <Grid item xs={12}>
          <MemberEmailField state={state} />
        </Grid>
        <Grid item xs={12}>
          <MemberRoleField state={state} />
        </Grid>
      </Grid>

      {/* Role Description */}
      <Paper sx={{ p: 2, mt: 2, bgcolor: 'grey.50' }}>
        <Typography variant="subtitle2" color="primary" gutterBottom>
          Selected Role: {newUserAssignment.role.charAt(0).toUpperCase() + newUserAssignment.role.slice(1)}
        </Typography>
        <Typography variant="body2" color="text.secondary">
          {getRoleDescription(newUserAssignment.role)}
        </Typography>
      </Paper>
    </DialogContent>
  );
}
