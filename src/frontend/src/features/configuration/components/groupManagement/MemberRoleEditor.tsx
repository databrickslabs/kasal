import React from 'react';
import { Box, Button, FormControl, MenuItem, Select } from '@mui/material';
import type { GroupUser } from '../../../../api/groups/GroupService';
import type { TeamspaceScreenProps } from './teamspaceScreenTypes';

/** Inline role picker with Save and Cancel, shown in place of the role chip. */
export function MemberRoleEditor({ user, state, actions }: TeamspaceScreenProps & { user: GroupUser }) {
  const { editingUserRole, setEditingUserRole, loading } = state;
  const { handleUpdateUserRole, cancelEditingRole } = actions;
  return (
    <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
      <FormControl size="small" sx={{ minWidth: 120 }}>
        <Select
          value={editingUserRole}
          onChange={(e) => setEditingUserRole(e.target.value as 'admin' | 'editor' | 'operator')}
          sx={{ height: 28 }}
        >
          <MenuItem value="admin">Admin</MenuItem>
          <MenuItem value="editor">Editor</MenuItem>
          <MenuItem value="operator">Operator</MenuItem>
        </Select>
      </FormControl>
      <Button
        size="small"
        variant="contained"
        onClick={() => handleUpdateUserRole(user.user_id || user.id, editingUserRole)}
        disabled={loading}
        sx={{ height: 28, minWidth: 50 }}
      >
        Save
      </Button>
      <Button
        size="small"
        variant="outlined"
        onClick={cancelEditingRole}
        disabled={loading}
        sx={{ height: 28, minWidth: 50 }}
      >
        Cancel
      </Button>
    </Box>
  );
}
