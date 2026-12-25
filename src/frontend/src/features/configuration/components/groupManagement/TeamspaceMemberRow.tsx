import React from 'react';
import { Avatar, Box, Chip, IconButton, ListItem, ListItemAvatar, ListItemSecondaryAction, ListItemText, Tooltip, Typography } from '@mui/material';
import { Edit as EditIcon, MoreVert as MoreVertIcon } from '@mui/icons-material';
import type { GroupUser } from '../../../../api/groups/GroupService';
import { getRoleColor, getRoleDescription } from './groupManagementModel';
import { getRoleIcon } from './groupRoleIcon';
import { MemberRoleEditor } from './MemberRoleEditor';
import type { TeamspaceScreenProps } from './teamspaceScreenTypes';

/** One member: avatar, email, role (chip or inline editor) and the user actions button. */
export function TeamspaceMemberRow({ user, state, actions }: TeamspaceScreenProps & { user: GroupUser }) {
  const { editingUserId } = state;
  const { startEditingRole, handleOpenUserMenu } = actions;
  return (
    <ListItem>
      <ListItemAvatar>
        <Avatar sx={{ bgcolor: getRoleColor(user.role) + '.main' }}>
          {getRoleIcon(user.role)}
        </Avatar>
      </ListItemAvatar>
      <ListItemText
        secondaryTypographyProps={{ component: 'div' }}
        primary={
          <Typography variant="subtitle2">
            {user.email}
          </Typography>
        }
        secondary={
          <Box>
            <Box sx={{ display: 'flex', alignItems: 'center', gap: 0.5, mt: 0.5 }}>
              {editingUserId === (user.user_id || user.id) ? (
                <MemberRoleEditor user={user} state={state} actions={actions} />
              ) : (
                <Box sx={{ display: 'flex', alignItems: 'center', gap: 0.5 }}>
                  <Chip
                    icon={getRoleIcon(user.role)}
                    label={user.role}
                    size="small"
                    color={getRoleColor(user.role)}
                    sx={{ height: 20 }}
                  />
                  <Tooltip title="Edit Role">
                    <IconButton
                      size="small"
                      onClick={() => startEditingRole(user.user_id || user.id, user.role)}
                      sx={{ padding: '2px' }}
                    >
                      <EditIcon sx={{ fontSize: 16 }} />
                    </IconButton>
                  </Tooltip>
                </Box>
              )}
            </Box>
            <Typography variant="caption" color="text.secondary" sx={{ display: 'block', mt: 0.5 }}>
              {getRoleDescription(user.role)}
              {user.auto_created && ' • Auto-assigned'}
            </Typography>
          </Box>
        }
      />
      <ListItemSecondaryAction>
        <Tooltip title="User Actions">
          <IconButton
            size="small"
            onClick={(e) => handleOpenUserMenu(e, user)}
          >
            <MoreVertIcon fontSize="small" />
          </IconButton>
        </Tooltip>
      </ListItemSecondaryAction>
    </ListItem>
  );
}
