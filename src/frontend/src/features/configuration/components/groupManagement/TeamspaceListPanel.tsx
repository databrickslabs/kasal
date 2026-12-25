import React from 'react';
import { Box, Button, Card, CardHeader, Chip, Divider, List, ListItem, ListItemAvatar, ListItemSecondaryAction, ListItemText, Tooltip, IconButton, Avatar, Typography } from '@mui/material';
import { Add as AddIcon, Group as GroupIcon, Groups as GroupsIcon, MoreVert as MoreVertIcon, Person as PersonIcon } from '@mui/icons-material';
import type { Group } from '../../../../api/groups/GroupService';
import type { TeamspaceActions } from './useTeamspaceActions';
import type { TeamspaceScreenProps } from './teamspaceScreenTypes';

function TeamspaceListEmpty({ searchTerm, onCreate }: { searchTerm: string; onCreate: () => void }) {
  return (
    <Box sx={{ textAlign: 'center', py: 6 }}>
      <GroupsIcon sx={{ fontSize: 64, color: 'text.secondary', mb: 2 }} />
      <Typography variant="h6" color="text.secondary" gutterBottom>
        {searchTerm ? 'No groups found' : 'No groups yet'}
      </Typography>
      <Typography variant="body2" color="text.secondary" sx={{ mb: 3 }}>
        {searchTerm
          ? 'Try adjusting your search terms'
          : 'Create your first group to get started'
        }
      </Typography>
      {!searchTerm && (
        <Button
          variant="contained"
          startIcon={<AddIcon />}
          onClick={onCreate}
        >
          Create First Teamspace
        </Button>
      )}
    </Box>
  );
}

function TeamspaceListItem({ group, actions }: { group: Group; actions: TeamspaceActions }) {
  return (
    <ListItem
      sx={{
        py: 2,
        cursor: 'pointer',
        '&:hover': { bgcolor: 'action.hover' },
        borderRadius: 1,
        mx: 1,
      }}
      onClick={() => actions.selectGroup(group)}
    >
      <ListItemAvatar>
        <Avatar sx={{ bgcolor: group.status === 'active' ? 'success.main' : 'grey.400' }}>
          <GroupIcon />
        </Avatar>
      </ListItemAvatar>
      <ListItemText
        primaryTypographyProps={{ component: 'div' }}
        primary={
          <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
            <Typography variant="subtitle1" fontWeight="medium">
              {group.name}
            </Typography>
            {group.auto_created && (
              <Chip
                label="Auto-created"
                size="small"
                variant="outlined"
                sx={{ height: 20 }}
              />
            )}
          </Box>
        }
        secondary={
          <Typography variant="body2" color="text.secondary">
            {group.user_count || 0} users • Created {new Date(group.created_at || Date.now()).toLocaleDateString()}
          </Typography>
        }
      />
      <ListItemSecondaryAction>
        <Box sx={{ display: 'flex', gap: 1 }}>
          <Tooltip title="Manage Users">
            <IconButton
              onClick={(e) => {
                e.stopPropagation();
                actions.selectGroup(group);
              }}
            >
              <PersonIcon />
            </IconButton>
          </Tooltip>
          <Tooltip title="Group Actions">
            <IconButton
              aria-label={`Actions for ${group.name}`}
              onClick={(e) => actions.handleOpenMenu(e, group)}
            >
              <MoreVertIcon />
            </IconButton>
          </Tooltip>
        </Box>
      </ListItemSecondaryAction>
    </ListItem>
  );
}

/** Teamspace list card with search results, create button and per-row actions. */
export function TeamspaceListPanel({ state, actions }: TeamspaceScreenProps) {
  const { filteredGroups, searchTerm } = state;
  const { openCreateDialog } = actions;
  return (
    <Card>
      <CardHeader
        title={
          <Box sx={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
            <Typography variant="h6">Teamspaces ({filteredGroups.length})</Typography>
            <Button
              variant="outlined"
              size="small"
              startIcon={<AddIcon />}
              onClick={openCreateDialog}
            >
              New Teamspace
            </Button>
          </Box>
        }
      />
      <Divider />
      <List>
        {filteredGroups.length === 0 ? (
          <TeamspaceListEmpty searchTerm={searchTerm} onCreate={openCreateDialog} />
        ) : (
          filteredGroups.map((group, index) => (
            <React.Fragment key={group.id}>
              <TeamspaceListItem group={group} actions={actions} />
              {index < filteredGroups.length - 1 && <Divider variant="inset" component="li" />}
            </React.Fragment>
          ))
        )}
      </List>
    </Card>
  );
}
