import React from 'react';
import { Menu, MenuItem, MenuList } from '@mui/material';
import { Delete as DeleteIcon, ContentCopy as CopyIcon, Person as PersonIcon } from '@mui/icons-material';
import type { TeamspaceAdminProps, TeamspaceScreenProps } from './teamspaceScreenTypes';

/** Actions menu for a teamspace row: duplicate (system admins) and delete. */
export function TeamspaceGroupMenu({ state, actions, isSystemAdmin }: TeamspaceAdminProps) {
  const { menuAnchorEl, selectedMenuGroup } = state;
  const { handleCloseMenu, duplicateFromMenu, openDeleteDialog, isPersonalGroup } = actions;
  return (
    <Menu
      anchorEl={menuAnchorEl}
      open={Boolean(menuAnchorEl)}
      onClose={handleCloseMenu}
      anchorOrigin={{
        vertical: 'bottom',
        horizontal: 'right',
      }}
      transformOrigin={{
        vertical: 'top',
        horizontal: 'right',
      }}
    >
      <MenuList>
        {isSystemAdmin && selectedMenuGroup && !isPersonalGroup(selectedMenuGroup) && (
          <MenuItem onClick={() => duplicateFromMenu(selectedMenuGroup)}>
            <CopyIcon sx={{ mr: 1 }} fontSize="small" />
            Duplicate Teamspace
          </MenuItem>
        )}
        <MenuItem
          onClick={() => selectedMenuGroup && openDeleteDialog(selectedMenuGroup)}
          sx={{ color: 'error.main' }}
        >
          <DeleteIcon sx={{ mr: 1 }} fontSize="small" />
          Delete Teamspace
        </MenuItem>
      </MenuList>
    </Menu>
  );
}

/** Actions menu for a member row: remove from the teamspace. */
export function TeamspaceUserMenu({ state, actions }: TeamspaceScreenProps) {
  const { userMenuAnchorEl, selectedMenuUser } = state;
  const { handleCloseUserMenu, openRemoveUserDialog } = actions;
  return (
    <Menu
      anchorEl={userMenuAnchorEl}
      open={Boolean(userMenuAnchorEl)}
      onClose={handleCloseUserMenu}
      anchorOrigin={{
        vertical: 'bottom',
        horizontal: 'right',
      }}
      transformOrigin={{
        vertical: 'top',
        horizontal: 'right',
      }}
    >
      <MenuList>
        <MenuItem
          onClick={() => selectedMenuUser && openRemoveUserDialog(selectedMenuUser)}
          sx={{ color: 'error.main' }}
        >
          <PersonIcon sx={{ mr: 1 }} fontSize="small" />
          Remove from Teamspace
        </MenuItem>
      </MenuList>
    </Menu>
  );
}
