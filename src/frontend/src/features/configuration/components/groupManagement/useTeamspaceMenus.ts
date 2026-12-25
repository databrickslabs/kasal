import React from 'react';
import type { Group, GroupUser } from '../../../../api/groups/GroupService';
import type { TeamspaceState } from './useTeamspaceState';

/** Open and close handlers for the teamspace and member action menus. */
export function useTeamspaceMenus(s: TeamspaceState) {
  const handleOpenMenu = (event: React.MouseEvent<HTMLElement>, group: Group) => {
    event.stopPropagation();
    s.setMenuAnchorEl(event.currentTarget);
    s.setSelectedMenuGroup(group);
  };

  const handleCloseMenu = () => {
    s.setMenuAnchorEl(null);
    s.setSelectedMenuGroup(null);
  };

  const handleOpenUserMenu = (event: React.MouseEvent<HTMLElement>, user: GroupUser) => {
    event.stopPropagation();
    s.setUserMenuAnchorEl(event.currentTarget);
    s.setSelectedMenuUser(user);
  };

  const handleCloseUserMenu = () => {
    s.setUserMenuAnchorEl(null);
    s.setSelectedMenuUser(null);
  };

  return { handleOpenMenu, handleCloseMenu, handleOpenUserMenu, handleCloseUserMenu };
}
