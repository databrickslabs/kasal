import { useCallback, useEffect } from 'react';
import { GroupService, Group } from '../../../../api/groups/GroupService';
import { UserService } from '../../../../api/groups/UserService';
import { usePersonalGroupId } from '../../../../store/user';
import { isAnyonesPersonalGroup } from '../../lib/personalGroups';
import type { TeamspaceState } from './useTeamspaceState';

/** Loads teamspaces, users and members, and keeps the selection in sync. */
export function useTeamspaceLoaders(s: TeamspaceState, isSystemAdmin: boolean) {
  const {
    showNotification, setGroups, setSelectedGroup, setLoading, setGroupUsers,
    setAvailableUsers, setLoadingUsers, assignUserDialogOpen, availableUsers,
  } = s;

  const loadGroups = useCallback(async (showSpinner = true) => {
    if (showSpinner) setLoading(true);
    try {
      const groupService = GroupService.getInstance();
      const groupsData = await groupService.getGroups();
      setGroups(groupsData);
      // Keep selectedGroup in sync with refreshed data
      setSelectedGroup(prev => {
        if (!prev) return prev;
        return groupsData.find(g => g.id === prev.id) || prev;
      });
    } catch (error) {
      console.error('Error loading workspaces:', error);
      showNotification('Failed to load teamspaces', 'error');
    } finally {
      if (showSpinner) setLoading(false);
    }
  }, [showNotification, setGroups, setSelectedGroup, setLoading]);

  useEffect(() => {
    loadGroups();
  }, [loadGroups]);

  const loadAvailableUsers = useCallback(async () => {
    setLoadingUsers(true);
    try {
      const userService = UserService.getInstance();
      // All of them: the Personal Space check needs every user's id.
      const usersData = await userService.getAllUsers();
      setAvailableUsers(usersData);
    } catch (error) {
      console.error('Error loading users:', error);
      showNotification('Failed to load users', 'error');
    } finally {
      setLoadingUsers(false);
    }
  }, [showNotification, setLoadingUsers, setAvailableUsers]);

  // Load users when the assign user dialog opens, and up front for a system
  // admin: Personal Spaces are the users' stored ids (isAnyonesPersonalGroup).
  useEffect(() => {
    if (assignUserDialogOpen || isSystemAdmin) {
      loadAvailableUsers();
    }
  }, [assignUserDialogOpen, isSystemAdmin, loadAvailableUsers]);

  const ownPersonalGroupId = usePersonalGroupId();
  const isPersonalGroup = (group: Group) => isAnyonesPersonalGroup(
    group.id, [ownPersonalGroupId, ...availableUsers.map(user => user.personal_group_id)],
  );

  const loadGroupUsers = async (groupId: string) => {
    setLoading(true);
    try {
      const groupService = GroupService.getInstance();
      const usersData = await groupService.getGroupUsers(groupId);
      console.log('Loaded users for group', groupId, ':', usersData);
      setGroupUsers(usersData);
    } catch (error) {
      console.error('Error loading workspace members:', error);
      showNotification('Failed to load team members', 'error');
    } finally {
      setLoading(false);
    }
  };

  const selectGroup = (group: Group) => {
    setSelectedGroup(group);
    loadGroupUsers(group.id);
  };

  return { loadGroups, loadGroupUsers, selectGroup, isPersonalGroup };
}

export type TeamspaceLoaders = ReturnType<typeof useTeamspaceLoaders>;
