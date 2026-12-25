import { GroupService } from '../../../../api/groups/GroupService';
import type { GroupUser } from '../../../../api/groups/GroupService';
import type { TeamspaceLoaders } from './useTeamspaceLoaders';
import type { TeamspaceState } from './useTeamspaceState';

/** Remove a member, edit a member's role, and open the remove confirmation. */
export function useMemberManagement(
  s: TeamspaceState,
  loaders: Pick<TeamspaceLoaders, 'loadGroups' | 'loadGroupUsers'>,
  closeUserMenu: () => void,
) {
  const openRemoveUserDialog = (user: GroupUser) => {
    s.setUserToRemove(user);
    s.setRemoveUserDialogOpen(true);
    closeUserMenu();
  };

  const handleRemoveUser = async () => {
    const { userToRemove, selectedGroup } = s;
    if (!userToRemove || !selectedGroup) return;

    s.setLoading(true);
    try {
      const groupService = GroupService.getInstance();
      await groupService.removeUserFromGroup(selectedGroup.id, userToRemove.user_id || userToRemove.id);

      s.setRemoveUserDialogOpen(false);
      s.setUserToRemove(null);
      s.showNotification('Member removed successfully', 'success');
      loaders.loadGroupUsers(selectedGroup.id);
      // Refresh workspace list to update user_count (no spinner)
      await loaders.loadGroups(false);
    } catch (error) {
      console.error('Error removing member from workspace:', error);
      s.showNotification('Failed to remove member', 'error');
    } finally {
      s.setLoading(false);
    }
  };

  const handleUpdateUserRole = async (userId: string, newRole: 'admin' | 'editor' | 'operator') => {
    const group = s.selectedGroup;
    if (!group) return;

    s.setLoading(true);
    try {
      const groupService = GroupService.getInstance();
      await groupService.updateGroupUser(group.id, userId, { role: newRole });

      s.showNotification(`Member role updated to ${newRole}`, 'success');
      s.setEditingUserId(null);
      await loaders.loadGroupUsers(group.id);
    } catch (error) {
      console.error('Error updating user role:', error);
      s.showNotification('Failed to update member role', 'error');
    } finally {
      s.setLoading(false);
    }
  };

  const startEditingRole = (userId: string, currentRole: 'admin' | 'editor' | 'operator') => {
    s.setEditingUserId(userId);
    s.setEditingUserRole(currentRole);
  };

  const cancelEditingRole = () => {
    s.setEditingUserId(null);
  };

  return { openRemoveUserDialog, handleRemoveUser, handleUpdateUserRole, startEditingRole, cancelEditingRole };
}
