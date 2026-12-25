import { GroupService } from '../../../../api/groups/GroupService';
import type { Group } from '../../../../api/groups/GroupService';
import type { TeamspaceLoaders } from './useTeamspaceLoaders';
import type { TeamspaceState } from './useTeamspaceState';

/** Open and confirm the delete-teamspace dialog. */
export function useTeamspaceDeletion(
  s: TeamspaceState,
  loaders: Pick<TeamspaceLoaders, 'loadGroups'>,
  closeGroupMenu: () => void,
) {
  const openDeleteDialog = (group: Group) => {
    s.setGroupToDelete(group);
    s.setDeleteDialogOpen(true);
    closeGroupMenu();
  };

  const handleDeleteGroup = async () => {
    const { groupToDelete, selectedGroup } = s;
    if (!groupToDelete) return;

    s.setLoading(true);
    try {
      const groupService = GroupService.getInstance();
      await groupService.deleteGroup(groupToDelete.id);

      s.setDeleteDialogOpen(false);
      s.setGroupToDelete(null);
      // Clear selected group if it was the one being deleted
      if (selectedGroup?.id === groupToDelete.id) {
        s.setSelectedGroup(null);
        s.setGroupUsers([]);
      }
      s.showNotification('Teamspace deleted successfully', 'success');
      loaders.loadGroups();
      // Refresh the Zustand store so GroupSelector reflects the deletion
      s.refreshGroupStore();
    } catch (error) {
      console.error('Error deleting workspace:', error);
      s.showNotification('Failed to delete teamspace', 'error');
    } finally {
      s.setLoading(false);
    }
  };

  return { openDeleteDialog, handleDeleteGroup };
}
