import { GroupService } from '../../../../api/groups/GroupService';
import type { Group } from '../../../../api/groups/GroupService';
import { duplicateNameFor, emptyNewGroup } from './groupManagementModel';
import type { TeamspaceLoaders } from './useTeamspaceLoaders';
import type { TeamspaceState } from './useTeamspaceState';

/** Create and duplicate a teamspace from the create dialog. */
export function useTeamspaceCreation(s: TeamspaceState, loaders: Pick<TeamspaceLoaders, 'loadGroups'>) {
  const {
    groups, duplicateSourceId, includeMembers, newGroup, setNewGroup, setDuplicateSourceId,
    setCreateDialogOpen, setIncludeMembers, setLoading, showNotification, refreshGroupStore,
  } = s;

  const openCreateDialog = () => {
    setDuplicateSourceId('');
    setIncludeMembers(true);
    setNewGroup(emptyNewGroup());
    setCreateDialogOpen(true);
  };

  const chooseDuplicateSource = (sourceId: string) => {
    setDuplicateSourceId(sourceId);
    const source = groups.find((group: Group) => group.id === sourceId);
    setNewGroup(source
      ? { name: duplicateNameFor(source), description: source.description || '' }
      : emptyNewGroup());
  };

  const handleCreateGroup = async () => {
    if (!newGroup.name.trim()) {
      showNotification('Please fill in all required fields', 'warning');
      return;
    }

    setLoading(true);
    try {
      const groupService = GroupService.getInstance();
      const details = { ...newGroup, name: newGroup.name.trim() };
      if (duplicateSourceId) {
        await groupService.duplicateGroup(duplicateSourceId, { ...details, include_members: includeMembers });
      } else {
        await groupService.createGroup(details);
      }

      setCreateDialogOpen(false);
      setNewGroup(emptyNewGroup());
      showNotification(duplicateSourceId ? 'Teamspace duplicated successfully' : 'Teamspace created successfully', 'success');
      setDuplicateSourceId('');
      // Refresh the Zustand store so GroupSelector picks up the new workspace
      await Promise.all([loaders.loadGroups(false), refreshGroupStore()]);
    } catch (error) {
      console.error('Error creating workspace:', error);
      showNotification(duplicateSourceId ? 'Failed to duplicate teamspace. Please try again.' : 'Failed to create teamspace', 'error');
    } finally {
      setLoading(false);
    }
  };

  return { openCreateDialog, chooseDuplicateSource, handleCreateGroup };
}
