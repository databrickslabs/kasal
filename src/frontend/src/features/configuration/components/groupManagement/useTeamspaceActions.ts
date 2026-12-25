import type { Group } from '../../../../api/groups/GroupService';
import { useMemberAssignment } from './useMemberAssignment';
import { useMemberManagement } from './useMemberManagement';
import { useTeamspaceCreation } from './useTeamspaceCreation';
import { useTeamspaceDeletion } from './useTeamspaceDeletion';
import { useTeamspaceLoaders } from './useTeamspaceLoaders';
import { useTeamspaceMenus } from './useTeamspaceMenus';
import type { TeamspaceState } from './useTeamspaceState';

/** Every handler the screen uses, composed from the focused hooks. */
export function useTeamspaceActions(s: TeamspaceState, isSystemAdmin: boolean) {
  const loaders = useTeamspaceLoaders(s, isSystemAdmin);
  const menus = useTeamspaceMenus(s);
  const creation = useTeamspaceCreation(s, loaders);
  const deletion = useTeamspaceDeletion(s, loaders, menus.handleCloseMenu);
  const assignment = useMemberAssignment(s, loaders);
  const memberActions = useMemberManagement(s, loaders, menus.handleCloseUserMenu);

  const duplicateFromMenu = (group: Group) => {
    creation.chooseDuplicateSource(group.id);
    s.setIncludeMembers(true);
    s.setCreateDialogOpen(true);
    menus.handleCloseMenu();
  };

  return {
    ...loaders,
    ...menus,
    ...creation,
    ...deletion,
    ...assignment,
    ...memberActions,
    duplicateFromMenu,
  };
}

export type TeamspaceActions = ReturnType<typeof useTeamspaceActions>;
