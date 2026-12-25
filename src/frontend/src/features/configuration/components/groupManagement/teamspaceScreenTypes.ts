import type { TeamspaceActions } from './useTeamspaceActions';
import type { TeamspaceState } from './useTeamspaceState';

/** Props shared by the screen sections: the state bag and the handler bag. */
export interface TeamspaceScreenProps {
  state: TeamspaceState;
  actions: TeamspaceActions;
}

export interface TeamspaceAdminProps extends TeamspaceScreenProps {
  isSystemAdmin: boolean;
}
