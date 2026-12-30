import { useGroupStore } from '../store/groups';
import { usePermissionStore } from '../store/permissions';
import { isPersonalWorkspaceId, usePersonalGroupId } from '../store/user';
import { usePermissions } from './usePermissions';

/**
 * Whether the user may wipe what the whole workspace shares: its run history
 * (runs, traces, logs, recipes) or its memory. An admin action, and every user
 * may clear their own personal workspace. The server applies the same rule.
 */
export const useCanClearWorkspace = (): boolean => {
  const { userRole } = usePermissions();
  const isSystemAdmin = usePermissionStore(state => state.isSystemAdmin);
  const currentGroupId = useGroupStore(state => state.currentGroupId);
  const personalGroupId = usePersonalGroupId();
  return userRole === 'admin' || isSystemAdmin
    || isPersonalWorkspaceId(currentGroupId, personalGroupId);
};
