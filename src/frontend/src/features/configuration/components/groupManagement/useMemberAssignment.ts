import { GroupService } from '../../../../api/groups/GroupService';
import type { AssignUserRequest } from '../../../../api/groups/GroupService';
import { assignResultNotification, DEFAULT_MEMBER_ROLE } from './groupManagementModel';
import type { TeamspaceLoaders } from './useTeamspaceLoaders';
import type { TeamspaceState } from './useTeamspaceState';

/** Adds each address on its own so one failure does not stop the rest. */
async function addMembersOneByOne(groupId: string, emails: string[], role: AssignUserRequest['role']) {
  const groupService = GroupService.getInstance();
  let successCount = 0;
  let errorCount = 0;

  // Membership can be assigned before the person's first Kasal login.
  for (const email of emails) {
    try {
      const userAssignment = {
        user_email: email,
        role,
      };

      await groupService.assignUserToGroup(groupId, userAssignment);
      successCount++;
    } catch (error) {
      console.error(`Error assigning user ${email}:`, error);
      errorCount++;
    }
  }
  return { successCount, errorCount };
}

/** Bulk-add members to the selected teamspace from the add-members dialog. */
export function useMemberAssignment(s: TeamspaceState, loaders: Pick<TeamspaceLoaders, 'loadGroups' | 'loadGroupUsers'>) {
  const handleAssignUser = async () => {
    const group = s.selectedGroup;
    if (!s.memberEmailsToAdd.length || s.invalidMemberEmail || !group) {
      s.showNotification('Please select at least one user and role', 'warning');
      return;
    }

    s.setLoading(true);
    try {
      const { successCount, errorCount } = await addMembersOneByOne(
        group.id,
        s.memberEmailsToAdd,
        s.newUserAssignment.role,
      );

      s.setAssignUserDialogOpen(false);
      s.setNewUserAssignment({ user_email: '', role: DEFAULT_MEMBER_ROLE });
      s.setSelectedUserEmails([]);
      s.setMemberEmailInput('');

      const result = assignResultNotification(successCount, errorCount);
      s.showNotification(result.message, result.severity);

      loaders.loadGroupUsers(group.id);
      // Refresh workspace list to update user_count (no spinner)
      await loaders.loadGroups(false);
      // Refresh GroupSelector to show updated workspace list
      await s.refreshGroupStore();
    } catch (error) {
      console.error('Error in bulk user assignment:', error);
      s.showNotification('Failed to add members', 'error');
    } finally {
      s.setLoading(false);
    }
  };

  return { handleAssignUser };
}
