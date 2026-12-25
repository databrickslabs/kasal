import { useCallback, useState } from 'react';
import type { AssignUserRequest, CreateGroupRequest, Group, GroupUser } from '../../../../api/groups/GroupService';
import type { User } from '../../../../api/groups/UserService';
import { useGroupStore } from '../../../../store/groups';
import {
  computeMemberEmailsToAdd,
  countTotalMembers,
  emptyNewGroup,
  filterTeamspaces,
  hasInvalidMemberEmail,
  type NotificationSeverity,
} from './groupManagementModel';

export interface TeamspaceNotification {
  open: boolean;
  message: string;
  severity: NotificationSeverity;
}

/** Teamspace list, selection, loading flags and the snackbar. */
export function useTeamspaceDataState() {
  const [groups, setGroups] = useState<Group[]>([]);
  const [selectedGroup, setSelectedGroup] = useState<Group | null>(null);
  const [groupUsers, setGroupUsers] = useState<GroupUser[]>([]);
  const [loading, setLoading] = useState(true);
  const [searchTerm, setSearchTerm] = useState('');
  const [notification, setNotification] = useState<TeamspaceNotification>({
    open: false,
    message: '',
    severity: 'success',
  });
  const [availableUsers, setAvailableUsers] = useState<User[]>([]);
  const [loadingUsers, setLoadingUsers] = useState(false);

  const showNotification = useCallback((message: string, severity: NotificationSeverity) => {
    setNotification({ open: true, message, severity });
  }, []);

  // Group store for refreshing GroupSelector
  const refreshGroupStore = useGroupStore(s => s.refresh);

  return {
    groups, setGroups, selectedGroup, setSelectedGroup, groupUsers, setGroupUsers,
    loading, setLoading, searchTerm, setSearchTerm, notification, setNotification,
    showNotification, availableUsers, setAvailableUsers, loadingUsers, setLoadingUsers,
    refreshGroupStore,
  };
}

/** Which dialog or menu is open, and the record it is acting on. */
export function useTeamspaceDialogState() {
  const [createDialogOpen, setCreateDialogOpen] = useState(false);
  const [duplicateSourceId, setDuplicateSourceId] = useState('');
  const [includeMembers, setIncludeMembers] = useState(true);
  const [assignUserDialogOpen, setAssignUserDialogOpen] = useState(false);
  const [deleteDialogOpen, setDeleteDialogOpen] = useState(false);
  const [groupToDelete, setGroupToDelete] = useState<Group | null>(null);
  const [menuAnchorEl, setMenuAnchorEl] = useState<null | HTMLElement>(null);
  const [selectedMenuGroup, setSelectedMenuGroup] = useState<Group | null>(null);
  const [userMenuAnchorEl, setUserMenuAnchorEl] = useState<null | HTMLElement>(null);
  const [selectedMenuUser, setSelectedMenuUser] = useState<GroupUser | null>(null);
  const [removeUserDialogOpen, setRemoveUserDialogOpen] = useState(false);
  const [userToRemove, setUserToRemove] = useState<GroupUser | null>(null);
  const [editingUserId, setEditingUserId] = useState<string | null>(null);
  const [editingUserRole, setEditingUserRole] = useState<'admin' | 'editor' | 'operator'>('operator');

  return {
    createDialogOpen, setCreateDialogOpen, duplicateSourceId, setDuplicateSourceId,
    includeMembers, setIncludeMembers, assignUserDialogOpen, setAssignUserDialogOpen,
    deleteDialogOpen, setDeleteDialogOpen, groupToDelete, setGroupToDelete,
    menuAnchorEl, setMenuAnchorEl, selectedMenuGroup, setSelectedMenuGroup,
    userMenuAnchorEl, setUserMenuAnchorEl, selectedMenuUser, setSelectedMenuUser,
    removeUserDialogOpen, setRemoveUserDialogOpen, userToRemove, setUserToRemove,
    editingUserId, setEditingUserId, editingUserRole, setEditingUserRole,
  };
}

/** Create-teamspace and add-member form fields. */
export function useTeamspaceFormState() {
  const [newGroup, setNewGroup] = useState<CreateGroupRequest>(emptyNewGroup());
  const [newUserAssignment, setNewUserAssignment] = useState<AssignUserRequest>({
    user_email: '',
    role: 'operator',
  });
  const [selectedUserEmails, setSelectedUserEmails] = useState<string[]>([]);
  const [memberEmailInput, setMemberEmailInput] = useState('');

  return {
    newGroup, setNewGroup, newUserAssignment, setNewUserAssignment,
    selectedUserEmails, setSelectedUserEmails, memberEmailInput, setMemberEmailInput,
  };
}

/** Everything the screen reads: the three state groups plus derived values. */
export function useTeamspaceState() {
  const data = useTeamspaceDataState();
  const dialogs = useTeamspaceDialogState();
  const form = useTeamspaceFormState();
  const memberEmailsToAdd = computeMemberEmailsToAdd(
    form.selectedUserEmails,
    form.memberEmailInput,
    data.groupUsers,
  );
  return {
    ...data,
    ...dialogs,
    ...form,
    memberEmailsToAdd,
    invalidMemberEmail: hasInvalidMemberEmail(memberEmailsToAdd),
    totalUsers: countTotalMembers(data.groups),
    filteredGroups: filterTeamspaces(data.groups, data.searchTerm),
  };
}

export type TeamspaceState = ReturnType<typeof useTeamspaceState>;
